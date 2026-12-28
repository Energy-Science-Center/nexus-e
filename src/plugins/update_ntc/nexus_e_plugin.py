"""
Set the Swiss cross-border transfer capacities (NTC) of a scenario database.

See docs/reference/plugins/update_ntc.md for the border model, the CSV columns
and the cases the plugin refuses.
"""

from dataclasses import asdict, dataclass, field
import logging
from pathlib import Path
from typing import Any

import pandas as pd
from sqlalchemy import Engine, create_engine, select
from sqlalchemy.orm import Session

from nexus_e_interface.plugin import Plugin
from nexus_e_interface.scenario import DataContext, Scenario
from nexus_e_interface.tables import (
    BusData,
    LineConfiguration,
    LineData,
    NetworkConfigInfo,
)



class NtcUpdateError(Exception):
    """Base class of every error raised by update_ntc."""


class NtcConfigurationError(NtcUpdateError):
    """A plugin parameter is missing or names something the CSV lacks."""


class NtcInputFileError(NtcUpdateError):
    """The NTC CSV file or one of its required columns is missing."""


class NtcDataError(NtcUpdateError):
    """A value in the NTC CSV or in the scenario database is invalid."""

NTC_CSV_PATH = (
    Path(__file__).parent / "ntc_data" / "ecoplan_bfe_2025_stromabkommen_ntc.csv"
)
REQUIRED_COLUMNS = (
    "scenario",
    "year",
    "border",
    "line_name",
    "export_MW",
    "import_MW",
    "citation",
)
CAPACITY_COLUMNS = ("export_MW", "import_MW")
NTC_LINE_TYPE = "NTC"
LINE_NAME_SEPARATOR = "--"
"""Line names read ``<From bus>--<To bus>``."""


@dataclass(frozen=True)
class BorderNtc:
    """Capacities, in MW, to write on one border line for one year."""

    year: int
    border: str
    line_name: str
    export_mw: float
    import_mw: float


def read_border_ntcs(
    csv_path: Path, ntc_scenario: str, years: list[int]
) -> list[BorderNtc]:
    """Return the CSV rows of `ntc_scenario` for `years`, checked.

    Raises rather than skips: every requested year must have rows, and every
    capacity must be present and positive.
    """
    ntc_table = _read_ntc_table(csv_path)
    scenario_rows = ntc_table[ntc_table["scenario"] == ntc_scenario]
    if scenario_rows.empty:
        available_scenarios = sorted(ntc_table["scenario"].unique().tolist())
        raise NtcConfigurationError(
            f"Scenario '{ntc_scenario}' not found in {csv_path}. "
            f"Available scenarios: {available_scenarios}"
        )

    border_ntcs = []
    for year in years:
        year_rows = scenario_rows[scenario_rows["year"] == year]
        if year_rows.empty:
            available_years = sorted(scenario_rows["year"].unique().tolist())
            raise NtcConfigurationError(
                f"No rows for year {year} in scenario '{ntc_scenario}' of "
                f"{csv_path}. Available years: {available_years}"
            )
        for _, ntc_row in year_rows.iterrows():
            border_ntcs.append(_to_checked_border_ntc(ntc_row, csv_path))
    return border_ntcs


def _read_ntc_table(csv_path: Path) -> pd.DataFrame:
    """Load the NTC CSV, raising if the file or a required column is missing."""
    if not csv_path.exists():
        raise NtcInputFileError(f"NTC file not found: {csv_path}")
    ntc_table = pd.read_csv(csv_path)
    missing_columns = [
        column for column in REQUIRED_COLUMNS if column not in ntc_table.columns
    ]
    if missing_columns:
        raise NtcInputFileError(
            f"{csv_path} is missing required columns: {missing_columns}"
        )
    return ntc_table


def _to_checked_border_ntc(ntc_row: pd.Series, csv_path: Path) -> BorderNtc:
    """Convert one CSV row, raising on a blank or non-positive capacity."""
    for column in CAPACITY_COLUMNS:
        if pd.isna(ntc_row[column]):
            raise NtcDataError(
                f"{csv_path}: {ntc_row['border']} ({ntc_row['line_name']}) has "
                f"no {column} in year {ntc_row['year']}."
            )
        if ntc_row[column] <= 0:
            raise NtcDataError(
                f"{csv_path}: {ntc_row['border']} ({ntc_row['line_name']}) has "
                f"{column} = {ntc_row[column]} in year {ntc_row['year']}; "
                f"capacities must be positive."
            )
    return BorderNtc(
        year=int(ntc_row["year"]),
        border=ntc_row["border"],
        line_name=ntc_row["line_name"],
        export_mw=float(ntc_row["export_MW"]),
        import_mw=float(ntc_row["import_MW"]),
    )


@dataclass
class Parameters:
    ntc_scenario: str | None = None
    """Value of the CSV `scenario` column to apply. Required. The shipped CSV
    holds 'ecoplan_market_coupling' and 'ecoplan_no_cooperation'."""
    years: list[int] = field(default_factory=list)
    """Years of the network configurations to update, e.g. [2030, 2040]. Required."""
    ntc_csv_path: str = str(NTC_CSV_PATH)
    """NTC CSV to read; relative paths start at the working directory. Defaults
    to the shipped Ecoplan (2025) file."""
    dry_run: bool = False
    """Check everything and log each old -> new value, then roll back."""
    database_copies: list[dict[str, str]] = field(default_factory=list)
    """Set by copy_database; the plugin writes to a database listed here."""
    write_to_database: str | None = None
    """Name of a database to change in place though copy_database did not make
    it, e.g. a study database built earlier. Must be the run's own database."""


class NexusePlugin(Plugin):
    """Write the Swiss border NTCs of one scenario of the NTC CSV into the database.

    Run it after copy_database, or name an existing database in
    write_to_database to change it in place.
    """

    @classmethod
    def get_default_parameters(cls) -> dict[str, Any]:
        return asdict(Parameters())

    def __init__(self, parameters: dict[str, Any], scenario: Scenario) -> None:
        self.__parameters = Parameters(**parameters)
        if self.__parameters.ntc_scenario is None:
            raise NtcConfigurationError(
                "ntc_scenario must be set, e.g. ntc_scenario = "
                "'ecoplan_market_coupling'."
            )
        if not self.__parameters.years:
            raise NtcConfigurationError(
                "years must list the years of the network configurations to "
                "update, e.g. years = [2030, 2040]."
            )
        # Read and check the CSV now, so a bad file fails before any database work.
        self.__border_ntcs = read_border_ntcs(
            Path(self.__parameters.ntc_csv_path),
            self.__parameters.ntc_scenario,
            self.__parameters.years,
        )
        self.__data_context = scenario.get_data_context()
        self.__check_database_may_be_changed()
        self.__engine = self.__create_engine(self.__data_context)

    def run(self) -> dict[str, Any]:
        """Write the NTC of every border line in one transaction; return no outputs."""
        with Session(self.__engine) as session:
            network_config_by_year = self.__find_network_config_ids(session)
            for border_ntc in self.__border_ntcs:
                line = self.__find_border_line(
                    session, border_ntc, network_config_by_year[border_ntc.year]
                )
                self.__write_capacities(line, border_ntc)
            if self.__parameters.dry_run:
                session.rollback()
                logging.info(
                    f"update_ntc dry run: {len(self.__border_ntcs)} lines checked, none written."
                )
                return {}
            session.commit()
        logging.info(f"update_ntc: {len(self.__border_ntcs)} lines updated.")
        return {}

    def __check_database_may_be_changed(self) -> None:
        """Raise unless copy_database made the database or write_to_database names it.

        This keeps the plugin from changing any other database by mistake.
        """
        database_name = self.__data_context.name
        write_to_database = self.__parameters.write_to_database
        if write_to_database is not None:
            if write_to_database != database_name:
                raise NtcConfigurationError(
                    f"write_to_database is '{write_to_database}', but this run uses "
                    f"database '{database_name}'; they must be the same."
                )
            logging.warning(f"update_ntc changes database '{database_name}' in place.")
            return
        copy_names = [
            database_copy["copy_name"] for database_copy in self.__parameters.database_copies
        ]
        if database_name not in copy_names:
            raise NtcConfigurationError(
                f"Database '{database_name}' is not a copy made by copy_database "
                f"(copies: {copy_names}); run copy_database first, or set "
                f"write_to_database = '{database_name}' to change it in place."
            )

    @staticmethod
    def __create_engine(data_context: DataContext) -> Engine:
        if data_context.type == "sqlite":
            return create_engine(f"sqlite:///{data_context.name}")
        return create_engine(
            "mysql+pymysql://"
            f"{data_context.user}:{data_context.password}"
            f"@{data_context.host}:{data_context.port}/{data_context.name}"
        )

    def __find_network_config_ids(self, session: Session) -> dict[int, int]:
        """Map each requested year to its one idNetworkConfig."""
        network_config_by_year = {}
        for year in self.__parameters.years:
            matching_config_ids = session.scalars(
                select(NetworkConfigInfo.idNetworkConfig).where(
                    NetworkConfigInfo.year == year
                )
            ).all()
            if len(matching_config_ids) != 1:
                raise NtcDataError(
                    f"Year {year} matches {len(matching_config_ids)} network "
                    f"configurations {sorted(matching_config_ids)} in database "
                    f"'{self.__data_context.name}'; expected exactly one."
                )
            network_config_by_year[year] = matching_config_ids[0]
        return network_config_by_year

    @classmethod
    def __find_border_line(
        cls, session: Session, border_ntc: BorderNtc, network_config_id: int
    ) -> LineData:
        """Return the one NTC line of `border_ntc` in the network configuration.

        Raises if the line is missing, ambiguous, not NTC, reversed or shared
        with another configuration.
        """
        matching_lines = session.execute(
            select(LineData, BusData.BusName)
            .join(LineConfiguration, LineConfiguration.idLine == LineData.idLine)
            .outerjoin(BusData, BusData.idBus == LineConfiguration.idFromBus)
            .where(
                LineConfiguration.idNetworkConfig == network_config_id,
                LineConfiguration.LineName == border_ntc.line_name,
            )
        ).all()
        if len(matching_lines) != 1:
            raise NtcDataError(
                f"Line '{border_ntc.line_name}' ({border_ntc.border}) matches "
                f"{len(matching_lines)} lines in network configuration "
                f"{network_config_id} (year {border_ntc.year}); expected exactly one."
            )
        line, from_bus_name = matching_lines[0]
        cls.__check_line_type(line, border_ntc)
        cls.__check_starts_on_swiss_side(line, from_bus_name, border_ntc)
        cls.__check_not_shared(session, line, border_ntc)
        return line

    @staticmethod
    def __check_line_type(line: LineData, border_ntc: BorderNtc) -> None:
        if line.line_type != NTC_LINE_TYPE:
            raise NtcDataError(
                f"idLine {line.idLine} ('{border_ntc.line_name}') has line_type "
                f"'{line.line_type}', expected '{NTC_LINE_TYPE}'."
            )

    @staticmethod
    def __check_starts_on_swiss_side(
        line: LineData, from_bus_name: str | None, border_ntc: BorderNtc
    ) -> None:
        """Raise unless the From bus is XX_X_380, so rateA is the CH export."""
        swiss_side_bus_name = border_ntc.line_name.split(LINE_NAME_SEPARATOR)[0]
        if from_bus_name != swiss_side_bus_name:
            raise NtcDataError(
                f"idLine {line.idLine} ('{border_ntc.line_name}') starts at bus "
                f"'{from_bus_name}', expected '{swiss_side_bus_name}'; rateA would "
                f"not be the CH export limit."
            )

    @staticmethod
    def __check_not_shared(
        session: Session, line: LineData, border_ntc: BorderNtc
    ) -> None:
        """Raise if another network configuration uses the line.

        linedata is keyed by idLine only, so writing it would change that year too.
        """
        sharing_config_ids = session.scalars(
            select(LineConfiguration.idNetworkConfig).where(
                LineConfiguration.idLine == line.idLine
            )
        ).all()
        if len(sharing_config_ids) != 1:
            raise NtcDataError(
                f"idLine {line.idLine} ('{border_ntc.line_name}') is used by network "
                f"configurations {sorted(sharing_config_ids)}; writing it for "
                f"year {border_ntc.year} would change the others too."
            )

    @staticmethod
    def __write_capacities(line: LineData, border_ntc: BorderNtc) -> None:
        """Set rateA to the CH export and rateA2 to the CH import, in MW."""
        logging.info(
            f"update_ntc: {border_ntc.border} year {border_ntc.year} idLine "
            f"{line.idLine}: export {line.rateA} -> {border_ntc.export_mw} MW, "
            f"import {line.rateA2} -> {border_ntc.import_mw} MW"
        )
        line.rateA = border_ntc.export_mw
        line.rateA2 = border_ntc.import_mw
