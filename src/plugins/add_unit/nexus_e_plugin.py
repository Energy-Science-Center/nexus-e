"""
Add new existing units to a database, each copied from a template unit.

The template lives in a source database on the same server. See
docs/reference/plugins/add_unit.md for what is copied and what is scaled.
"""

from dataclasses import asdict, dataclass, field, replace
import logging
from pathlib import Path
from typing import Any

import pandas as pd
from sqlalchemy import (
    Connection,
    Engine,
    Float,
    Inspector,
    MetaData,
    Table,
    create_engine,
    func,
    insert,
    select,
)
from sqlalchemy_utils import database_exists

from nexus_e_interface.plugin import Plugin
from nexus_e_interface.scenario import DataContext, Scenario
from nexus_e_interface.tables import BusData, GenConfigInfo

from .unit_copy import (
    TemplateUnit,
    build_genconfiguration_row,
    build_gendata_row,
    check_template_can_be_copied,
    pmax_ratio,
)
from .unit_requests import AddUnitDataError, AddUnitError, UnitRequest, read_unit_requests

REPORT_FILE_NAME = "AddedUnits.csv"
COPIED_TABLES = ("gendata", "genconfiguration")
"""Tables that get one new row per unit, all columns copied from the template."""
EXTRA_TABLE = "genconfiguration_extra"
"""P2X parameters by (idGenConfig, idGen); a template with rows here is refused."""


class AddUnitConfigurationError(AddUnitError):
    """A plugin parameter is missing, or the database is not a copy."""


@dataclass
class Parameters:
    units_file: str | None = None
    """CSV of the units to add; relative paths start at the working directory.
    Required. Its format is in example_units.csv."""
    dry_run: bool = False
    """Check everything, log and report each unit, then roll back."""
    database_copies: list[dict[str, str]] = field(default_factory=list)
    """Set by copy_database; the plugin writes to a database listed here."""
    write_to_database: str | None = None
    """Name of a database to change in place though copy_database did not make
    it, e.g. a study database built earlier. Must be the run's own database."""
    results_path: str | None = None
    """Set by Nexus-e; the report of added units is written there."""


@dataclass(frozen=True)
class AddedUnitReportRow:
    """One row of the report: a new unit, where it went and what it was copied from."""

    csv_line: int
    year: int
    new_gen_name: str
    new_gen_id: int
    technology: str
    bus_name: str
    bus_id: int
    gen_config_id: int
    pmax_mw: float
    source_database: str
    template_gen_name: str
    template_gen_id: int
    template_year: int
    template_pmax_mw: float
    pmax_ratio: float
    start_year: float
    end_year: float
    citation: str


@dataclass(frozen=True)
class SourceDatabase:
    """A database holding template units, with its reflected unit tables."""

    engine: Engine
    tables: dict[str, Table]


class NexusePlugin(Plugin):
    """Insert the units of the units CSV into the database; report them in AddedUnits.csv.

    Run it after copy_database, or name an existing database in
    write_to_database to change it in place.
    """

    @classmethod
    def get_default_parameters(cls) -> dict[str, Any]:
        return asdict(Parameters())

    def __init__(self, parameters: dict[str, Any], scenario: Scenario) -> None:
        self.__parameters = Parameters(**parameters)
        if not self.__parameters.units_file:
            raise AddUnitConfigurationError(
                "units_file must be set, e.g. units_file = "
                "'src/plugins/add_unit/example_units.csv'."
            )
        if not self.__parameters.results_path:
            raise AddUnitConfigurationError(
                "results_path is not set, so the report of added units has nowhere to go."
            )
        # Read and check the CSV now, so a bad file fails before any database work.
        self.__requests = read_unit_requests(Path(self.__parameters.units_file))
        self.__data_context = scenario.get_data_context()
        self.__check_database_may_be_changed()
        self.__engine = _create_engine(self.__data_context)
        self.__source_databases: dict[str, SourceDatabase] = {}

    def run(self) -> dict[str, Any]:
        """Add every unit in one transaction and write the report."""
        with self.__engine.connect() as connection:
            target_tables = _reflect_unit_tables(connection)
            report_rows = [
                self.__add_unit(connection, target_tables, request)
                for request in self.__requests
            ]
            if self.__parameters.dry_run:
                connection.rollback()
            else:
                connection.commit()
        report_path = Path(self.__parameters.results_path) / REPORT_FILE_NAME
        report_path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame([asdict(report_row) for report_row in report_rows]).to_csv(
            report_path, index=False
        )
        database_outcome = (
            "checked, none written (dry run)" if self.__parameters.dry_run else "written"
        )
        logging.info(
            f"add_unit: {len(report_rows)} units {database_outcome}; report in {report_path}."
        )
        return {}

    def __check_database_may_be_changed(self) -> None:
        """Raise unless copy_database made the database or write_to_database names it.

        This keeps the plugin from changing any other database by mistake.
        """
        database_name = self.__data_context.name
        write_to_database = self.__parameters.write_to_database
        if write_to_database is not None:
            if write_to_database != database_name:
                raise AddUnitConfigurationError(
                    f"write_to_database is '{write_to_database}', but this run uses "
                    f"database '{database_name}'; they must be the same."
                )
            logging.warning(f"add_unit changes database '{database_name}' in place.")
            return
        copy_names = [
            database_copy["copy_name"] for database_copy in self.__parameters.database_copies
        ]
        if database_name not in copy_names:
            raise AddUnitConfigurationError(
                f"Database '{database_name}' is not a copy made by copy_database "
                f"(copies: {copy_names}); run copy_database first, or set "
                f"write_to_database = '{database_name}' to change it in place."
            )

    def __add_unit(
        self, connection: Connection, target_tables: dict[str, Table], request: UnitRequest
    ) -> AddedUnitReportRow:
        """Insert one new unit's gendata and genconfiguration rows; return its report row."""
        template = self.__read_template(request, target_tables)
        check_template_can_be_copied(template, request)
        gen_config_id = self.__find_gen_config_id(connection, request.year)
        bus_id = self.__find_bus_id(connection, request)
        self.__check_name_is_free(connection, target_tables, request)
        gendata = target_tables["gendata"]
        # Ids are max + 1, as gendata.idGen does not autoincrement; 1 in an empty table.
        new_gen_id = connection.scalar(select(func.coalesce(func.max(gendata.c.idGen), 0))) + 1
        gendata_row = build_gendata_row(template, request, new_gen_id)
        genconfiguration_row = build_genconfiguration_row(
            template, request, new_gen_id, gen_config_id, bus_id
        )
        connection.execute(insert(gendata).values(gendata_row))
        connection.execute(insert(target_tables["genconfiguration"]).values(genconfiguration_row))
        report_row = AddedUnitReportRow(
            csv_line=request.csv_line,
            year=request.year,
            new_gen_name=request.new_gen_name,
            new_gen_id=new_gen_id,
            technology=request.technology,
            bus_name=request.bus_name,
            bus_id=bus_id,
            gen_config_id=gen_config_id,
            pmax_mw=request.capacity_mw,
            source_database=request.source_database,
            template_gen_name=request.template_gen_name,
            template_gen_id=template.gendata_row["idGen"],
            template_year=template.year,
            template_pmax_mw=template.genconfiguration_row["Pmax"],
            pmax_ratio=pmax_ratio(template, request),
            start_year=gendata_row["StartYr"],
            end_year=gendata_row["EndYr"],
            citation=request.citation,
        )
        logging.info(
            f"add_unit: {request.label}: idGen {new_gen_id}, {request.capacity_mw} MW "
            f"on bus '{request.bus_name}', copied from '{request.template_gen_name}' "
            f"({template.year}, {report_row.template_pmax_mw} MW) of "
            f"'{request.source_database}'."
        )
        return report_row

    def __read_template(
        self, request: UnitRequest, target_tables: dict[str, Table]
    ) -> TemplateUnit:
        """Return the template's gendata row and its latest-year genconfiguration row.

        Raises when the template is missing or ambiguous.
        """
        source_database = self.__open_source_database(request, target_tables)
        gendata = source_database.tables["gendata"]
        genconfiguration = source_database.tables["genconfiguration"]
        template_label = f"{request.label}: template '{request.template_gen_name}'"
        with source_database.engine.connect() as source_connection:
            template_gen_ids = source_connection.scalars(
                select(gendata.c.idGen)
                .join(genconfiguration, genconfiguration.c.idGen == gendata.c.idGen)
                .where(genconfiguration.c.GenName == request.template_gen_name)
                .distinct()
                .order_by(gendata.c.idGen)
            ).all()
            if len(template_gen_ids) != 1:
                raise AddUnitDataError(
                    f"{template_label} matches {len(template_gen_ids)} units in "
                    f"'{request.source_database}' (idGen {template_gen_ids}); "
                    f"expected exactly one."
                )
            template_gen_id = template_gen_ids[0]
            gendata_row = source_connection.execute(
                select(gendata).where(gendata.c.idGen == template_gen_id)
            ).one()._asdict()
            configuration_rows = [
                configuration_row._asdict()
                for configuration_row in source_connection.execute(
                    select(genconfiguration).where(genconfiguration.c.idGen == template_gen_id)
                )
            ]
            year_by_config_id = dict(source_connection.execute(
                select(GenConfigInfo.idGenConfig, GenConfigInfo.year)
            ).all())
            extra_row_count = source_connection.scalar(
                select(func.count())
                .select_from(source_database.tables[EXTRA_TABLE])
                .where(source_database.tables[EXTRA_TABLE].c.idGen == template_gen_id)
            )
        latest_year = max(
            year_by_config_id[configuration_row["idGenConfig"]]
            for configuration_row in configuration_rows
        )
        latest_configuration_rows = [
            configuration_row
            for configuration_row in configuration_rows
            if year_by_config_id[configuration_row["idGenConfig"]] == latest_year
        ]
        if len(latest_configuration_rows) != 1:
            raise AddUnitDataError(
                f"{template_label} has {len(latest_configuration_rows)} genconfiguration "
                f"rows in {latest_year} in '{request.source_database}'; expected exactly one."
            )
        if extra_row_count:
            raise AddUnitDataError(
                f"{template_label} has {extra_row_count} rows in {EXTRA_TABLE} of "
                f"'{request.source_database}'; add_unit does not copy them."
            )
        return TemplateUnit(
            year=latest_year,
            gendata_row=gendata_row,
            genconfiguration_row=latest_configuration_rows[0],
        )

    def __open_source_database(
        self, request: UnitRequest, target_tables: dict[str, Table]
    ) -> SourceDatabase:
        """Return the request's source database, opened and checked on first use.

        The check: the database exists and its copied tables have the target's columns.
        """
        if request.source_database not in self.__source_databases:
            source_engine = _create_engine(
                replace(self.__data_context, name=request.source_database)
            )
            if not database_exists(source_engine.url):
                raise AddUnitDataError(
                    f"{request.label}: source database '{request.source_database}' "
                    f"does not exist."
                )
            with source_engine.connect() as source_connection:
                source_tables = _reflect_unit_tables(source_connection)
            for table_name in COPIED_TABLES:
                self.__check_same_columns(
                    table_name, source_tables[table_name], target_tables[table_name],
                    request.source_database,
                )
            self.__source_databases[request.source_database] = SourceDatabase(
                source_engine, source_tables
            )
        return self.__source_databases[request.source_database]

    def __check_same_columns(
        self, table_name: str, source_table: Table, target_table: Table, source_name: str
    ) -> None:
        """Raise when the copy would drop a source column or leave a target column unset."""
        source_columns = set(source_table.columns.keys())
        target_columns = set(target_table.columns.keys())
        if source_columns != target_columns:
            raise AddUnitDataError(
                f"Columns of {table_name} differ between source '{source_name}' and "
                f"target '{self.__data_context.name}': only in source "
                f"{sorted(source_columns - target_columns)}, only in target "
                f"{sorted(target_columns - source_columns)}."
            )

    def __find_gen_config_id(self, connection: Connection, year: int) -> int:
        """Return the one idGenConfig of `year`."""
        matching_config_ids = connection.scalars(
            select(GenConfigInfo.idGenConfig).where(GenConfigInfo.year == year)
        ).all()
        if len(matching_config_ids) != 1:
            raise AddUnitDataError(
                f"Year {year} matches {len(matching_config_ids)} generator "
                f"configurations {sorted(matching_config_ids)} in database "
                f"'{self.__data_context.name}'; expected exactly one."
            )
        return matching_config_ids[0]

    def __find_bus_id(self, connection: Connection, request: UnitRequest) -> int:
        """Return the idBus of the one target bus named request.bus_name."""
        matching_bus_ids = connection.scalars(
            select(BusData.idBus).where(BusData.BusName == request.bus_name)
        ).all()
        if len(matching_bus_ids) != 1:
            raise AddUnitDataError(
                f"{request.label}: BusName '{request.bus_name}' matches "
                f"{len(matching_bus_ids)} buses {sorted(matching_bus_ids)} in "
                f"'{self.__data_context.name}'; expected exactly one."
            )
        return matching_bus_ids[0]

    def __check_name_is_free(
        self, connection: Connection, target_tables: dict[str, Table], request: UnitRequest
    ) -> None:
        """Raise when gendata or genconfiguration of the target already has the new name."""
        for table_name in COPIED_TABLES:
            unit_table = target_tables[table_name]
            name_count = connection.scalar(
                select(func.count())
                .select_from(unit_table)
                .where(unit_table.c.GenName == request.new_gen_name)
            )
            if name_count:
                raise AddUnitDataError(
                    f"{request.label}: new_GenName '{request.new_gen_name}' already "
                    f"exists in '{self.__data_context.name}'."
                )


def _create_engine(data_context: DataContext) -> Engine:
    if data_context.type == "sqlite":
        return create_engine(f"sqlite:///{data_context.name}")
    return create_engine(
        "mysql+pymysql://"
        f"{data_context.user}:{data_context.password}"
        f"@{data_context.host}:{data_context.port}/{data_context.name}"
    )


def _reflect_unit_tables(connection: Connection) -> dict[str, Table]:
    """Return the unit tables as the database defines them.

    They include columns the ORM in nexus_e_interface.tables does not declare
    (e.g. gendata.QT).
    """
    unit_metadata = MetaData()
    return {
        table_name: Table(
            table_name, unit_metadata, autoload_with=connection,
            listeners=[("column_reflect", _reflect_floats_as_float)],
        )
        for table_name in [*COPIED_TABLES, EXTRA_TABLE]
    }


def _reflect_floats_as_float(
    inspector: Inspector | None, table: Table | None, column_info: dict[str, Any]
) -> None:
    """Make a reflected floating-point column return float.

    A reflected MySQL DOUBLE returns Decimal, which cannot be scaled by a float ratio.
    """
    if isinstance(column_info["type"], Float):
        column_info["type"].asdecimal = False
