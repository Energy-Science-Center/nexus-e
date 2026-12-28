"""
Tests of the update_ntc plugin: the CSV reader, the shipped Ecoplan values and
the database write, which runs on a temporary SQLite database.

The expected capacities intentionally duplicate the CSV, so that an accidental
edit of the NTC assumptions fails a test instead of changing results.
"""

from pathlib import Path
from typing import Any
import re

import pandas as pd
import pytest
from sqlalchemy import Executable, create_engine, delete, insert, select, update

from nexus_e_interface.scenario import DataContext, Scenario
from nexus_e_interface.tables import (
    BusData,
    LineConfiguration,
    LineData,
    NetworkConfigInfo,
)
from plugins.update_ntc.nexus_e_plugin import (
    NtcConfigurationError,
    NtcDataError,
    NtcInputFileError,
    NTC_CSV_PATH,
    REQUIRED_COLUMNS,
    NexusePlugin,
    read_border_ntcs,
)

MARKET_COUPLING = "ecoplan_market_coupling"
NO_COOPERATION = "ecoplan_no_cooperation"
CSV_YEARS = [2030, 2040, 2050]

# Ecoplan AG (2025), Abbildung B-5, p. 110: (CH export, CH import) in MW.
# Market coupling CH-DE export 2290 is the minimum of winter 2290 / summer
# 2450; its 2030 import 1690 is the minimum of 1690 / 2090 within that year.
MARKET_COUPLING_2040_2050 = {
    "AT_X_380--AT_380": (470.0, 680.0),
    "DE_X_380--DE_380": (2290.0, 2090.0),
    "FR_X_380--FR_380": (1320.0, 4210.0),
    "IT_X_380--IT_380": (2910.0, 1720.0),
}
NO_COOPERATION_ALL_YEARS = {
    "AT_X_380--AT_380": (130.0, 220.0),
    "DE_X_380--DE_380": (950.0, 530.0),
    "FR_X_380--FR_380": (360.0, 1290.0),
    "IT_X_380--IT_380": (1420.0, 770.0),
}
EXPECTED_NTC_MW = {
    (MARKET_COUPLING, 2030): {
        **MARKET_COUPLING_2040_2050,
        "DE_X_380--DE_380": (2290.0, 1690.0),
    },
    (MARKET_COUPLING, 2040): MARKET_COUPLING_2040_2050,
    (MARKET_COUPLING, 2050): MARKET_COUPLING_2040_2050,
    (NO_COOPERATION, 2030): NO_COOPERATION_ALL_YEARS,
    (NO_COOPERATION, 2040): NO_COOPERATION_ALL_YEARS,
    (NO_COOPERATION, 2050): NO_COOPERATION_ALL_YEARS,
}
# Totals printed in Abbildung B-5: (export, import) in MW. Market coupling
# export is the winter total; its 2030 import is the total until 30 June.
PRINTED_TOTALS_MW = {
    (MARKET_COUPLING, 2030): (6990.0, 8300.0),
    (MARKET_COUPLING, 2040): (6990.0, 8700.0),
    (MARKET_COUPLING, 2050): (6990.0, 8700.0),
    (NO_COOPERATION, 2030): (2860.0, 2810.0),
    (NO_COOPERATION, 2040): (2860.0, 2810.0),
    (NO_COOPERATION, 2050): (2860.0, 2810.0),
}

CSV_HEADER = ",".join(REQUIRED_COLUMNS) + "\n"
DATABASE_YEAR = 2040
DATABASE_NETWORK_CONFIG_ID = 4
INITIAL_CAPACITY_MW = 1.0
SWISS_BORDER_COUNTRIES = ("AT", "DE", "FR", "IT")


def write_ntc_csv(folder: Path, rows: list[str]) -> Path:
    csv_path = folder / "any_ntc.csv"
    csv_path.write_text(CSV_HEADER + "".join(rows), encoding="utf-8")
    return csv_path


def create_border_database(database_path: Path) -> None:
    """One network configuration (year 2040) holding the four Swiss border
    NTC lines, each from XX_X_380 to XX_380, all rated 1 MW both ways."""
    Scenario(DataContext(type="sqlite", name=str(database_path))).create_new_database()
    with create_engine(f"sqlite:///{database_path}").begin() as connection:
        connection.execute(insert(NetworkConfigInfo).values(
            idNetworkConfig=DATABASE_NETWORK_CONFIG_ID, year=DATABASE_YEAR
        ))
        for index, country in enumerate(SWISS_BORDER_COUNTRIES):
            # Bus ids 1/2 for AT, 11/12 for DE, ...; line ids 1 (AT) to 4 (IT).
            swiss_side_bus_id, foreign_bus_id = 10 * index + 1, 10 * index + 2
            connection.execute(insert(BusData).values(
                idBus=swiss_side_bus_id, BusName=f"{country}_X_380"
            ))
            connection.execute(insert(BusData).values(
                idBus=foreign_bus_id, BusName=f"{country}_380"
            ))
            line_name = f"{country}_X_380--{country}_380"
            connection.execute(insert(LineData).values(
                idLine=index + 1,
                LineName=line_name,
                line_type="NTC",
                rateA=INITIAL_CAPACITY_MW,
                rateA2=INITIAL_CAPACITY_MW,
            ))
            connection.execute(insert(LineConfiguration).values(
                idNetworkConfig=DATABASE_NETWORK_CONFIG_ID,
                idLine=index + 1,
                LineName=line_name,
                idFromBus=swiss_side_bus_id,
                idToBus=foreign_bus_id,
            ))


def change_database(database_path: Path, statement: Executable) -> None:
    with create_engine(f"sqlite:///{database_path}").begin() as connection:
        connection.execute(statement)


def read_line_capacities(database_path: Path) -> dict[str, tuple[float, float]]:
    """(rateA, rateA2) of every line, by line name."""
    with create_engine(f"sqlite:///{database_path}").connect() as connection:
        lines = connection.execute(
            select(LineData.LineName, LineData.rateA, LineData.rateA2)
        ).all()
    return {line_name: (rate_a, rate_a2) for line_name, rate_a, rate_a2 in lines}


def copy_parameters(database_path: Path, **plugin_parameters: Any) -> dict[str, Any]:
    """Plugin parameters for a database that copy_database listed as its copy."""
    return {
        **plugin_parameters,
        "database_copies": [{"copy_name": str(database_path), "original_name": "any"}],
    }


def sqlite_scenario(database_path: Path) -> Scenario:
    return Scenario(DataContext(type="sqlite", name=str(database_path)))


@pytest.fixture
def border_database(tmp_path: Path) -> Path:
    database_path = tmp_path / "border.db"
    create_border_database(database_path)
    return database_path


class TestReadBorderNtcs:
    def test_unknown_scenario_raises_and_lists_alternatives(self):
        # Arrange
        expected_message = (
            f"Scenario 'any_unknown_scenario' not found in {NTC_CSV_PATH}. "
            f"Available scenarios: {[MARKET_COUPLING, NO_COOPERATION]}"
        )

        # Act & Assert
        with pytest.raises(NtcConfigurationError, match=re.escape(expected_message)):
            read_border_ntcs(NTC_CSV_PATH, "any_unknown_scenario", [DATABASE_YEAR])

    def test_unknown_year_raises_and_lists_alternatives(self):
        # Arrange
        any_year_missing_from_csv = 1900
        expected_message = (
            f"No rows for year 1900 in scenario '{MARKET_COUPLING}' of "
            f"{NTC_CSV_PATH}. Available years: {CSV_YEARS}"
        )

        # Act & Assert
        with pytest.raises(NtcConfigurationError, match=re.escape(expected_message)):
            read_border_ntcs(NTC_CSV_PATH, MARKET_COUPLING, [any_year_missing_from_csv])

    def test_missing_file_raises(self, tmp_path: Path):
        # Arrange
        missing_path = tmp_path / "no_such_file.csv"

        # Act & Assert
        with pytest.raises(NtcInputFileError):
            read_border_ntcs(missing_path, "any_scenario", [DATABASE_YEAR])

    def test_missing_column_raises(self, tmp_path: Path):
        # Arrange: the file lacks line_name, export_MW, import_MW and citation.
        csv_path = tmp_path / "any_ntc.csv"
        csv_path.write_text("scenario,year,border\nany_scenario,2040,CH-XX\n")
        expected_message = (
            f"{csv_path} is missing required columns: "
            "['line_name', 'export_MW', 'import_MW', 'citation']"
        )

        # Act & Assert
        with pytest.raises(NtcInputFileError, match=re.escape(expected_message)):
            read_border_ntcs(csv_path, "any_scenario", [2040])

    def test_blank_capacity_raises(self, tmp_path: Path):
        # Arrange: import_MW is left blank.
        csv_path = write_ntc_csv(
            tmp_path, ["any_scenario,2040,CH-XX,XX_X_380--XX_380,470,,any_citation\n"]
        )
        expected_message = (
            f"{csv_path}: CH-XX (XX_X_380--XX_380) has no import_MW in year 2040."
        )

        # Act & Assert
        with pytest.raises(NtcDataError, match=re.escape(expected_message)):
            read_border_ntcs(csv_path, "any_scenario", [2040])

    @pytest.mark.parametrize("non_positive_capacity", ["0", "-100"])
    def test_non_positive_capacity_raises(
        self, tmp_path: Path, non_positive_capacity: str
    ):
        # Arrange
        csv_path = write_ntc_csv(
            tmp_path,
            [f"any_scenario,2040,CH-XX,XX_X_380--XX_380,{non_positive_capacity},680,any_citation\n"],
        )
        expected_message = (
            f"{csv_path}: CH-XX (XX_X_380--XX_380) has export_MW = "
            f"{non_positive_capacity} in year 2040; capacities must be positive."
        )

        # Act & Assert
        with pytest.raises(NtcDataError, match=re.escape(expected_message)):
            read_border_ntcs(csv_path, "any_scenario", [2040])


class TestShippedNtcCsv:
    """The shipped CSV must carry exactly Ecoplan's Abbildung B-5 values."""

    @pytest.mark.parametrize("scenario, year", EXPECTED_NTC_MW)
    def test_capacities_match_the_source(self, scenario: str, year: int):
        # Arrange
        expected_capacities = EXPECTED_NTC_MW[(scenario, year)]

        # Act
        border_ntcs = read_border_ntcs(NTC_CSV_PATH, scenario, [year])

        # Assert
        assert {
            border_ntc.line_name: (border_ntc.export_mw, border_ntc.import_mw)
            for border_ntc in border_ntcs
        } == expected_capacities

    @pytest.mark.parametrize("scenario, year", PRINTED_TOTALS_MW)
    def test_totals_match_the_printed_totals(self, scenario: str, year: int):
        # Arrange
        expected_export_total, expected_import_total = PRINTED_TOTALS_MW[(scenario, year)]

        # Act
        border_ntcs = read_border_ntcs(NTC_CSV_PATH, scenario, [year])

        # Assert
        assert sum(border_ntc.export_mw for border_ntc in border_ntcs) == expected_export_total
        assert sum(border_ntc.import_mw for border_ntc in border_ntcs) == expected_import_total

    def test_several_years_return_every_border_once_per_year(self):
        # Arrange
        expected_pairs = {
            (year, line_name)
            for year in CSV_YEARS
            for line_name in MARKET_COUPLING_2040_2050
        }

        # Act
        border_ntcs = read_border_ntcs(NTC_CSV_PATH, MARKET_COUPLING, CSV_YEARS)

        # Assert
        pairs = [(border_ntc.year, border_ntc.line_name) for border_ntc in border_ntcs]
        assert sorted(pairs) == sorted(expected_pairs)

    def test_every_row_cites_a_source(self):
        # Arrange
        ntc_table = pd.read_csv(NTC_CSV_PATH)

        # Act
        citations = ntc_table["citation"]

        # Assert
        assert citations.notna().all()
        assert (citations.str.strip().str.len() > 0).all()

    def test_line_names_follow_the_border_node_convention(self):
        """Swiss NTCs sit on XX_X_380--XX_380; any other name would write
        the capacity to a line that does not limit the exchange."""
        # Arrange
        expected_names = {
            f"{country}_X_380--{country}_380" for country in SWISS_BORDER_COUNTRIES
        }

        # Act
        line_names = set(pd.read_csv(NTC_CSV_PATH)["line_name"])

        # Assert
        assert line_names == expected_names


class TestNexusePlugin:
    def test_missing_scenario_raises(self, tmp_path: Path):
        # Arrange
        parameters = {"years": [DATABASE_YEAR]}
        expected_message = (
            "ntc_scenario must be set, e.g. ntc_scenario = 'ecoplan_market_coupling'."
        )

        # Act & Assert
        with pytest.raises(NtcConfigurationError, match=re.escape(expected_message)):
            NexusePlugin(parameters, sqlite_scenario(tmp_path / "unused.db"))

    def test_unknown_scenario_raises_when_created(self, tmp_path: Path):
        """The CSV is checked when the plugin is created, before any database work."""
        # Arrange
        parameters = {"ntc_scenario": "any_unknown_scenario", "years": [DATABASE_YEAR]}
        expected_message = (
            f"Scenario 'any_unknown_scenario' not found in {NTC_CSV_PATH}. "
            f"Available scenarios: {[MARKET_COUPLING, NO_COOPERATION]}"
        )

        # Act & Assert
        with pytest.raises(NtcConfigurationError, match=re.escape(expected_message)):
            NexusePlugin(parameters, sqlite_scenario(tmp_path / "unused.db"))

    def test_missing_years_raises(self, tmp_path: Path):
        # Arrange
        parameters = {"ntc_scenario": MARKET_COUPLING}
        expected_message = (
            "years must list the years of the network configurations to "
            "update, e.g. years = [2030, 2040]."
        )

        # Act & Assert
        with pytest.raises(NtcConfigurationError, match=re.escape(expected_message)):
            NexusePlugin(parameters, sqlite_scenario(tmp_path / "unused.db"))

    def test_csv_path_parameter_selects_the_file(
        self, tmp_path: Path, border_database: Path
    ):
        # Arrange: a CSV of its own, with values the shipped CSV does not hold.
        csv_path = write_ntc_csv(tmp_path, [
            f"any_scenario,{DATABASE_YEAR},CH-{country},{country}_X_380--{country}_380,"
            f"{export_mw},{import_mw},any_citation\n"
            for country, export_mw, import_mw in [
                ("AT", 11, 12), ("DE", 21, 22), ("FR", 31, 32), ("IT", 41, 42)
            ]
        ])
        sut = NexusePlugin(
            copy_parameters(
                border_database,
                ntc_scenario="any_scenario",
                years=[DATABASE_YEAR],
                ntc_csv_path=str(csv_path),
            ),
            sqlite_scenario(border_database),
        )

        # Act
        sut.run()

        # Assert
        assert read_line_capacities(border_database) == {
            "AT_X_380--AT_380": (11.0, 12.0),
            "DE_X_380--DE_380": (21.0, 22.0),
            "FR_X_380--FR_380": (31.0, 32.0),
            "IT_X_380--IT_380": (41.0, 42.0),
        }

    @pytest.mark.parametrize("scenario", [MARKET_COUPLING, NO_COOPERATION])
    def test_export_goes_to_rate_a_and_import_to_rate_a2(
        self, border_database: Path, scenario: str
    ):
        # Arrange
        sut = NexusePlugin(
            copy_parameters(border_database, ntc_scenario=scenario, years=[DATABASE_YEAR]),
            sqlite_scenario(border_database),
        )

        # Act
        sut.run()

        # Assert
        assert read_line_capacities(border_database) == EXPECTED_NTC_MW[
            (scenario, DATABASE_YEAR)
        ]

    def test_raises_when_database_is_not_a_copy(self, border_database: Path):
        # Arrange
        parameters = {
            **copy_parameters(border_database, ntc_scenario=MARKET_COUPLING, years=[DATABASE_YEAR]),
            "database_copies": [{"copy_name": "any_other_copy", "original_name": "any"}],
        }
        expected_message = (
            f"Database '{border_database}' is not a copy made by copy_database "
            f"(copies: ['any_other_copy']); run copy_database first, or set "
            f"write_to_database = '{border_database}' to change it in place."
        )

        # Act & Assert
        with pytest.raises(NtcConfigurationError, match=re.escape(expected_message)):
            NexusePlugin(parameters, sqlite_scenario(border_database))

    def test_changes_named_database_in_place(self, border_database: Path):
        """No copy_database ran; write_to_database names the run's database instead."""
        # Arrange
        sut = NexusePlugin(
            {
                "ntc_scenario": MARKET_COUPLING,
                "years": [DATABASE_YEAR],
                "write_to_database": str(border_database),
            },
            sqlite_scenario(border_database),
        )

        # Act
        sut.run()

        # Assert
        assert read_line_capacities(border_database) == EXPECTED_NTC_MW[
            (MARKET_COUPLING, DATABASE_YEAR)
        ]

    def test_raises_when_write_to_database_names_another_database(self, border_database: Path):
        # Arrange: the run's database is a copy, but the playlist names a different one.
        parameters = {
            **copy_parameters(border_database, ntc_scenario=MARKET_COUPLING, years=[DATABASE_YEAR]),
            "write_to_database": "any_other_database",
        }
        expected_message = (
            f"write_to_database is 'any_other_database', but this run uses database "
            f"'{border_database}'; they must be the same."
        )

        # Act & Assert
        with pytest.raises(NtcConfigurationError, match=re.escape(expected_message)):
            NexusePlugin(parameters, sqlite_scenario(border_database))

    def test_dry_run_writes_nothing(self, border_database: Path):
        # Arrange
        capacities_before = read_line_capacities(border_database)
        sut = NexusePlugin(
            copy_parameters(
                border_database, ntc_scenario=MARKET_COUPLING, years=[DATABASE_YEAR], dry_run=True
            ),
            sqlite_scenario(border_database),
        )

        # Act
        sut.run()

        # Assert
        assert read_line_capacities(border_database) == capacities_before

    def test_line_that_is_not_ntc_raises(self, border_database: Path):
        # Arrange
        change_database(
            border_database,
            update(LineData).where(LineData.idLine == 1).values(line_type="AC"),
        )
        sut = NexusePlugin(
            copy_parameters(border_database, ntc_scenario=MARKET_COUPLING, years=[DATABASE_YEAR]),
            sqlite_scenario(border_database),
        )
        expected_message = (
            "idLine 1 ('AT_X_380--AT_380') has line_type 'AC', expected 'NTC'."
        )

        # Act & Assert
        with pytest.raises(NtcDataError, match=re.escape(expected_message)):
            sut.run()

    def test_reversed_line_raises(self, border_database: Path):
        """A line stored from XX_380 to XX_X_380 would swap export and import."""
        # Arrange: the AT line starts at the foreign bus.
        change_database(
            border_database,
            update(LineConfiguration)
            .where(LineConfiguration.idLine == 1)
            .values(idFromBus=2, idToBus=1),
        )
        sut = NexusePlugin(
            copy_parameters(border_database, ntc_scenario=MARKET_COUPLING, years=[DATABASE_YEAR]),
            sqlite_scenario(border_database),
        )
        expected_message = (
            "idLine 1 ('AT_X_380--AT_380') starts at bus 'AT_380', expected "
            "'AT_X_380'; rateA would not be the CH export limit."
        )

        # Act & Assert
        with pytest.raises(NtcDataError, match=re.escape(expected_message)):
            sut.run()

    def test_missing_line_raises(self, border_database: Path):
        # Arrange: the DE line is no longer in the network configuration.
        change_database(
            border_database,
            delete(LineConfiguration).where(LineConfiguration.idLine == 2),
        )
        sut = NexusePlugin(
            copy_parameters(border_database, ntc_scenario=MARKET_COUPLING, years=[DATABASE_YEAR]),
            sqlite_scenario(border_database),
        )
        expected_message = (
            "Line 'DE_X_380--DE_380' (CH-DE) matches 0 lines in network "
            "configuration 4 (year 2040); expected exactly one."
        )

        # Act & Assert
        with pytest.raises(NtcDataError, match=re.escape(expected_message)):
            sut.run()

    def test_ambiguous_line_raises(self, border_database: Path):
        # Arrange: a second line named like the AT border line.
        change_database(border_database, insert(LineData).values(
            idLine=99, LineName="AT_X_380--AT_380", line_type="NTC"
        ))
        change_database(border_database, insert(LineConfiguration).values(
            idNetworkConfig=DATABASE_NETWORK_CONFIG_ID,
            idLine=99,
            LineName="AT_X_380--AT_380",
            idFromBus=1,
            idToBus=2,
        ))
        sut = NexusePlugin(
            copy_parameters(border_database, ntc_scenario=MARKET_COUPLING, years=[DATABASE_YEAR]),
            sqlite_scenario(border_database),
        )
        expected_message = (
            "Line 'AT_X_380--AT_380' (CH-AT) matches 2 lines in network "
            "configuration 4 (year 2040); expected exactly one."
        )

        # Act & Assert
        with pytest.raises(NtcDataError, match=re.escape(expected_message)):
            sut.run()

    def test_line_shared_with_another_year_raises(self, border_database: Path):
        """linedata is keyed by idLine only, so writing a line that a second
        network configuration also uses would change that year too."""
        # Arrange: a 2050 configuration reuses the AT line.
        change_database(border_database, insert(NetworkConfigInfo).values(
            idNetworkConfig=5, year=2050
        ))
        change_database(border_database, insert(LineConfiguration).values(
            idNetworkConfig=5, idLine=1, LineName="AT_X_380--AT_380",
            idFromBus=1, idToBus=2,
        ))
        sut = NexusePlugin(
            copy_parameters(border_database, ntc_scenario=MARKET_COUPLING, years=[DATABASE_YEAR]),
            sqlite_scenario(border_database),
        )
        expected_message = (
            "idLine 1 ('AT_X_380--AT_380') is used by network configurations "
            "[4, 5]; writing it for year 2040 would change the others too."
        )

        # Act & Assert
        with pytest.raises(NtcDataError, match=re.escape(expected_message)):
            sut.run()

    def test_year_without_network_configuration_raises(self, border_database: Path):
        # Arrange: the database only has a 2040 configuration.
        sut = NexusePlugin(
            copy_parameters(border_database, ntc_scenario=MARKET_COUPLING, years=[2050]),
            sqlite_scenario(border_database),
        )
        expected_message = (
            f"Year 2050 matches 0 network configurations [] in database "
            f"'{border_database}'; expected exactly one."
        )

        # Act & Assert
        with pytest.raises(NtcDataError, match=re.escape(expected_message)):
            sut.run()

    def test_year_with_several_network_configurations_raises(
        self, border_database: Path
    ):
        # Arrange: a second configuration also claims 2040.
        change_database(border_database, insert(NetworkConfigInfo).values(
            idNetworkConfig=7, year=DATABASE_YEAR
        ))
        sut = NexusePlugin(
            copy_parameters(border_database, ntc_scenario=MARKET_COUPLING, years=[DATABASE_YEAR]),
            sqlite_scenario(border_database),
        )
        expected_message = (
            f"Year 2040 matches 2 network configurations [4, 7] in database "
            f"'{border_database}'; expected exactly one."
        )

        # Act & Assert
        with pytest.raises(NtcDataError, match=re.escape(expected_message)):
            sut.run()

    def test_failure_leaves_every_line_unchanged(self, border_database: Path):
        """The IT line is written last; its failure must also undo AT, DE, FR."""
        # Arrange
        change_database(
            border_database,
            update(LineData).where(LineData.idLine == 4).values(line_type="AC"),
        )
        capacities_before = read_line_capacities(border_database)
        sut = NexusePlugin(
            copy_parameters(border_database, ntc_scenario=MARKET_COUPLING, years=[DATABASE_YEAR]),
            sqlite_scenario(border_database),
        )

        # Act & Assert
        with pytest.raises(NtcDataError):
            sut.run()

        # Assert: every line keeps its capacities.
        assert read_line_capacities(border_database) == capacities_before
