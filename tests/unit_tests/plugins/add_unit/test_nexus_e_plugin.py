"""
Tests of the add_unit plugin on temporary SQLite databases: a source database
holding the template units and a target database copy that receives new units.
"""

from pathlib import Path
import re
from typing import Any

import pandas as pd
import pytest
from sqlalchemy import Executable, MetaData, Table, create_engine, insert, select, text
from sqlalchemy.dialects import mysql

from nexus_e_interface.scenario import DataContext, Scenario
from nexus_e_interface.tables import (
    BusData,
    GenConfigInfo,
    GenConfiguration,
    GenConfigurationExtra,
    GenData,
    ProfileData,
)
from plugins.add_unit.nexus_e_plugin import (
    AddUnitConfigurationError,
    REPORT_FILE_NAME,
    NexusePlugin,
    _reflect_floats_as_float,
)
from plugins.add_unit.unit_requests import REQUIRED_COLUMNS, AddUnitDataError

CSV_HEADER = ",".join(REQUIRED_COLUMNS) + "\n"
TARGET_BUS_ID = 7
TARGET_CONFIG_ID_BY_YEAR = {2040: 4, 2050: 5}
HIGHEST_TARGET_GEN_ID = 3
"""The target's units have idGen 1 and 3, so new units get 4, 5, ..."""
TEMPLATE_GEN_ID = 9
TEMPLATE_PMAX_MW_BY_YEAR = {2030: 25.0, 2050: 50.0}
"""The template's Pmax in each source configuration; the latest one is copied."""
NOT_IN_ORM_COLUMN = "QT"
"""A gendata column of the real databases that the ORM does not declare."""


def create_source_database(database_path: Path) -> None:
    """Configs 3 (2030) and 5 (2050) with 'geo_template' in both, and in 2050 a
    'pv_template' that has a profile."""
    _create_database_with_not_in_orm_column(database_path)
    with create_engine(f"sqlite:///{database_path}").begin() as connection:
        connection.execute(insert(BusData).values(idBus=1, BusName="source_bus"))
        connection.execute(insert(ProfileData).values(idProfile=11, name="pv_profile"))
        connection.execute(insert(GenConfigInfo).values(idGenConfig=3, year=2030))
        connection.execute(insert(GenConfigInfo).values(idGenConfig=5, year=2050))
        gendata_with_not_in_orm_column = Table("gendata", MetaData(), autoload_with=connection)
        connection.execute(insert(gendata_with_not_in_orm_column).values(
            idGen=TEMPLATE_GEN_ID, GenName="geo_template", GenType="RES",
            Technology="Geothermal-Advanced", UnitType="Dispatchable",
            StartYr=2050.0, EndYr=2100.0, GenEffic=1.0, CO2Rate=0.0,
            RU=10.0, RD=12.0, RU_start=6.0, RD_shutd=8.0, UT=0, DT=0, Pini=20.0,
            Tini=0.0, Lifetime=60.0, **{NOT_IN_ORM_COLUMN: 3.0},
        ))
        connection.execute(insert(GenData).values(idGen=10, GenName="pv_template"))
        for year, gen_config_id in [(2030, 3), (2050, 5)]:
            connection.execute(insert(GenConfiguration).values(
                idGenConfig=gen_config_id, idBus=1, idGen=TEMPLATE_GEN_ID,
                GenName="geo_template", CandidateUnit=1,
                Pmax=TEMPLATE_PMAX_MW_BY_YEAR[year], Pmin=5.0, Qmax=0.0, Qmin=0.0,
                VOM_Cost=1.04, FOM_Cost=215000.0, InvCost=1330328.0, InvCost_E=0.0,
                InvCost_Charge=0.0, StartCost=0.0, TotVarCost=1.04, FuelType="none",
                CO2Type="CO2", status=1.0,
            ))
        connection.execute(insert(GenConfiguration).values(
            idGenConfig=5, idBus=1, idGen=10, GenName="pv_template", idProfile=11,
            Pmax=10.0,
        ))


def create_target_database(database_path: Path) -> None:
    """Configs 4 (2040) and 5 (2050), buses 'any_bus' and 'other_bus', and one
    'existing_unit' (idGen 1) in 2040; idGen 3 is a unit with no configuration."""
    _create_database_with_not_in_orm_column(database_path)
    with create_engine(f"sqlite:///{database_path}").begin() as connection:
        connection.execute(insert(BusData).values(idBus=TARGET_BUS_ID, BusName="any_bus"))
        connection.execute(insert(BusData).values(idBus=8, BusName="other_bus"))
        for year, gen_config_id in TARGET_CONFIG_ID_BY_YEAR.items():
            connection.execute(insert(GenConfigInfo).values(
                idGenConfig=gen_config_id, year=year
            ))
        connection.execute(insert(GenData).values(idGen=1, GenName="existing_unit"))
        connection.execute(insert(GenData).values(
            idGen=HIGHEST_TARGET_GEN_ID, GenName="unit_without_configuration"
        ))
        connection.execute(insert(GenConfiguration).values(
            idGenConfig=4, idBus=TARGET_BUS_ID, idGen=1, GenName="existing_unit",
            Pmax=1.0,
        ))


def _create_database_with_not_in_orm_column(database_path: Path) -> None:
    Scenario(DataContext(type="sqlite", name=str(database_path))).create_new_database()
    change_database(
        database_path, text(f"ALTER TABLE gendata ADD COLUMN {NOT_IN_ORM_COLUMN} FLOAT")
    )


def change_database(database_path: Path, statement: Executable) -> None:
    with create_engine(f"sqlite:///{database_path}").begin() as connection:
        connection.execute(statement)


def read_rows(database_path: Path, table_name: str, gen_name: str) -> list[dict[str, Any]]:
    """Return every row of `table_name` whose GenName is gen_name, with all its columns."""
    with create_engine(f"sqlite:///{database_path}").connect() as connection:
        unit_table = Table(table_name, MetaData(), autoload_with=connection)
        unit_rows = connection.execute(
            select(unit_table).where(unit_table.c.GenName == gen_name)
        ).all()
    return [dict(unit_row._mapping) for unit_row in unit_rows]


def write_units_file(folder: Path, csv_rows: list[str]) -> Path:
    units_path = folder / "any_units.csv"
    units_path.write_text(CSV_HEADER + "".join(csv_rows), encoding="utf-8")
    return units_path


def unit_row(
    source_path: Path,
    new_gen_name: str = "any_new_unit",
    template_gen_name: str = "geo_template",
    year: int = 2040,
    bus_name: str = "any_bus",
    capacity_mw: float = 100.0,
) -> str:
    """One CSV row; by default 100 MW from the 50 MW geo_template, so ratio 2."""
    return (
        f"{year},{source_path},{template_gen_name},{new_gen_name},{bus_name},"
        f"any_new_technology,{capacity_mw},any source\n"
    )


def copy_parameters(
    database_path: Path, units_path: Path, results_path: Path
) -> dict[str, Any]:
    """Plugin parameters for a database that copy_database listed as its copy."""
    return {
        "units_file": str(units_path),
        "database_copies": [{"copy_name": str(database_path), "original_name": "any"}],
        "results_path": str(results_path),
    }


def make_plugin(
    target_path: Path, csv_rows: list[str], results_path: Path, dry_run: bool = False
) -> NexusePlugin:
    units_path = write_units_file(target_path.parent, csv_rows)
    return NexusePlugin(
        parameters={**copy_parameters(target_path, units_path, results_path), "dry_run": dry_run},
        scenario=Scenario(DataContext(type="sqlite", name=str(target_path))),
    )


@pytest.fixture
def source_path(tmp_path: Path) -> Path:
    database_path = tmp_path / "any_source.sqlite"
    create_source_database(database_path)
    return database_path


@pytest.fixture
def target_path(tmp_path: Path) -> Path:
    database_path = tmp_path / "target.sqlite"
    create_target_database(database_path)
    return database_path


@pytest.fixture
def results_path(tmp_path: Path) -> Path:
    return tmp_path / "results"


class TestNexusePlugin:
    def test_adds_unit_copied_from_latest_template_configuration(
        self, source_path, target_path, results_path
    ):
        # Arrange: 100 MW from the template's 2050 row (50 MW), so ratio 2.
        plugin = make_plugin(target_path, [unit_row(source_path)], results_path)
        [template_gendata] = read_rows(source_path, "gendata", "geo_template")
        [template_configuration_2050] = [
            configuration_row
            for configuration_row in read_rows(source_path, "genconfiguration", "geo_template")
            if configuration_row["idGenConfig"] == 5
        ]

        # Act
        plugin.run()

        # Assert: every other column, QT included, is the template's.
        new_gen_id = HIGHEST_TARGET_GEN_ID + 1
        assert read_rows(target_path, "gendata", "any_new_unit") == [{
            **template_gendata,
            "idGen": new_gen_id, "GenName": "any_new_unit",
            "Technology": "any_new_technology", "StartYr": 2040.0, "EndYr": 2100.0,
            "RU": 20.0, "RD": 24.0, "RU_start": 12.0, "RD_shutd": 16.0, "Pini": 40.0,
        }]
        assert read_rows(target_path, "genconfiguration", "any_new_unit") == [{
            **template_configuration_2050,
            "idGenConfig": TARGET_CONFIG_ID_BY_YEAR[2040], "idBus": TARGET_BUS_ID,
            "idGen": new_gen_id, "GenName": "any_new_unit", "CandidateUnit": 0,
            "Pmax": 100.0, "Pmin": 10.0,
        }]

    def test_gives_each_new_unit_the_next_free_id(
        self, source_path, target_path, results_path
    ):
        # Arrange
        plugin = make_plugin(target_path, [
            unit_row(source_path, new_gen_name="first_new_unit", year=2040),
            unit_row(source_path, new_gen_name="second_new_unit", year=2050),
        ], results_path)

        # Act
        plugin.run()

        # Assert
        assert [
            (configuration_row["idGen"], configuration_row["idGenConfig"])
            for gen_name in ["first_new_unit", "second_new_unit"]
            for configuration_row in read_rows(target_path, "genconfiguration", gen_name)
        ] == [
            (HIGHEST_TARGET_GEN_ID + 1, TARGET_CONFIG_ID_BY_YEAR[2040]),
            (HIGHEST_TARGET_GEN_ID + 2, TARGET_CONFIG_ID_BY_YEAR[2050]),
        ]

    def test_dry_run_reports_and_writes_nothing(
        self, source_path, target_path, results_path
    ):
        # Arrange
        plugin = make_plugin(target_path, [unit_row(source_path)], results_path, dry_run=True)

        # Act
        plugin.run()

        # Assert
        assert read_rows(target_path, "gendata", "any_new_unit") == []
        assert read_rows(target_path, "genconfiguration", "any_new_unit") == []
        assert (results_path / REPORT_FILE_NAME).is_file()

    def test_reports_each_added_unit(self, source_path, target_path, results_path):
        # Arrange
        plugin = make_plugin(target_path, [unit_row(source_path)], results_path)

        # Act
        plugin.run()

        # Assert
        report = pd.read_csv(results_path / REPORT_FILE_NAME)
        assert report.to_dict("records") == [{
            "csv_line": 2, "year": 2040, "new_gen_name": "any_new_unit",
            "new_gen_id": HIGHEST_TARGET_GEN_ID + 1, "technology": "any_new_technology",
            "bus_name": "any_bus", "bus_id": TARGET_BUS_ID,
            "gen_config_id": TARGET_CONFIG_ID_BY_YEAR[2040], "pmax_mw": 100.0,
            "source_database": str(source_path), "template_gen_name": "geo_template",
            "template_gen_id": TEMPLATE_GEN_ID, "template_year": 2050,
            "template_pmax_mw": 50.0, "pmax_ratio": 2.0,
            "start_year": 2040.0, "end_year": 2100.0, "citation": "any source",
        }]

    def test_creates_missing_results_folder(self, source_path, target_path, tmp_path):
        """On Euler, results_path can name a folder no module has created yet."""
        # Arrange
        missing_results_path = tmp_path / "missing" / "nested"
        plugin = make_plugin(target_path, [unit_row(source_path)], missing_results_path)

        # Act
        plugin.run()

        # Assert
        assert (missing_results_path / REPORT_FILE_NAME).is_file()

    def test_writes_nothing_when_a_later_row_fails(
        self, source_path, target_path, results_path
    ):
        # Arrange: the first row is valid; the second names no bus of the target.
        plugin = make_plugin(target_path, [
            unit_row(source_path, new_gen_name="first_new_unit"),
            unit_row(source_path, new_gen_name="second_new_unit", bus_name="any_unknown_bus"),
        ], results_path)

        # Act & Assert
        with pytest.raises(AddUnitDataError):
            plugin.run()

        # Assert: the valid first row is rolled back too.
        assert read_rows(target_path, "gendata", "first_new_unit") == []

    def test_raises_when_source_database_is_missing(
        self, target_path, results_path, tmp_path
    ):
        # Arrange
        absent_source_path = tmp_path / "any_absent_source.sqlite"
        plugin = make_plugin(target_path, [unit_row(absent_source_path)], results_path)
        expected_message = (
            f"line 2 ('any_new_unit', 2040): source database '{absent_source_path}' "
            f"does not exist."
        )

        # Act & Assert
        with pytest.raises(AddUnitDataError, match=re.escape(expected_message)):
            plugin.run()

    @pytest.mark.parametrize(
        ("template_gen_ids", "expected_match"),
        [([], "matches 0 units"), ([12, 13], "matches 2 units")],
        ids=["missing", "ambiguous"],
    )
    def test_raises_unless_template_matches_one_unit(
        self, source_path, target_path, results_path, template_gen_ids, expected_match
    ):
        # Arrange: each idGen gets a gendata row and a 2050 row named 'any_template'.
        for template_gen_id in template_gen_ids:
            change_database(source_path, insert(GenData).values(
                idGen=template_gen_id, GenName="any_template"
            ))
            change_database(source_path, insert(GenConfiguration).values(
                idGenConfig=5, idBus=1, idGen=template_gen_id, GenName="any_template",
            ))
        plugin = make_plugin(
            target_path, [unit_row(source_path, template_gen_name="any_template")],
            results_path,
        )
        expected_message = (
            f"line 2 ('any_new_unit', 2040): template 'any_template' {expected_match} "
            f"in '{source_path}' (idGen {template_gen_ids}); expected exactly one."
        )

        # Act & Assert
        with pytest.raises(AddUnitDataError, match=re.escape(expected_message)):
            plugin.run()

    def test_raises_when_template_has_two_rows_in_its_latest_year(
        self, source_path, target_path, results_path
    ):
        # Arrange: the template also sits on a second bus in 2050.
        change_database(source_path, insert(GenConfiguration).values(
            idGenConfig=5, idBus=2, idGen=TEMPLATE_GEN_ID, GenName="geo_template", Pmax=1.0,
        ))
        plugin = make_plugin(target_path, [unit_row(source_path)], results_path)
        expected_message = (
            f"line 2 ('any_new_unit', 2040): template 'geo_template' has 2 "
            f"genconfiguration rows in 2050 in '{source_path}'; expected exactly one."
        )

        # Act & Assert
        with pytest.raises(AddUnitDataError, match=re.escape(expected_message)):
            plugin.run()

    def test_raises_when_template_has_extra_configuration(
        self, source_path, target_path, results_path
    ):
        # Arrange: genconfiguration_extra holds the P2X parameters of a unit.
        change_database(source_path, insert(GenConfigurationExtra).values(
            idGenConfig=5, idGen=TEMPLATE_GEN_ID, GenName="geo_template",
        ))
        plugin = make_plugin(target_path, [unit_row(source_path)], results_path)
        expected_message = (
            f"line 2 ('any_new_unit', 2040): template 'geo_template' has 1 rows in "
            f"genconfiguration_extra of '{source_path}'; add_unit does not copy them."
        )

        # Act & Assert
        with pytest.raises(AddUnitDataError, match=re.escape(expected_message)):
            plugin.run()

    def test_raises_when_template_has_profile(self, source_path, target_path, results_path):
        # Arrange
        plugin = make_plugin(
            target_path, [unit_row(source_path, template_gen_name="pv_template")],
            results_path,
        )
        expected_message = (
            f"line 2 ('any_new_unit', 2040): template 'pv_template' in '{source_path}' "
            f"has idProfile 11; profiles belong to one database, so add_unit does not "
            f"copy them."
        )

        # Act & Assert
        with pytest.raises(AddUnitDataError, match=re.escape(expected_message)):
            plugin.run()

    @pytest.mark.parametrize(
        ("bus_name", "expected_bus_ids"),
        [("any_unknown_bus", []), ("twice_named_bus", [8, 9])],
        ids=["missing", "ambiguous"],
    )
    def test_raises_unless_bus_name_matches_one_bus(
        self, source_path, target_path, results_path, bus_name, expected_bus_ids
    ):
        # Arrange: buses 8 and 9 share one name.
        change_database(target_path, text(
            "UPDATE busdata SET BusName = 'twice_named_bus' WHERE idBus = 8"
        ))
        change_database(target_path, insert(BusData).values(idBus=9, BusName="twice_named_bus"))
        plugin = make_plugin(target_path, [unit_row(source_path, bus_name=bus_name)], results_path)
        expected_message = (
            f"line 2 ('any_new_unit', 2040): BusName '{bus_name}' matches "
            f"{len(expected_bus_ids)} buses {expected_bus_ids} in '{target_path}'; "
            f"expected exactly one."
        )

        # Act & Assert
        with pytest.raises(AddUnitDataError, match=re.escape(expected_message)):
            plugin.run()

    @pytest.mark.parametrize(
        "existing_gen_name",
        [
            "existing_unit",  # in gendata and genconfiguration
            "unit_without_configuration",  # in gendata only
            "configuration_only_name",  # in genconfiguration only
        ],
    )
    def test_raises_when_new_name_exists_in_target(
        self, source_path, target_path, results_path, existing_gen_name
    ):
        # Arrange: a genconfiguration GenName that differs from its gendata GenName.
        change_database(target_path, insert(GenConfiguration).values(
            idGenConfig=5, idBus=TARGET_BUS_ID, idGen=1, GenName="configuration_only_name",
        ))
        plugin = make_plugin(
            target_path, [unit_row(source_path, new_gen_name=existing_gen_name)],
            results_path,
        )
        expected_message = (
            f"line 2 ('{existing_gen_name}', 2040): new_GenName '{existing_gen_name}' "
            f"already exists in '{target_path}'."
        )

        # Act & Assert
        with pytest.raises(AddUnitDataError, match=re.escape(expected_message)):
            plugin.run()

    @pytest.mark.parametrize(
        ("year", "expected_config_ids"),
        [(2030, []), (2050, [5, 6])],
        ids=["no configuration", "two configurations"],
    )
    def test_raises_unless_year_has_one_configuration(
        self, source_path, target_path, results_path, year, expected_config_ids
    ):
        # Arrange
        change_database(target_path, insert(GenConfigInfo).values(idGenConfig=6, year=2050))
        plugin = make_plugin(target_path, [unit_row(source_path, year=year)], results_path)
        expected_message = (
            f"Year {year} matches {len(expected_config_ids)} generator configurations "
            f"{expected_config_ids} in database '{target_path}'; expected exactly one."
        )

        # Act & Assert
        with pytest.raises(AddUnitDataError, match=re.escape(expected_message)):
            plugin.run()

    def test_raises_when_copied_tables_have_other_columns(
        self, source_path, target_path, results_path
    ):
        # Arrange: a column the target lacks would be lost from the copy.
        change_database(
            source_path, text("ALTER TABLE gendata ADD COLUMN any_source_only_column FLOAT")
        )
        plugin = make_plugin(target_path, [unit_row(source_path)], results_path)
        expected_message = (
            f"Columns of gendata differ between source '{source_path}' and target "
            f"'{target_path}': only in source ['any_source_only_column'], "
            f"only in target []."
        )

        # Act & Assert
        with pytest.raises(AddUnitDataError, match=re.escape(expected_message)):
            plugin.run()

    def test_raises_when_database_is_not_a_copy(self, target_path, tmp_path):
        # Arrange
        units_path = write_units_file(tmp_path, ["2040,src,tmpl,new,bus,tech,1,cite\n"])
        parameters = {
            **copy_parameters(target_path, units_path, tmp_path),
            "database_copies": [{"copy_name": "any_other_copy", "original_name": "any"}],
        }
        expected_message = (
            f"Database '{target_path}' is not a copy made by copy_database "
            f"(copies: ['any_other_copy']); run copy_database first, or set "
            f"write_to_database = '{target_path}' to change it in place."
        )

        # Act & Assert
        with pytest.raises(AddUnitConfigurationError, match=re.escape(expected_message)):
            NexusePlugin(
                parameters=parameters,
                scenario=Scenario(DataContext(type="sqlite", name=str(target_path))),
            )

    def test_changes_named_database_in_place(self, source_path, target_path, results_path):
        """No copy_database ran; write_to_database names the run's database instead."""
        # Arrange
        units_path = write_units_file(target_path.parent, [unit_row(source_path)])
        parameters = {
            **copy_parameters(target_path, units_path, results_path),
            "database_copies": [],
            "write_to_database": str(target_path),
        }
        plugin = NexusePlugin(
            parameters=parameters,
            scenario=Scenario(DataContext(type="sqlite", name=str(target_path))),
        )

        # Act
        plugin.run()

        # Assert: the unit is in the run's own database, in its 2040 configuration.
        assert [
            (configuration_row["idGenConfig"], configuration_row["Pmax"])
            for configuration_row in read_rows(target_path, "genconfiguration", "any_new_unit")
        ] == [(TARGET_CONFIG_ID_BY_YEAR[2040], 100.0)]

    def test_raises_when_write_to_database_names_another_database(self, target_path, tmp_path):
        # Arrange: the run's database is a copy, but the playlist names a different one.
        units_path = write_units_file(tmp_path, ["2040,src,tmpl,new,bus,tech,1,cite\n"])
        parameters = {
            **copy_parameters(target_path, units_path, tmp_path),
            "write_to_database": "any_other_database",
        }
        expected_message = (
            f"write_to_database is 'any_other_database', but this run uses database "
            f"'{target_path}'; they must be the same."
        )

        # Act & Assert
        with pytest.raises(AddUnitConfigurationError, match=re.escape(expected_message)):
            NexusePlugin(
                parameters=parameters,
                scenario=Scenario(DataContext(type="sqlite", name=str(target_path))),
            )

    @pytest.mark.parametrize(
        ("missing_parameter", "expected_message"),
        [
            ("units_file",
             "units_file must be set, e.g. units_file = "
             "'src/plugins/add_unit/example_units.csv'."),
            ("results_path",
             "results_path is not set, so the report of added units has nowhere to go."),
        ],
    )
    def test_raises_on_missing_parameter(
        self, target_path, tmp_path, missing_parameter, expected_message
    ):
        # Arrange
        units_path = write_units_file(tmp_path, ["2040,src,tmpl,new,bus,tech,1,cite\n"])
        parameters = {
            **copy_parameters(target_path, units_path, tmp_path),
            missing_parameter: None,
        }

        # Act & Assert
        with pytest.raises(AddUnitConfigurationError, match=re.escape(expected_message)):
            NexusePlugin(
                parameters=parameters,
                scenario=Scenario(DataContext(type="sqlite", name=str(target_path))),
            )


class TestReflectFloatsAsFloat:
    def test_makes_reflected_mysql_double_return_float(self):
        """MySQL DOUBLE columns, reflected, return Decimal, which cannot be scaled by
        a float; SQLite columns return float already, so the tests above cannot show it."""
        # Arrange
        column_info = {"name": "Pmax", "type": mysql.DOUBLE()}

        # Act
        _reflect_floats_as_float(None, None, column_info)

        # Assert
        assert column_info["type"].asdecimal is False
