"""
Tests of the fix_installed_capacity plugin on a temporary SQLite database: the
writes, the scaled profiles, dry_run, the report and the guards.
"""

from dataclasses import dataclass
from pathlib import Path
import re
from typing import Any

import pandas as pd
import pytest
from sqlalchemy import Executable, create_engine, insert, select, update

from nexus_e_interface.scenario import DataContext, Scenario
from nexus_e_interface.tables import (
    BusData,
    GenConfigInfo,
    GenConfiguration,
    GenData,
    ProfileData,
)
from src.plugins.fix_installed_capacity.capacity_requests import REQUIRED_COLUMNS
from src.plugins.fix_installed_capacity.errors import (
    CapacityConfigurationError,
    CapacityDataError,
)
from src.plugins.fix_installed_capacity.nexus_e_plugin import (
    REPORT_FILE_NAME,
    NexusePlugin,
    scale_time_series,
)

CONFIG_ID_BY_YEAR = {2030: 3, 2040: 4}
SWISS_BUS_ID = 1
TIME_SERIES = [1.0, 2.0]
SHARED_PV_PROFILE_ID = 11
"""Used by pv_a in both years, as in the database for configs 3, 4 and 5."""
PV_B_PROFILE_ID = 12
DAM_INFLOW_PROFILE_ID = 13
CSV_HEADER = ",".join(REQUIRED_COLUMNS) + "\n"


@dataclass(frozen=True)
class StoredUnit:
    """The genconfiguration values of one unit that the plugin changes."""

    candidate_unit: int
    pmax_mw: float
    emax_mwh: float | None
    profile_id: int


@dataclass(frozen=True)
class StoredProfile:
    """The profiledata values of one profile that the plugin sets."""

    name: str
    year: int
    time_series: list[float]


def create_unit_database(database_path: Path) -> None:
    """Configs 3 (2030) and 4 (2040), each with candidates pv_a (30 MW) and
    pv_b (10 MW) and an existing dam (100 MW, 10000 MWh) on one Swiss bus."""
    Scenario(DataContext(type="sqlite", name=str(database_path))).create_new_database()
    with create_engine(f"sqlite:///{database_path}").begin() as connection:
        connection.execute(insert(BusData).values(idBus=SWISS_BUS_ID, Country="CH"))
        for profile_id, profile_name in [
            (SHARED_PV_PROFILE_ID, "pv_a_profile"),
            (PV_B_PROFILE_ID, "pv_b_profile"),
            (DAM_INFLOW_PROFILE_ID, "dam_inflow"),
        ]:
            connection.execute(insert(ProfileData).values(
                idProfile=profile_id, name=profile_name, year=2018, timeSeries=TIME_SERIES
            ))
        for gen_id, technology in [(1, "PV-roof"), (2, "PV-roof"), (3, "Dam")]:
            connection.execute(insert(GenData).values(idGen=gen_id, Technology=technology))
        for year, gen_config_id in CONFIG_ID_BY_YEAR.items():
            connection.execute(insert(GenConfigInfo).values(
                idGenConfig=gen_config_id, year=year
            ))
            for gen_id, gen_name, candidate_unit, pmax_mw, emax_mwh, profile_id in [
                (1, "pv_a", 1, 30.0, None, SHARED_PV_PROFILE_ID),
                (2, "pv_b", 1, 10.0, None, PV_B_PROFILE_ID),
                (3, "dam", 0, 100.0, 10000.0, DAM_INFLOW_PROFILE_ID),
            ]:
                connection.execute(insert(GenConfiguration).values(
                    idGenConfig=gen_config_id, idBus=SWISS_BUS_ID, idGen=gen_id,
                    GenName=gen_name, CandidateUnit=candidate_unit, Pmax=pmax_mw,
                    Pmin=0.0, Emax=emax_mwh, idProfile=profile_id,
                ))


def change_database(database_path: Path, statement: Executable) -> None:
    with create_engine(f"sqlite:///{database_path}").begin() as connection:
        connection.execute(statement)


def read_units(database_path: Path, year: int) -> dict[str, StoredUnit]:
    """Return every unit of `year`, by GenName."""
    with create_engine(f"sqlite:///{database_path}").connect() as connection:
        unit_rows = connection.execute(
            select(
                GenConfiguration.GenName, GenConfiguration.CandidateUnit,
                GenConfiguration.Pmax, GenConfiguration.Emax, GenConfiguration.idProfile,
            ).where(GenConfiguration.idGenConfig == CONFIG_ID_BY_YEAR[year])
        ).all()
    return {
        gen_name: StoredUnit(candidate_unit, pmax_mw, emax_mwh, profile_id)
        for gen_name, candidate_unit, pmax_mw, emax_mwh, profile_id in unit_rows
    }


def read_profiles(database_path: Path) -> dict[int, StoredProfile]:
    """Return every profile, by idProfile."""
    with create_engine(f"sqlite:///{database_path}").connect() as connection:
        profile_rows = connection.execute(
            select(ProfileData.idProfile, ProfileData.name, ProfileData.year,
                   ProfileData.timeSeries)
        ).all()
    return {
        profile_id: StoredProfile(name, year, time_series)
        for profile_id, name, year, time_series in profile_rows
    }


def write_capacities_file(folder: Path, csv_rows: list[str]) -> Path:
    capacities_path = folder / "any_capacities.csv"
    capacities_path.write_text(CSV_HEADER + "".join(csv_rows), encoding="utf-8")
    return capacities_path


def copy_parameters(
    database_path: Path, capacities_path: Path, results_path: Path
) -> dict[str, Any]:
    """Plugin parameters for a database that copy_database listed as its copy."""
    return {
        "capacities_file": str(capacities_path),
        "database_copies": [{"copy_name": str(database_path), "original_name": "any"}],
        "results_path": str(results_path),
    }


def sqlite_scenario(database_path: Path) -> Scenario:
    return Scenario(DataContext(type="sqlite", name=str(database_path)))


@pytest.fixture
def unit_database(tmp_path: Path) -> Path:
    database_path = tmp_path / "units.sqlite"
    create_unit_database(database_path)
    return database_path


class TestNexusePlugin:
    def test_fixes_pv_and_scales_profiles_of_fixed_units_only(self, unit_database, tmp_path):
        # Arrange: 40 MW of PV-roof set to 20 MW, so f = 0.5.
        capacities_path = write_capacities_file(tmp_path, ["2040,,CH,PV-roof,20,,any source\n"])
        plugin = NexusePlugin(
            parameters=copy_parameters(unit_database, capacities_path, tmp_path),
            scenario=sqlite_scenario(unit_database),
        )
        profiles_before = read_profiles(unit_database)

        # Act
        plugin.run()

        # Assert
        units_2040 = read_units(unit_database, 2040)
        profiles_after = read_profiles(unit_database)
        assert (units_2040["pv_a"].candidate_unit, units_2040["pv_a"].pmax_mw) == (0, 15.0)
        assert (units_2040["pv_b"].candidate_unit, units_2040["pv_b"].pmax_mw) == (0, 5.0)
        assert profiles_after[units_2040["pv_a"].profile_id] == StoredProfile(
            "pv_a_profile_fix2040", 2040, [0.5, 1.0]
        )
        assert profiles_after[units_2040["pv_b"].profile_id] == StoredProfile(
            "pv_b_profile_fix2040", 2040, [0.5, 1.0]
        )
        assert read_units(unit_database, 2030)["pv_a"] == StoredUnit(
            1, 30.0, None, SHARED_PV_PROFILE_ID
        )
        assert {profile_id: profiles_after[profile_id] for profile_id in profiles_before} == (
            profiles_before
        )

    def test_divides_dam_inflow_and_sets_storage(self, unit_database, tmp_path):
        # Arrange: 100 MW set to 200 MW, so the inflow capacity factor halves.
        capacities_path = write_capacities_file(tmp_path, ["2040,dam,,,200,30000,any source\n"])
        plugin = NexusePlugin(
            parameters=copy_parameters(unit_database, capacities_path, tmp_path),
            scenario=sqlite_scenario(unit_database),
        )

        # Act
        plugin.run()

        # Assert
        dam = read_units(unit_database, 2040)["dam"]
        assert (dam.pmax_mw, dam.emax_mwh) == (200.0, 30000.0)
        assert read_profiles(unit_database)[dam.profile_id] == StoredProfile(
            "dam_inflow_fix2040", 2040, [0.5, 1.0]
        )

    def test_gives_each_year_its_own_scaled_profile(self, unit_database, tmp_path):
        # Arrange: pv_a shares one profile across years; each year scales it differently.
        capacities_path = write_capacities_file(tmp_path, [
            "2030,pv_a,,,60,,any source\n",
            "2040,pv_a,,,15,,any source\n",
        ])
        plugin = NexusePlugin(
            parameters=copy_parameters(unit_database, capacities_path, tmp_path),
            scenario=sqlite_scenario(unit_database),
        )

        # Act
        plugin.run()

        # Assert
        profiles = read_profiles(unit_database)
        assert profiles[read_units(unit_database, 2030)["pv_a"].profile_id] == StoredProfile(
            "pv_a_profile_fix2030", 2030, [2.0, 4.0]
        )
        assert profiles[read_units(unit_database, 2040)["pv_a"].profile_id] == StoredProfile(
            "pv_a_profile_fix2040", 2040, [0.5, 1.0]
        )

    def test_dry_run_reports_and_writes_nothing(self, unit_database, tmp_path):
        # Arrange
        capacities_path = write_capacities_file(tmp_path, ["2040,,CH,PV-roof,20,,any source\n"])
        plugin = NexusePlugin(
            parameters={
                **copy_parameters(unit_database, capacities_path, tmp_path), "dry_run": True
            },
            scenario=sqlite_scenario(unit_database),
        )
        units_before = read_units(unit_database, 2040)
        profiles_before = read_profiles(unit_database)

        # Act
        plugin.run()

        # Assert
        assert read_units(unit_database, 2040) == units_before
        assert read_profiles(unit_database) == profiles_before
        assert (tmp_path / REPORT_FILE_NAME).is_file()

    def test_reports_values_before_and_after(self, unit_database, tmp_path):
        # Arrange: pv_b has no Emax or Emin, so those report cells are empty (NaN).
        capacities_path = write_capacities_file(tmp_path, ["2040,pv_b,,,5,,any source\n"])
        plugin = NexusePlugin(
            parameters=copy_parameters(unit_database, capacities_path, tmp_path),
            scenario=sqlite_scenario(unit_database),
        )
        empty_cell = pytest.approx(float("nan"), nan_ok=True)

        # Act
        plugin.run()

        # Assert
        report = pd.read_csv(tmp_path / REPORT_FILE_NAME)
        assert report.to_dict("records") == [{
            "csv_line": 2, "year": 2040, "gen_name": "pv_b", "country": "CH",
            "technology": "PV-roof", "candidate_unit_before": 1,
            "pmax_mw_before": 10.0, "pmax_mw_after": 5.0,
            "pmin_mw_before": 0.0, "pmin_mw_after": 0.0,
            "emax_mwh_before": empty_cell, "emax_mwh_after": empty_cell,
            "emin_mwh_before": empty_cell, "emin_mwh_after": empty_cell,
            "profile_id_before": PV_B_PROFILE_ID,
            "profile_id_after": read_units(unit_database, 2040)["pv_b"].profile_id,
            "profile_factor": 0.5, "citation": "any source",
        }]

    def test_creates_missing_results_folder(self, unit_database, tmp_path):
        """The plugin can run before any other module has created results_path, as on
        Euler, where euler_run.sbatch sets results_path to a folder that does not exist."""
        # Arrange
        capacities_path = write_capacities_file(tmp_path, ["2040,pv_b,,,5,,any source\n"])
        missing_results_path = tmp_path / "missing" / "nested"
        plugin = NexusePlugin(
            parameters=copy_parameters(unit_database, capacities_path, missing_results_path),
            scenario=sqlite_scenario(unit_database),
        )

        # Act
        plugin.run()

        # Assert
        assert (missing_results_path / REPORT_FILE_NAME).is_file()

    def test_raises_when_one_profile_needs_two_factors(self, unit_database, tmp_path):
        # Arrange: pv_a and pv_b share a profile in 2040, scaled 0.5 and 2.
        change_database(
            unit_database,
            update(GenConfiguration)
            .where(GenConfiguration.GenName == "pv_b")
            .values(idProfile=SHARED_PV_PROFILE_ID),
        )
        capacities_path = write_capacities_file(tmp_path, [
            "2040,pv_a,,,15,,any source\n",
            "2040,pv_b,,,20,,any source\n",
        ])
        plugin = NexusePlugin(
            parameters=copy_parameters(unit_database, capacities_path, tmp_path),
            scenario=sqlite_scenario(unit_database),
        )
        expected_message = (
            f"Profile {SHARED_PV_PROFILE_ID} is used by units of two requests of 2040 "
            f"with factors 0.5 and 2.0; one scaled profile cannot serve both."
        )

        # Act & Assert
        with pytest.raises(CapacityDataError, match=re.escape(expected_message)):
            plugin.run()

    def test_raises_when_year_has_two_configurations(self, unit_database, tmp_path):
        # Arrange
        change_database(unit_database, insert(GenConfigInfo).values(idGenConfig=6, year=2040))
        capacities_path = write_capacities_file(tmp_path, ["2040,pv_a,,,15,,any source\n"])
        plugin = NexusePlugin(
            parameters=copy_parameters(unit_database, capacities_path, tmp_path),
            scenario=sqlite_scenario(unit_database),
        )
        expected_message = (
            f"Year 2040 matches 2 generator configurations [4, 6] in database "
            f"'{unit_database}'; expected exactly one."
        )

        # Act & Assert
        with pytest.raises(CapacityDataError, match=re.escape(expected_message)):
            plugin.run()

    def test_raises_when_database_is_not_a_copy(self, unit_database, tmp_path):
        # Arrange
        capacities_path = write_capacities_file(tmp_path, ["2040,pv_a,,,15,,any source\n"])
        parameters = {
            **copy_parameters(unit_database, capacities_path, tmp_path),
            "database_copies": [{"copy_name": "any_other_copy", "original_name": "any"}],
        }
        expected_message = (
            f"Database '{unit_database}' is not a copy made by copy_database "
            f"(copies: ['any_other_copy']); run copy_database first, or set "
            f"write_to_database = '{unit_database}' to change it in place."
        )

        # Act & Assert
        with pytest.raises(CapacityConfigurationError, match=re.escape(expected_message)):
            NexusePlugin(parameters=parameters, scenario=sqlite_scenario(unit_database))

    def test_changes_named_database_in_place(self, unit_database, tmp_path):
        """No copy_database ran; write_to_database names the run's database instead."""
        # Arrange
        capacities_path = write_capacities_file(tmp_path, ["2040,pv_a,,,15,,any source\n"])
        parameters = {
            **copy_parameters(unit_database, capacities_path, tmp_path),
            "database_copies": [],
            "write_to_database": str(unit_database),
        }
        plugin = NexusePlugin(parameters=parameters, scenario=sqlite_scenario(unit_database))

        # Act
        plugin.run()

        # Assert
        assert read_units(unit_database, 2040)["pv_a"].pmax_mw == 15.0

    def test_raises_when_write_to_database_names_another_database(self, unit_database, tmp_path):
        # Arrange: the run's database is a copy, but the playlist names a different one.
        capacities_path = write_capacities_file(tmp_path, ["2040,pv_a,,,15,,any source\n"])
        parameters = {
            **copy_parameters(unit_database, capacities_path, tmp_path),
            "write_to_database": "any_other_database",
        }
        expected_message = (
            f"write_to_database is 'any_other_database', but this run uses database "
            f"'{unit_database}'; they must be the same."
        )

        # Act & Assert
        with pytest.raises(CapacityConfigurationError, match=re.escape(expected_message)):
            NexusePlugin(parameters=parameters, scenario=sqlite_scenario(unit_database))

    @pytest.mark.parametrize(
        ("missing_parameter", "expected_message"),
        [
            ("capacities_file",
             "capacities_file must be set, e.g. capacities_file = "
             "'src/plugins/fix_installed_capacity/example_capacities.csv'."),
            ("results_path",
             "results_path is not set, so the change report has nowhere to go."),
        ],
    )
    def test_raises_on_missing_parameter(
        self, unit_database, tmp_path, missing_parameter, expected_message
    ):
        # Arrange
        capacities_path = write_capacities_file(tmp_path, ["2040,pv_a,,,15,,any source\n"])
        parameters = {
            **copy_parameters(unit_database, capacities_path, tmp_path),
            missing_parameter: None,
        }

        # Act & Assert
        with pytest.raises(CapacityConfigurationError, match=re.escape(expected_message)):
            NexusePlugin(parameters=parameters, scenario=sqlite_scenario(unit_database))


class TestScaleTimeSeries:
    def test_raises_on_time_series_that_is_not_a_list_of_numbers(self):
        # Arrange
        time_series_as_object = {"any_key": [1.0]}

        # Act & Assert
        with pytest.raises(
            CapacityDataError,
            match=re.escape("Profile 7 holds no list of numbers, so it cannot be scaled."),
        ):
            scale_time_series(time_series_as_object, 2.0, profile_id=7)
