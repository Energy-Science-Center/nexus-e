"""Unit tests for storage_volumes: installed storage volumes derived from the
input database's unit list and the result's built capacity. Tests follow
Arrange / Act / Assert. The unit fixtures mirror the Pathfinder input
databases: existing pumps and dams, candidate batteries of 100 MW / 400 MWh."""

import re

import pandas as pd
import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

from src.plugins.export_results.exporter import Run, SourceTableError
from src.plugins.export_results.storage_volumes import (
    MW_PER_GW,
    POWER_TOLERANCE_MW,
    UNIT_COLUMNS,
    read_generator_units,
    storage_volumes,
)

RUN = Run("schema_a", "inputs_a", "scen-a", "reference", 2050)

CAPACITY_ROW_OF = {"Pump-Open": "Pump", "Battery-TSO": "Battery", "Dam": "Hydro Dam"}


def units_frame(rows: list) -> pd.DataFrame:
    """Rows of (Country, Technology, CandidateUnit, Pmax, Emax, eta_dis)."""
    return pd.DataFrame(rows, columns=UNIT_COLUMNS)


def capacity_frame(rows: dict, year: int = 2050) -> pd.DataFrame:
    return pd.DataFrame({"Row": list(rows), str(year): list(rows.values())})


PATHFINDER_UNITS = units_frame([
    ["CH", "Pump-Open", 0, 300.0, 377_059.0, 1.0],
    ["CH", "Pump-Open", 0, 480.0, 115_778.0, 1.0],
    ["CH", "Dam", 0, 1260.0, 1_126_437.0, 0.99],
    ["CH", "Battery-TSO", 1, 100.0, 400.0, 0.96],
    ["CH", "Battery-TSO", 1, 100.0, 400.0, 0.96],
    ["DE", "Pump-Open", 0, 6424.7, 38_716.7, 1.0],  # another country: ignored
    ["CH", "PV-roof", 0, 50.0, 0.0, 1.0],  # not a storage technology: ignored
])


class TestStorageVolumes:
    def test_existing_units_count_emax_times_efficiency(self):
        # Arrange: no battery built, pumps exactly as in the inputs.
        capacity = capacity_frame({"Pump": 0.78, "Battery": 0.0, "Hydro Dam": 1.26})

        # Act
        volumes = storage_volumes(PATHFINDER_UNITS, capacity, RUN, "CH", CAPACITY_ROW_OF)

        # Assert
        assert volumes["Pump"] == pytest.approx(377_059.0 + 115_778.0)
        assert volumes["Hydro Dam"] == pytest.approx(1_126_437.0 * 0.99)
        assert volumes["Battery"] == 0.0

    def test_built_candidates_are_valued_at_their_ratio(self):
        # Arrange: 0.1 GW of batteries built from 4-hour candidates at 96 %.
        capacity = capacity_frame({"Pump": 0.78, "Battery": 0.1, "Hydro Dam": 1.26})

        # Act
        volumes = storage_volumes(PATHFINDER_UNITS, capacity, RUN, "CH", CAPACITY_ROW_OF)

        # Assert
        assert volumes["Battery"] == pytest.approx(100.0 * 4.0 * 0.96)

    def test_other_countries_are_ignored(self):
        # Arrange: the German pump has 6.4 GW; Swiss capacity must not see it.
        capacity = capacity_frame({"Pump": 0.78, "Battery": 0.0, "Hydro Dam": 1.26})

        # Act
        volumes = storage_volumes(PATHFINDER_UNITS, capacity, RUN, "CH", CAPACITY_ROW_OF)

        # Assert: the two Swiss pumps only
        assert volumes["Pump"] == pytest.approx(377_059.0 + 115_778.0)

    def test_capacity_within_tolerance_of_existing_builds_nothing(self):
        # Arrange: the results table rounds to 0.01 MW.
        capacity = capacity_frame({"Pump": 0.78 + 0.9 * POWER_TOLERANCE_MW / MW_PER_GW,
                                   "Battery": 0.0, "Hydro Dam": 1.26})

        # Act
        volumes = storage_volumes(PATHFINDER_UNITS, capacity, RUN, "CH", CAPACITY_ROW_OF)

        # Assert
        assert volumes["Pump"] == pytest.approx(377_059.0 + 115_778.0)

    def test_capacity_below_existing_raises(self):
        # Arrange: the result reports less pump capacity than its inputs hold.
        capacity = capacity_frame({"Pump": 0.5, "Battery": 0.0, "Hydro Dam": 1.26})

        # Act & Assert
        with pytest.raises(SourceTableError):
            storage_volumes(PATHFINDER_UNITS, capacity, RUN, "CH", CAPACITY_ROW_OF)

    def test_built_capacity_without_candidates_raises(self):
        # Arrange: more pump capacity than the existing units, no candidates.
        capacity = capacity_frame({"Pump": 1.0, "Battery": 0.0, "Hydro Dam": 1.26})

        # Act & Assert
        expected_message = "export_results: schema_a built 'Pump' capacity beyond the existing units, but inputs_a lists no candidate units to take the energy-to-power ratio from."
        with pytest.raises(SourceTableError, match=re.escape(expected_message)):
            storage_volumes(PATHFINDER_UNITS, capacity, RUN, "CH", CAPACITY_ROW_OF)

    def test_candidates_with_different_ratios_raise(self):
        # Arrange: a 4-hour and an 8-hour candidate; 0.1 GW built.
        units = units_frame([
            ["CH", "Battery-TSO", 1, 100.0, 400.0, 0.96],
            ["CH", "Battery-TSO", 1, 100.0, 800.0, 0.96],
        ])
        capacity = capacity_frame({"Battery": 0.1})

        # Act & Assert
        with pytest.raises(SourceTableError):
            storage_volumes(units, capacity, RUN, "CH", {"Battery-TSO": "Battery"})

    def test_missing_capacity_row_raises(self):
        # Arrange
        capacity = capacity_frame({"Pump": 0.78, "Hydro Dam": 1.26})

        # Act & Assert
        with pytest.raises(SourceTableError):
            storage_volumes(PATHFINDER_UNITS, capacity, RUN, "CH", CAPACITY_ROW_OF)

    def test_null_built_capacity_raises(self):
        # Arrange: a NULL cell must not read as "nothing built"
        capacity = capacity_frame({"Pump": float("nan"), "Battery": 0.0, "Hydro Dam": 1.26})

        # Act & Assert
        expected_message = "export_results: capacity table in schema_a has no value for 'Pump' (needed for ['Pump-Open']); rows: ['Battery', 'Hydro Dam', 'Pump']."
        with pytest.raises(SourceTableError, match=re.escape(expected_message)):
            storage_volumes(PATHFINDER_UNITS, capacity, RUN, "CH", CAPACITY_ROW_OF)

    def test_missing_year_column_raises(self):
        # Arrange
        capacity = capacity_frame({"Pump": 0.78, "Battery": 0.0, "Hydro Dam": 1.26}, year=2040)

        # Act & Assert
        with pytest.raises(SourceTableError):
            storage_volumes(PATHFINDER_UNITS, capacity, RUN, "CH", CAPACITY_ROW_OF)

    def test_null_rating_raises(self):
        # Arrange
        units = units_frame([["CH", "Pump-Open", 0, 300.0, float("nan"), 1.0]])
        capacity = capacity_frame({"Pump": 0.3})

        # Act & Assert
        with pytest.raises(SourceTableError):
            storage_volumes(units, capacity, RUN, "CH", {"Pump-Open": "Pump"})

    def test_unknown_candidate_kind_raises(self):
        # Arrange: a CandidateUnit of 2 is neither existing nor candidate.
        # With nothing built, silently skipping the unit would pass, so the
        # check itself must raise.
        units = units_frame([["CH", "Pump-Open", 2, 300.0, 1000.0, 1.0]])
        capacity = capacity_frame({"Pump": 0.0})

        # Act & Assert
        expected_message = "export_results: inputs_a has CandidateUnit values [2]; only 0 (existing) and 1 (candidate) are understood."
        with pytest.raises(SourceTableError, match=re.escape(expected_message)):
            storage_volumes(units, capacity, RUN, "CH", {"Pump-Open": "Pump"})

    def test_two_technologies_share_one_capacity_row(self):
        # Arrange: open and closed pumps both aggregate into "Pump".
        units = units_frame([
            ["CH", "Pump-Open", 0, 300.0, 1000.0, 1.0],
            ["CH", "Pump-Closed", 0, 200.0, 500.0, 1.0],
        ])
        capacity = capacity_frame({"Pump": 0.5})

        # Act
        volumes = storage_volumes(
            units, capacity, RUN, "CH", {"Pump-Open": "Pump", "Pump-Closed": "Pump"}
        )

        # Assert
        assert volumes == {"Pump": pytest.approx(1500.0)}


class TestReadGeneratorUnits:
    """The scenario lookup runs on sqlite; the stored procedure call needs
    the real input server and is left to integration."""

    def engine_with_scenarios(self, years: list[int]) -> Engine:
        engine = create_engine("sqlite://")
        pd.DataFrame({"idScenario": range(1, len(years) + 1), "Year": years}).to_sql(
            "scenarioconfiguration", engine, index=False
        )
        return engine

    def test_year_without_a_scenario_raises(self):
        # Arrange
        engine = self.engine_with_scenarios([2030, 2040])

        # Act & Assert
        expected_message = "export_results: input database inputs_a has 0 scenarioconfiguration rows for year 2050; exactly one is needed to call getGeneratorData."
        with engine.connect() as connection:
            with pytest.raises(SourceTableError, match=re.escape(expected_message)):
                read_generator_units(connection, RUN)

    def test_year_with_two_scenarios_raises(self):
        # Arrange
        engine = self.engine_with_scenarios([2050, 2050])

        # Act & Assert
        with engine.connect() as connection:
            with pytest.raises(SourceTableError):
                read_generator_units(connection, RUN)
