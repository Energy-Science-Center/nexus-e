"""Unit tests for pathfinder_graphs: the report-figure data files. Pure
functions on small frames shaped like the result tables; the readers need
a database and are left to integration. Tests follow Arrange / Act / Assert."""

import re

import pandas as pd
import pytest

from src.plugins.export_results.cross import GWH_PER_TWH
from src.plugins.export_results.exporter import (
    Config,
    ConfigurationError,
    Run,
    SourceTableError,
)
from src.plugins.export_results.pathfinder_graphs import (
    HOURS_PER_YEAR,
    PathfinderGraphs,
    RunSources,
    energy_imports,
    hydro_vs_peak,
    shifted_demand,
    system_cost,
)

RUN = Run("schema_a", "inputs_a", "evflex", "no-exp", 2050)


def make_settings(**overrides) -> Config:
    parameters = {"scenario_group": "pathfndr-sr5", "results_folder": "unused"}
    parameters.update(overrides)
    return Config(**parameters)


def flows_frame() -> pd.DataFrame:
    """Twelve months; gross columns are decoys, non-transit ones count."""
    return pd.DataFrame({
        "Month": list(range(1, 13)),
        "DE Imports": [5000.0] * 12,
        "DE Exports": [-5000.0] * 12,
        "DE Imports_Non_Transit": [1000.0] * 12,
        "FR Imports_Non_Transit": [200.0] * 12,
        "DE Exports_Non_Transit": [-1300.0] * 12,
        "FR Exports_Non_Transit": [-100.0] * 12,
        "DE Imports_Transit": [4000.0] * 12,
    })


def annual_frame(rows: dict, year: int = 2050) -> pd.DataFrame:
    return pd.DataFrame({"Row": list(rows), str(year): list(rows.values())})


def hourly_frame(ev_shift: float = 0.2, hp_shift: float = 0.4) -> pd.DataFrame:
    """One full year: 10 GW of load peaking at 12.59 GW in hour 100, flat shifts."""
    frame = pd.DataFrame({
        "Hour": list(range(HOURS_PER_YEAR)),
        "Load (Total)": [10.0] * HOURS_PER_YEAR,
        "EMob Shift": [ev_shift] * HOURS_PER_YEAR,
        "HP Shift": [hp_shift] * HOURS_PER_YEAR,
    })
    frame.loc[100, "Load (Total)"] = 12.59
    return frame


def costs_frame() -> pd.DataFrame:
    return pd.DataFrame({
        "Row": ["Investments 2050", "Transmission 2050", "Variable Operation",
                "Fixed Operation", "Trading"],
        "2050": [3.1e9, 0.0, 0.9e9, 1.4e9, -0.2e9],
    })


def sources(**overrides) -> RunSources:
    fields = {
        "flows_monthly": flows_frame(),
        "demand_annual": annual_frame({"idProfile": 44e6, "idProfile_eMobility": 9e6}),
        # net imports: (1000+200-1300-100) GWh * 12 = -2.4 TWh
        "generation_annual": annual_frame({"Nuclear": 0.0, "Imports (Net)": -2.4}),
        "capacity": annual_frame({"Hydro Dam": 8.6, "Pump": 6.4, "Battery": 0.1}),
        "hourly_generation": hourly_frame(),
        "costs": costs_frame(),
    }
    fields.update(overrides)
    return RunSources(**fields)


class TestEnergyImports:
    def test_non_transit_columns_sum_to_twh(self):
        # Act
        [row] = energy_imports(sources(), RUN, make_settings())

        # Assert
        assert row["imports_twh"] == pytest.approx(14.4)
        assert row["exports_twh"] == pytest.approx(16.8)
        assert row["net_imports_twh"] == pytest.approx(-2.4)
        assert row["consumption_twh"] == pytest.approx(53.0)
        assert row["scenario_name"] == "evflex"
        assert row["scenario_group"] == "pathfndr-sr5"
        assert row["year"] == 2050

    def test_gross_and_transit_columns_are_ignored(self):
        # Arrange: the gross DE column carries 60 TWh of decoy
        flows = flows_frame()

        # Act
        [row] = energy_imports(sources(flows_monthly=flows), RUN, make_settings())

        # Assert: the non-transit 1.2 TWh a month only
        assert row["imports_twh"] == pytest.approx(14.4)

    def test_disagreement_with_net_import_row_raises(self):
        # Arrange: the annual table says +1.0 while the flows net to -2.4.
        generation = annual_frame({"Imports (Net)": 1.0})

        # Act & Assert
        expected_message = "export_results: schema_a: non-transit imports minus exports (-2.4000 TWh) disagree with 'Imports (Net)' (1.0000 TWh); the transit split is not the symmetric one this file assumes."
        with pytest.raises(SourceTableError, match=re.escape(expected_message)):
            energy_imports(sources(generation_annual=generation), RUN, make_settings())

    def test_agreement_within_one_gwh_passes(self):
        # Arrange
        generation = annual_frame({"Imports (Net)": -2.4009})

        # Act & Assert: must not raise
        energy_imports(sources(generation_annual=generation), RUN, make_settings())

    def test_missing_non_transit_columns_raise(self):
        # Arrange: without the split, summing nothing would give zero imports;
        # the net row is set to zero so only the column check can raise.
        flows = flows_frame().drop(columns=[c for c in flows_frame().columns if "Non_Transit" in c])
        generation = annual_frame({"Imports (Net)": 0.0})

        # Act & Assert
        expected_message = "export_results: monthly flows in schema_a have no per-border non-transit columns; found ['Month', 'DE Imports', 'DE Exports', 'DE Imports_Transit']."
        with pytest.raises(SourceTableError, match=re.escape(expected_message)):
            energy_imports(sources(flows_monthly=flows, generation_annual=generation), RUN, make_settings())

    def test_null_non_transit_flow_raises(self):
        # Arrange: sum() would skip the NULL and understate imports
        flows = flows_frame()
        flows.loc[3, "FR Imports_Non_Transit"] = float("nan")

        # Act & Assert
        expected_message = "export_results: monthly flows in schema_a have NULL non-transit values."
        with pytest.raises(SourceTableError, match=re.escape(expected_message)):
            energy_imports(sources(flows_monthly=flows), RUN, make_settings())

    def test_incomplete_months_raise(self):
        # Act & Assert
        with pytest.raises(SourceTableError):
            energy_imports(sources(flows_monthly=flows_frame().iloc[:11]), RUN, make_settings())

    def test_missing_net_import_row_raises(self):
        # Act & Assert
        with pytest.raises(SourceTableError):
            energy_imports(sources(generation_annual=annual_frame({"Nuclear": 0.0})), RUN, make_settings())

    def test_null_demand_raises(self):
        # Act & Assert
        with pytest.raises(SourceTableError):
            energy_imports(sources(demand_annual=annual_frame({"idProfile": float("nan")})), RUN, make_settings())


class TestHydroVsPeak:
    def test_capacity_and_peak(self):
        # Act
        [row] = hydro_vs_peak(sources(), RUN, make_settings())

        # Assert
        assert row["capacity_gw"] == pytest.approx(15.0)  # dam + pump, not battery
        assert row["peak_demand_max_gw"] == pytest.approx(12.59)
        assert set(row) == {"scenario_group", "scenario_name", "scenario_variant", "year", "capacity_gw", "peak_demand_max_gw"}

    def test_missing_hydro_row_raises(self):
        # Act & Assert
        with pytest.raises(SourceTableError):
            hydro_vs_peak(sources(capacity=annual_frame({"Hydro Dam": 8.6})), RUN, make_settings())

    def test_wrong_year_column_raises(self):
        # Act & Assert
        with pytest.raises(SourceTableError):
            hydro_vs_peak(sources(capacity=annual_frame({"Hydro Dam": 8.6, "Pump": 6.4}, year=2040)), RUN, make_settings())

    def test_short_hourly_table_raises(self):
        # Act & Assert
        with pytest.raises(SourceTableError):
            hydro_vs_peak(sources(hourly_generation=hourly_frame().iloc[:8000]), RUN, make_settings())

    def test_missing_load_column_raises(self):
        # Act & Assert
        with pytest.raises(SourceTableError):
            hydro_vs_peak(sources(hourly_generation=hourly_frame().drop(columns=["Load (Total)"])), RUN, make_settings())


WINTER_HOURS = 24 * (31 + 28 + 31 + 31 + 30 + 31)  # Jan-Mar and Oct-Dec


class TestShiftedDemand:
    def test_seasons_and_year_per_source(self):
        # Act
        rows = shifted_demand(sources(), RUN, make_settings())

        # Assert: two sources times winter, summer and year; a flat 0.2 GWh/h
        # of EV shift is 1.752 TWh a year
        assert len(rows) == 2 * 3
        by_key = {(r["source"], r["season"]): r for r in rows}
        assert by_key[("ev", "year")]["shifted_energy_twh"] == pytest.approx(0.2 * HOURS_PER_YEAR / GWH_PER_TWH)
        assert by_key[("ev", "winter")]["shifted_energy_twh"] == pytest.approx(0.2 * WINTER_HOURS / GWH_PER_TWH)
        assert by_key[("hp", "summer")]["shifted_energy_twh"] == pytest.approx(0.4 * (HOURS_PER_YEAR - WINTER_HOURS) / GWH_PER_TWH)
        assert by_key[("ev", "year")]["frequency"] == "annual"
        assert by_key[("ev", "winter")]["frequency"] == "seasonal"

    def test_seasons_sum_to_the_year(self):
        # Arrange: a shift that is not flat, so the split matters.
        hourly = hourly_frame()
        hourly["HP Shift"] = [float(h % 7) for h in range(HOURS_PER_YEAR)]

        # Act
        rows = shifted_demand(sources(hourly_generation=hourly), RUN, make_settings())

        # Assert
        hp = {r["season"]: r["shifted_energy_twh"] for r in rows if r["source"] == "hp"}
        assert hp["winter"] + hp["summer"] == pytest.approx(hp["year"])
        assert hp["winter"] != pytest.approx(hp["summer"])

    def test_winter_is_october_to_march(self):
        # Arrange: a shift only in the first hour of April and of October.
        hourly = hourly_frame(ev_shift=0.0, hp_shift=0.0)
        first_of_april = 24 * (31 + 28 + 31)
        first_of_october = 24 * (31 + 28 + 31 + 30 + 31 + 30 + 31 + 31 + 30)
        hourly.loc[first_of_april, "HP Shift"] = 1.0
        hourly.loc[first_of_october, "HP Shift"] = 10.0

        # Act
        rows = shifted_demand(sources(hourly_generation=hourly), RUN, make_settings())

        # Assert
        hp = {r["season"]: r["shifted_energy_twh"] for r in rows if r["source"] == "hp"}
        assert hp["summer"] == pytest.approx(0.001)
        assert hp["winter"] == pytest.approx(0.010)

    def test_negative_shift_values_raise(self):
        # Arrange
        hourly = hourly_frame()
        hourly.loc[5, "EMob Shift"] = -0.1

        # Act & Assert
        with pytest.raises(SourceTableError):
            shifted_demand(sources(hourly_generation=hourly), RUN, make_settings())

    def test_unordered_hours_raise(self):
        # Arrange
        hourly = hourly_frame().iloc[::-1].reset_index(drop=True)

        # Act & Assert
        with pytest.raises(SourceTableError):
            shifted_demand(sources(hourly_generation=hourly), RUN, make_settings())

    def test_null_shift_raises(self):
        # Arrange
        hourly = hourly_frame()
        hourly.loc[5, "HP Shift"] = float("nan")

        # Act & Assert
        with pytest.raises(SourceTableError):
            shifted_demand(sources(hourly_generation=hourly), RUN, make_settings())


class TestSystemCost:
    def test_matches_the_submitted_total(self):
        # Act
        [row] = system_cost(sources(), RUN, make_settings())

        # Assert
        assert row["system_cost_bchf"] == pytest.approx(5.2)


class TestPathfinderGraphs:
    def test_unknown_graph_name_lists_the_alternatives(self):
        # Arrange
        settings = make_settings(graph_files=["statement2_energy_imports", "any_unknown_graph"])

        # Act & Assert
        expected_message = "export_results: unknown graph_files ['any_unknown_graph']; available: ['statement2_energy_imports', 'statement4_hydro_vs_peak', 'statement6_shifted_demand', 'statement6_system_cost']."
        with pytest.raises(ConfigurationError, match=re.escape(expected_message)):
            PathfinderGraphs(settings, [RUN], "")

    def test_graph_files_default_to_empty(self):
        # Act
        settings = make_settings()

        # Assert: the submission only
        assert settings.graph_files == []
