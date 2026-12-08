"""Unit tests for the export_results plugin (CROSS data model exporter).

Covered: the pure transformation layer (Nexus-e results tables in,
CrossVariable records out), the failure contract (every bad input raises,
messages name the alternatives), and the hygiene of the shipped cross_data/
files. Reading real result schemas needs a database and is left to
integration. Tests follow Arrange / Act / Assert.

The KNOWN_*_ROWS inventories were read from result schema
2026-03-11t10-18-29_run_nuclear_all_eu_evflex_100k_newpv_base on 2026-08-19.
"""

import re
from pathlib import Path

import pandas as pd
import pytest

from plugins.export_results.cross import (
    BOUNDS_COLUMNS,
    CONSUMPTION_DIMENSION,
    CROSS_SUBMISSION_COLUMNS,
    DIMENSION_COLUMNS,
    MAPPING_COLUMNS,
    NEGLIGIBLE_NET_TWH,
    STORAGE_MAPPING_COLUMNS,
    SUPPLY_DIMENSION,
    CrossVariable,
    TechnologyMapping,
    annual_records,
    check_no_duplicate_cells,
    cross_variable_name,
    load_cross_vocabulary,
    load_storage_mapping,
    load_storage_vocabulary,
    load_technology_mapping,
    load_value_bounds,
    merge_within_run,
    flow_records,
    monthly_technology_records,
    storage_volume_records,
    submission_table,
    system_cost_records,
)
from plugins.export_results import NexusePlugin
from plugins.export_results.exporter import (
    Config,
    ConfigurationError,
    FileFormat,
    Format,
    MappingError,
    ResultsExporter,
    Run,
    SourceTableError,
    SubmissionError,
    read_table,
    write_table,
)

CROSS_DATA = Path("src/plugins/export_results/cross_data")

RUN = Run("schema_a", "inputs_a", "scen-a", "reference", 2050)

VOCABULARY = {
    "nuclear": SUPPLY_DIMENSION,
    "wind_on": SUPPLY_DIMENSION,
    "wind_off": SUPPLY_DIMENSION,
    "geothermal_pp": SUPPLY_DIMENSION,
    "battery_out": SUPPLY_DIMENSION,
    "imports": SUPPLY_DIMENSION,
    "battery_in": CONSUMPTION_DIMENSION,
    "electrolysis": CONSUMPTION_DIMENSION,
    "elec_appliances": CONSUMPTION_DIMENSION,
    "exports": CONSUMPTION_DIMENSION,
}

MAPPING = TechnologyMapping(
    to_cross={
        "Nuclear": "nuclear",
        "Wind Onshore": "wind_on",
        "Wind Offshore": "wind_off",
        "Geothermal": "geothermal_pp",
        "Geothermal-Advanced": "geothermal_pp",
        "Battery": "battery_out",
        "Battery (Load)": "battery_in",
        "P2G2P (Load)": "electrolysis",
        "idProfile": "elec_appliances",
        "idProfile_eHydrogen": "electrolysis",
    },
    structural={"Load (Total)", "Imports", "Exports"},
    negligible_group={
        "DSM": "dsm",
        "DSM (Up)": "dsm",
        "HP Shift": "hp_shift",
        "HP Shift (Up)": "hp_shift",
    },
)


BOUNDS = {
    "total_system_costs": (0.0, 150.0),
    "electricity_supply": (0.0, 1000.0),
    "electricity_consumption": (0.0, 1000.0),
    "installed_capacity": (0.0, 100.0),
    "electricity_supply_monthly": (0.0, 1000.0),
    "electricity_consumption_monthly": (0.0, 1000.0),
}


def make_settings(**overrides) -> Config:
    parameters = {
        "scenario_group": "test_group",
        "results_folder": "unused",
        "runs": [
            {
                "schema": "schema_a",
                "input_database": "inputs_a",
                "scenario_name": "scen-a",
                "scenario_variant": "reference",
                "year": 2050,
            }
        ],
    }
    parameters.update(overrides)
    return Config(**parameters)


def records_for(
    frame: pd.DataFrame,
    unit: str = "TWh",
    divisor: float = 1.0,
    run: Run = RUN,
) -> list:
    return annual_records(
        frame, run, make_settings(), MAPPING, VOCABULARY, unit, divisor, "src"
    )


def generation_frame(rows: dict, year: int = 2050) -> pd.DataFrame:
    return pd.DataFrame({"Row": list(rows), str(year): list(rows.values())})


class TestCrossVariable:
    def test_negative_value_raises(self):
        # Arrange
        fields = ("g", "n", "v", "electricity_supply", "wind_on",
                  "CH", "TWh", "annual", "2050")

        # Act & Assert
        with pytest.raises(SubmissionError):
            CrossVariable(*fields, -1.0)

    def test_zero_value_is_allowed(self):
        # Arrange
        fields = ("g", "n", "v", "electricity_supply", "nuclear",
                  "CH", "TWh", "annual", "2050")

        # Act
        record = CrossVariable(*fields, 0.0)

        # Assert
        assert record.value == 0.0


class TestAnnualRecords:
    def test_supply_row_is_translated(self):
        # Arrange
        frame = generation_frame({"Nuclear": 37.5})

        # Act
        [record] = records_for(frame)

        # Assert
        assert record.use_technology_fuel == "nuclear"
        assert record.variable == "electricity_supply"
        assert record.timestamp == "2050"
        assert record.time_resolution == "annual"
        assert record.value == pytest.approx(37.5)
        assert record.scenario_group == "test_group"
        assert record.scenario_name == "scen-a"

    def test_zero_rows_are_kept(self):
        # Arrange: CROSS requires zero values to be written explicitly.
        frame = generation_frame({"Nuclear": 0.0})

        # Act
        [record] = records_for(frame)

        # Assert
        assert record.value == 0.0

    def test_consumption_side_is_derived_from_the_dimension(self):
        # Arrange
        frame = generation_frame({"Battery (Load)": -0.14})

        # Act
        [record] = records_for(frame)

        # Assert
        assert record.use_technology_fuel == "battery_in"
        assert record.variable == "electricity_consumption"
        assert record.value == pytest.approx(0.14)  # magnitude, not sign

    def test_many_to_one_mapping_sums(self):
        # Arrange
        frame = generation_frame({"Geothermal": 0.3, "Geothermal-Advanced": 0.2})

        # Act
        [record] = records_for(frame)

        # Assert
        assert record.use_technology_fuel == "geothermal_pp"
        assert record.value == pytest.approx(0.5)

    def test_demand_divisor_converts_mwh_to_twh(self):
        # Arrange
        frame = generation_frame({"idProfile": 48_171_241.8})

        # Act
        [record] = records_for(frame, divisor=1e6)

        # Assert
        assert record.use_technology_fuel == "elec_appliances"
        assert record.value == pytest.approx(48.1712418)

    def test_capacity_sheet_keeps_only_the_discharge_side_of_storage(self):
        # Arrange: Nexus-e's capacity table lists a storage unit twice,
        # "Battery" as the discharge rating and "Battery (Load)" as the
        # charging rating. CROSS's installed_capacity vocabulary has a
        # discharge identifier (battery_out) but no charging one, so the
        # charging row is dropped by design rather than mapped or raised.
        capacity_table = generation_frame({"Battery": 2.0, "Battery (Load)": 1.8})

        # Act
        records = records_for(capacity_table, unit="GW")

        # Assert
        assert [r.use_technology_fuel for r in records] == ["battery_out"]
        assert records[0].variable == "installed_capacity"
        assert records[0].value == pytest.approx(2.0)

    def test_capacity_exclusions_are_structural(self):
        # Arrange: a 5 GW shift capability is not installed generation
        # capacity; on the capacity sheet exclusions drop without any
        # negligibility check.
        capacity_table = generation_frame({"DSM": 5.0})

        # Act
        records = records_for(capacity_table, unit="GW")

        # Assert
        assert records == []

    def test_structural_exclusion_produces_no_record(self):
        # Arrange
        frame = generation_frame({"Load (Total)": -75.98})

        # Act
        records = records_for(frame)

        # Assert
        assert records == []

    def test_negligible_pair_nets_to_zero_silently(self):
        # Arrange
        frame = generation_frame({"DSM": -2.0, "DSM (Up)": 2.0})

        # Act
        records = records_for(frame)

        # Assert
        assert records == []


class TestAnnualFailuresAreLoud:
    def test_missing_technology_column_raises(self):
        # Arrange
        frame = pd.DataFrame({"Tech": ["Nuclear"], "2050": [1.0]})

        # Act & Assert
        with pytest.raises(SourceTableError):
            records_for(frame)

    def test_missing_year_column_names_the_alternatives(self):
        # Arrange: RUN reports year 2050, but this table's only year column
        # is 2040; the mismatch must raise, naming wanted and found year.
        table_labelled_2040 = generation_frame({"Nuclear": 1.0}, year=2040)

        # Act & Assert
        expected_message = "export_results: src in schema_a has no column '2050'; found ['Row', '2040']. The run's year must match the schema's own year label."
        with pytest.raises(SourceTableError, match=re.escape(expected_message)):
            records_for(table_labelled_2040)

    def test_unknown_technology_is_named(self):
        # Arrange
        frame = generation_frame({"any_unknown_technology": 1.0})

        # Act & Assert
        expected_message = "export_results: src in schema_a contains technologies missing from technology_mapping.csv: ['any_unknown_technology']. Map each one, or list it as an exclusion."
        with pytest.raises(MappingError, match=re.escape(expected_message)):
            records_for(frame)

    def test_null_value_raises(self):
        # Arrange
        frame = generation_frame({"Nuclear": float("nan")})

        # Act & Assert
        with pytest.raises(SourceTableError):
            records_for(frame)

    def test_negligible_group_with_real_energy_raises(self):
        """HP Shift and HP Shift (Up) are the two halves of heat-pump load
        shifting; they nearly cancel, the residual coming from the COP change
        between the hours load leaves and lands in. In these fixtures the pair
        is a signed-netting expected-negligible group: +0.21 TWh here exceeds
        the 1 GWh threshold, so the transform refuses, naming group and net."""
        # Arrange
        shift_pair = generation_frame({"HP Shift": -3.0, "HP Shift (Up)": 3.21})

        # Act & Assert
        expected_message = 'export_results: expected-negligible exclusions in src of schema_a carry real energy — hp_shift (HP Shift, HP Shift (Up)): net +0.2100 TWh. Threshold: 0.001 TWh. Map these technologies in technology_mapping.csv, or revisit the exclusion (cross_data/README.md explains the exclusion kinds).'
        with pytest.raises(MappingError, match=re.escape(expected_message)):
            records_for(shift_pair)

    def test_negligible_threshold_is_one_gwh(self):
        # Arrange: two DSM pairs whose net sits just below and just above
        # the threshold.
        below = generation_frame({"DSM": -1.0, "DSM (Up)": 1.0 + 0.9 * NEGLIGIBLE_NET_TWH})
        above = generation_frame({"DSM": -1.0, "DSM (Up)": 1.0 + 1.1 * NEGLIGIBLE_NET_TWH})

        # Act & Assert
        assert records_for(below) == []
        with pytest.raises(MappingError):
            records_for(above)

    def test_capacity_rejects_consumption_dimension(self):
        # Arrange

        # Act & Assert
        expected_message = 'export_results: installed_capacity accepts only dim_tech_generation identifiers, not dim_use_elec.'
        with pytest.raises(SubmissionError, match=re.escape(expected_message)):
            cross_variable_name(CONSUMPTION_DIMENSION, "GW")


def flows_frame() -> pd.DataFrame:
    quiet = [10.0] * 10  # months 3..12
    return pd.DataFrame(
        {
            "Month": list(range(1, 13)),
            "DE Imports_Non_Transit": [700.0, 1000.0, *quiet],
            "FR Imports_Non_Transit": [300.0, 500.0, *quiet],
            "DE Exports_Non_Transit": [-400.0, -100.0, *[-value for value in quiet]],
            "FR Exports_Non_Transit": [-100.0, -200.0, *[-value for value in quiet]],
            # Decoys the transform must ignore (non-transit only):
            "DE Imports": [99999.0] * 12,
            "DE Exports": [-99999.0] * 12,
            "Imports (Net)": [99999.0] * 12,
            "Transit_Flow": [99999.0] * 12,
            "DE Imports_Transit": [99999.0] * 12,
        }
    )


def technology_frame(columns: dict) -> pd.DataFrame:
    """Month-by-technology frame like national_generation_monthly_twh_c_ch."""
    frame = pd.DataFrame({"Month": list(range(1, 13))})
    for name, values in columns.items():
        frame[name] = values if isinstance(values, list) else [values] * 12
    return frame


class TestFlowRecords:
    def test_non_transit_border_columns_sum_per_month(self):
        # Arrange
        flows = flows_frame()

        # Act
        records = flow_records(flows, RUN, make_settings())

        # Assert
        by_key = {(r.use_technology_fuel, r.timestamp): r for r in records}
        imports_january = by_key[("imports", "01.2050")]
        assert imports_january.value == pytest.approx(1.0)  # (700+300) GWh
        assert imports_january.variable == "electricity_supply_monthly"
        assert imports_january.time_resolution == "monthly"
        assert imports_january.unit == "TWh"
        exports_february = by_key[("exports", "02.2050")]
        assert exports_february.value == pytest.approx(0.3)  # |-100-200| GWh
        assert exports_february.variable == "electricity_consumption_monthly"

    def test_annual_cell_is_the_sum_of_the_months(self):
        # Arrange: imports 1.0 + 1.5 + 10 x 0.02 TWh.
        flows = flows_frame()

        # Act
        records = flow_records(flows, RUN, make_settings())

        # Assert
        by_key = {(r.use_technology_fuel, r.timestamp): r for r in records}
        imports_annual = by_key[("imports", "2050")]
        assert imports_annual.value == pytest.approx(2.7)
        assert imports_annual.variable == "electricity_supply"
        assert imports_annual.time_resolution == "annual"
        assert by_key[("exports", "2050")].variable == "electricity_consumption"
        assert len(records) == 26  # 2 identifiers x (12 months + 1 year)

    def test_gross_and_derived_columns_are_ignored(self):
        # Arrange: the 99999 decoy columns (gross flows, net, transit) must
        # not leak into any total.
        flows = flows_frame()

        # Act
        records = flow_records(flows, RUN, make_settings())

        # Assert
        assert max(r.value for r in records) < 3.0

    def test_null_flow_raises(self):
        # Arrange
        flows = flows_frame()
        flows.loc[4, "FR Imports_Non_Transit"] = float("nan")

        # Act & Assert
        with pytest.raises(SourceTableError):
            flow_records(flows, RUN, make_settings())

    def test_missing_month_column_raises(self):
        # Arrange
        flows = pd.DataFrame({"DE Imports": [1.0]})

        # Act & Assert
        with pytest.raises(SourceTableError):
            flow_records(flows, RUN, make_settings())

    def test_incomplete_months_raise(self):
        # Arrange
        seven_months = flows_frame().iloc[:7]

        # Act & Assert
        with pytest.raises(SourceTableError):
            flow_records(seven_months, RUN, make_settings())

    def test_gross_only_table_raises(self):
        # Arrange: a flows table without the transit split cannot be used.
        flows = pd.DataFrame({
            "Month": list(range(1, 13)),
            "DE Imports": [1.0] * 12,
            "DE Exports": [-1.0] * 12,
        })

        # Act & Assert
        expected_message = "export_results: monthly flows in schema_a have no per-border 'Imports_Non_Transit' columns; found ['Month', 'DE Imports', 'DE Exports']."
        with pytest.raises(SourceTableError, match=re.escape(expected_message)):
            flow_records(flows, RUN, make_settings())


class TestMonthlyTechnologyRecords:
    def records(self, frame: pd.DataFrame, divisor: float = 1.0) -> list:
        return monthly_technology_records(
            frame, RUN, make_settings(), MAPPING, VOCABULARY, divisor, "src"
        )

    def test_supply_and_consumption_derive_and_convert(self):
        # Arrange: technology_frame repeats a scalar for all twelve months,
        # so every month must come out identical.
        frame = technology_frame({"Nuclear": 2.0, "Battery (Load)": -0.5})
        all_months_2050 = [f"{month:02d}.2050" for month in range(1, 13)]

        # Act
        records = self.records(frame)

        # Assert
        nuclear = [r for r in records if r.use_technology_fuel == "nuclear"]
        battery = [r for r in records if r.use_technology_fuel == "battery_in"]
        assert sorted(r.timestamp for r in nuclear) == all_months_2050
        assert {r.variable for r in nuclear} == {"electricity_supply_monthly"}
        assert {r.time_resolution for r in nuclear} == {"monthly"}
        assert all(r.value == pytest.approx(2.0) for r in nuclear)
        assert sorted(r.timestamp for r in battery) == all_months_2050
        assert {r.variable for r in battery} == {"electricity_consumption_monthly"}
        assert all(r.value == pytest.approx(0.5) for r in battery)  # magnitude
        assert len(records) == 24  # 2 identifiers x 12 months, zeros included

    def test_many_to_one_sums_per_month(self):
        # Arrange
        frame = technology_frame({"Geothermal": 0.3, "Geothermal-Advanced": 0.2})

        # Act
        records = self.records(frame)

        # Assert
        assert {r.use_technology_fuel for r in records} == {"geothermal_pp"}
        assert all(r.value == pytest.approx(0.5) for r in records)

    def test_demand_divisor_converts_mwh(self):
        # Arrange
        frame = technology_frame({"idProfile": 4_000_000.0})

        # Act
        records = self.records(frame, divisor=1e6)

        # Assert
        assert all(r.value == pytest.approx(4.0) for r in records)
        assert records[0].use_technology_fuel == "elec_appliances"

    def test_gross_flow_columns_drop_as_structural_exclusions(self):
        # Arrange: flow_records is the designated source of imports and
        # exports; the generation table's gross copies are mapped as
        # structural exclusions, so they drop like Load (Total).
        frame = technology_frame(
            {"Nuclear": 1.0, "Imports": 99999.0, "Exports": -99999.0}
        )

        # Act
        records = self.records(frame)

        # Assert
        assert {r.use_technology_fuel for r in records} == {"nuclear"}

    def test_exclusions_drop_without_monthly_netting(self):
        # Arrange: shift pairs net annually but not within months (measured:
        # EMob up to 54 GWh/month); the annual transform enforces the netting.
        frame = technology_frame({"DSM": 0.05, "DSM (Up)": 0.02})

        # Act
        records = self.records(frame)

        # Assert
        assert records == []

    def test_incomplete_months_raise(self):
        # Arrange
        eleven_months = technology_frame({"Nuclear": 1.0}).iloc[:11]

        # Act & Assert
        with pytest.raises(SourceTableError):
            self.records(eleven_months)

    def test_unknown_column_raises(self):
        # Arrange
        frame = technology_frame({"any_unknown_technology": 1.0})

        # Act & Assert
        expected_message = "export_results: src in schema_a contains technologies missing from technology_mapping.csv: ['any_unknown_technology']. Map each one, or list it as an exclusion."
        with pytest.raises(MappingError, match=re.escape(expected_message)):
            self.records(frame)

    def test_null_value_raises(self):
        # Arrange
        frame = technology_frame({"Nuclear": 1.0})
        frame.loc[3, "Nuclear"] = float("nan")

        # Act & Assert
        expected_message = "export_results: src in schema_a has NULL values in ['Nuclear']."
        with pytest.raises(SourceTableError, match=re.escape(expected_message)):
            self.records(frame)


def costs_frame(year: int = 2050) -> pd.DataFrame:
    return pd.DataFrame({
        "Row": [f"Investments {year}", f"Transmission {year}",
                "Variable Operation", "Fixed Operation", "Trading"],
        str(year): [657.8e6, 0.0, 164.6e6, 266.4e6, -69.2e6],
    })


class TestSystemCostRecords:
    def test_components_sum_to_bchf(self):
        # Arrange
        costs = costs_frame()

        # Act
        [record] = system_cost_records(costs, RUN, make_settings())

        # Assert
        assert record.variable == "total_system_costs"
        assert record.use_technology_fuel == ""  # dimension-less, as in the template
        assert record.unit == "BCHF"
        assert record.time_resolution == "annual"
        assert record.timestamp == "2050"
        assert record.value == pytest.approx(1.0196, abs=1e-4)

    def test_row_labels_follow_the_run_year(self):
        # Arrange
        run_2030 = Run("schema_b", "inputs_b", "scen-a", "reference", 2030)
        costs = costs_frame(2030)

        # Act
        [record] = system_cost_records(costs, run_2030, make_settings())

        # Assert
        assert record.timestamp == "2030"

    def test_unexpected_components_raise(self):
        # Arrange
        costs = costs_frame().replace("Trading", "Arbitrage")

        # Act & Assert
        with pytest.raises(SourceTableError):
            system_cost_records(costs, RUN, make_settings())

    def test_missing_year_column_raises(self):
        # Arrange
        costs_labelled_2040 = costs_frame(2040)

        # Act & Assert
        with pytest.raises(SourceTableError):
            system_cost_records(costs_labelled_2040, RUN, make_settings())

    def test_null_component_raises(self):
        # Arrange
        costs = costs_frame()
        costs.loc[0, "2050"] = float("nan")

        # Act & Assert
        with pytest.raises(SourceTableError):
            system_cost_records(costs, RUN, make_settings())


STORAGE_VOCABULARY = {"batteries", "phs", "electricity_other", "other"}


def storage_mapping_file(tmp_path: Path, rows: list[list[str]]) -> Path:
    """Write rows as a storage_mapping.csv with the production columns."""
    path = tmp_path / "storage_mapping.csv"
    pd.DataFrame(rows, columns=list(STORAGE_MAPPING_COLUMNS)).to_csv(path, index=False)
    return path


class TestStorageVolumeRecords:
    def test_mapped_rows_become_twh_records(self, tmp_path):
        # Arrange: 2.97 TWh of pumped hydro and 0.4 GWh of batteries, in MWh.
        mapping = load_storage_mapping(storage_mapping_file(tmp_path, [
            ["Pump-Open", "Pump", "phs", ""],
            ["Battery-TSO", "Battery", "batteries", ""],
            ["Dam", "Hydro Dam", "", "reservoir"],
        ]), STORAGE_VOCABULARY)
        volumes_mwh = {"Pump": 2_970_108.0, "Battery": 400.0, "Hydro Dam": 7_115_597.0}

        # Act
        records = storage_volume_records(volumes_mwh, RUN, make_settings(), mapping)

        # Assert
        by_identifier = {r.use_technology_fuel: r for r in records}
        assert set(by_identifier) == {"phs", "batteries"}
        assert by_identifier["phs"].value == pytest.approx(2.970108)
        assert by_identifier["batteries"].value == pytest.approx(0.0004)
        assert by_identifier["phs"].variable == "storage_installed_volume"
        assert by_identifier["phs"].unit == "TWh"
        assert by_identifier["phs"].timestamp == "2050"
        assert by_identifier["phs"].time_resolution == "annual"

    def test_rows_sharing_an_identifier_sum(self, tmp_path):
        # Arrange
        mapping = load_storage_mapping(storage_mapping_file(tmp_path, [
            ["Battery-TSO", "Battery", "batteries", ""],
            ["Battery-Home", "Home Battery", "batteries", ""],
        ]), STORAGE_VOCABULARY)
        volumes_mwh = {"Battery": 400.0, "Home Battery": 600.0}

        # Act
        [record] = storage_volume_records(volumes_mwh, RUN, make_settings(), mapping)

        # Assert
        assert record.value == pytest.approx(0.001)


class TestStorageLoaders:
    def test_unknown_storage_identifier_raises(self, tmp_path):
        # Arrange
        path = storage_mapping_file(tmp_path, [["Pump-Open", "Pump", "any_unknown_identifier", ""]])

        # Act & Assert
        with pytest.raises(MappingError):
            load_storage_mapping(path, STORAGE_VOCABULARY)

    def test_one_capacity_row_with_two_identifiers_raises(self, tmp_path):
        # Arrange: Pump-Open and Pump-Closed both land in the "Pump" row of
        # the capacity table, so the row cannot be split between identifiers.
        path = storage_mapping_file(tmp_path, [
            ["Pump-Open", "Pump", "phs", ""],
            ["Pump-Closed", "Pump", "electricity_other", ""],
        ])

        # Act & Assert
        expected_message = "export_results: storage_mapping.csv maps capacity row 'Pump' to both 'phs' and 'electricity_other'; every technology aggregated into one row must share the CROSS identifier, or all be excluded."
        with pytest.raises(MappingError, match=re.escape(expected_message)):
            load_storage_mapping(path, STORAGE_VOCABULARY)

    def test_mapped_and_excluded_in_one_capacity_row_raise(self, tmp_path):
        # Arrange
        path = storage_mapping_file(tmp_path, [
            ["Pump-Open", "Pump", "phs", ""],
            ["Pump-Closed", "Pump", "", "excluded"],
        ])

        # Act & Assert
        with pytest.raises(MappingError):
            load_storage_mapping(path, STORAGE_VOCABULARY)

    def test_duplicate_input_technology_raises(self, tmp_path):
        # Arrange
        path = storage_mapping_file(tmp_path, [
            ["Pump-Open", "Pump", "phs", ""],
            ["Pump-Open", "Pump", "phs", ""],
        ])

        # Act & Assert
        with pytest.raises(MappingError):
            load_storage_mapping(path, STORAGE_VOCABULARY)

    def test_blank_capacity_row_raises(self, tmp_path):
        # Arrange: a blank key must not become an empty-string row name
        path = storage_mapping_file(tmp_path, [
            ["Pump-Open", "Pump", "phs", ""],
            ["Battery-TSO", "", "batteries", ""],
        ])

        # Act & Assert
        expected_message = "export_results: storage_mapping.csv has rows without an input_technology or capacity_row: lines [3]."
        with pytest.raises(MappingError, match=re.escape(expected_message)):
            load_storage_mapping(path, STORAGE_VOCABULARY)

    def test_storage_mapping_with_wrong_columns_raises(self, tmp_path):
        # Arrange
        path = tmp_path / "storage_mapping.csv"
        pd.DataFrame([["Pump-Open", "phs"]], columns=["technology", "identifier"]).to_csv(path, index=False)

        # Act & Assert
        with pytest.raises(MappingError):
            load_storage_mapping(path, STORAGE_VOCABULARY)

    def test_missing_storage_dimension_file_raises(self, tmp_path):
        # Act & Assert: an empty folder has no vendored storage vocabulary
        with pytest.raises(MappingError):
            load_storage_vocabulary(tmp_path)

    def test_storage_dimension_with_wrong_columns_raises(self, tmp_path):
        # Arrange
        pd.DataFrame({"identifier": ["phs"]}).to_csv(tmp_path / "dim_tech_storage.csv", index=False)

        # Act & Assert
        with pytest.raises(MappingError):
            load_storage_vocabulary(tmp_path)


class TestMergeAndDuplicates:
    def test_two_sources_of_one_cell_merge_within_a_run(self):
        # Arrange: electrolysis arrives from two tables of the same run.
        records = records_for(
            generation_frame({"P2G2P (Load)": -0.5})
        ) + records_for(generation_frame({"idProfile_eHydrogen": 2.9}), divisor=1.0)

        # Act
        [merged] = merge_within_run(records)

        # Assert
        assert merged.use_technology_fuel == "electrolysis"
        assert merged.value == pytest.approx(3.4)

    def test_same_cell_from_two_runs_raises(self):
        # Arrange
        records = records_for(generation_frame({"Nuclear": 1.0}))

        # Act & Assert
        with pytest.raises(SubmissionError):
            check_no_duplicate_cells(records + records)

    def test_different_timestamps_are_not_duplicates(self):
        # Arrange
        run_2030 = Run("schema_b", "inputs_b", "scen-a", "reference", 2030)
        records = records_for(generation_frame({"Nuclear": 1.0})) + records_for(
            generation_frame({"Nuclear": 2.0}, year=2030), run=run_2030
        )

        # Act & Assert: must not raise
        check_no_duplicate_cells(records)


class TestSubmissionTable:
    def test_one_row_per_cell_in_contract_column_order(self):
        # Arrange
        run_2030 = Run("schema_b", "inputs_b", "scen-a", "reference", 2030)
        records = records_for(generation_frame({"Nuclear": 1.0})) + records_for(
            generation_frame({"Nuclear": 2.0}, year=2030), run=run_2030
        )

        # Act
        table = submission_table(records, BOUNDS)

        # Assert
        assert list(table.columns) == CROSS_SUBMISSION_COLUMNS
        assert list(table["timestamp"]) == ["2030", "2050"]
        assert list(table["value"]) == pytest.approx([2.0, 1.0])
        assert set(table["model"]) == {"nexuse"}

    def test_monthly_timestamps_sort_by_year_then_month(self):
        # Arrange: lexical sorting would put "01.2050" before "12.2030".
        run_2030 = Run("schema_b", "inputs_b", "scen-a", "reference", 2030)
        records = flow_records(flows_frame(), RUN, make_settings())
        records += flow_records(flows_frame(), run_2030, make_settings())
        expected = [f"{m:02d}.2030" for m in range(1, 13)]
        expected += [f"{m:02d}.2050" for m in range(1, 13)]

        # Act
        table = submission_table(records, BOUNDS)

        # Assert
        imports = table[(table["use_technology_fuel"] == "imports") & (table["time_resolution"] == "monthly")]
        assert list(imports["timestamp"]) == expected

    def test_annual_and_monthly_share_one_table(self):
        # Arrange
        records = records_for(generation_frame({"Nuclear": 1.0}))
        records += flow_records(flows_frame(), RUN, make_settings())

        # Act
        table = submission_table(records, BOUNDS)

        # Assert: nuclear, imports and exports annually; imports and
        # exports for each of 12 months
        assert table["time_resolution"].value_counts().to_dict() == {
            "monthly": 2 * 12,
            "annual": 3,
        }

    def test_incomplete_series_names_the_offender(self):
        # Arrange: scen-a covers only 2050 while scen-b covers only 2030.
        run_2030 = Run("schema_b", "inputs_b", "scen-b", "reference", 2030)
        records = records_for(generation_frame({"Nuclear": 1.0})) + records_for(
            generation_frame({"Nuclear": 2.0}, year=2030), run=run_2030
        )

        # Act & Assert
        expected_message = 'export_results: 2 annual series are incomplete — every scenario must cover every reported timestamp, or CROSS rejects the gap on upload. First offenders: ["scen-a/nuclear missing [\'2030\']", "scen-b/nuclear missing [\'2050\']"].'
        with pytest.raises(SubmissionError, match=re.escape(expected_message)):
            submission_table(records, BOUNDS)

    def test_coverage_is_checked_per_time_resolution(self):
        # Arrange: the annual series cover 2050 only and the monthly series
        # cover 2050's months only; neither must be measured against the
        # other's timestamps.
        records = records_for(generation_frame({"Nuclear": 1.0}))
        records += flow_records(flows_frame(), RUN, make_settings())

        # Act & Assert: must not raise
        submission_table(records, BOUNDS)

    def test_capacity_above_100_gw_raises(self):
        # Arrange
        records = records_for(generation_frame({"Battery": 150.0}), unit="GW")

        # Act & Assert
        expected_message = "export_results: installed_capacity has values outside the published CROSS bounds [0.0, 100.0] (largest seen: 150.0). Check the source table's units."
        with pytest.raises(SubmissionError, match=re.escape(expected_message)):
            submission_table(records, BOUNDS)

    def test_variable_without_bounds_raises(self):
        # Arrange: bounds that omit the variable the records carry
        records = records_for(generation_frame({"Nuclear": 1.0}))
        bounds = {name: limits for name, limits in BOUNDS.items()
                  if name != "electricity_supply"}

        # Act & Assert
        expected_message = "export_results: electricity_supply has no bounds in value_bounds.csv; add its minimum and maximum from the CROSS result contract."
        with pytest.raises(SubmissionError, match=re.escape(expected_message)):
            submission_table(records, bounds)

    def test_no_records_raises(self):
        # Act & Assert
        with pytest.raises(SubmissionError):
            submission_table([], BOUNDS)


class TestWriteTable:
    def table(self) -> pd.DataFrame:
        records = flow_records(flows_frame(), RUN, make_settings())
        return submission_table(records, BOUNDS)

    def test_each_format_lands_in_its_own_subfolder(self, tmp_path):
        # Arrange
        table = self.table()

        # Act
        written = write_table(
            table, tmp_path, "cross_x", [FileFormat.CSV, FileFormat.PARQUET]
        )

        # Assert
        assert written == [
            tmp_path / "csv" / "cross_x.csv",
            tmp_path / "parquet" / "cross_x.parquet",
        ]
        assert all(path.is_file() for path in written)

    def test_csv_keeps_the_leading_zero_of_months(self, tmp_path):
        # Arrange: "01.2050" is CROSS's monthly timestamp; a numeric
        # round trip would turn it into 1.205.
        table = self.table()

        # Act
        [path] = write_table(table, tmp_path, "cross_x", [FileFormat.CSV])
        read_back = pd.read_csv(path, dtype=str)

        # Assert
        assert list(read_back.columns) == CROSS_SUBMISSION_COLUMNS
        monthly = read_back[read_back["time_resolution"] == "monthly"]
        assert monthly["timestamp"].iloc[0] == "01.2050"
        assert len(read_back) == len(table)

    def test_parquet_round_trips_the_table(self, tmp_path):
        # Arrange
        table = self.table()

        # Act
        [path] = write_table(table, tmp_path, "cross_x", [FileFormat.PARQUET])
        read_back = pd.read_parquet(path)

        # Assert
        pd.testing.assert_frame_equal(read_back, table)

    def test_only_the_requested_format_is_written(self, tmp_path):
        # Arrange
        table = self.table()

        # Act
        write_table(table, tmp_path, "cross_x", [FileFormat.PARQUET])

        # Assert
        assert not (tmp_path / "csv").exists()


class TestLoaders:
    @staticmethod
    def dimension_table(identifiers: list) -> pd.DataFrame:
        """A dimension file's frame with the production columns, one row per id."""
        rows = [(identifier, 0, "", "x") for identifier in identifiers]
        return pd.DataFrame(rows, columns=list(DIMENSION_COLUMNS))

    def write_dimensions(self, folder: Path) -> None:
        self.dimension_table(["nuclear", "other"]).to_csv(
            folder / f"{SUPPLY_DIMENSION}.csv", index=False
        )
        self.dimension_table(["exports", "other"]).to_csv(
            folder / f"{CONSUMPTION_DIMENSION}.csv", index=False
        )

    def mapping_file(self, tmp_path, rows: list) -> Path:
        frame = pd.DataFrame(rows, columns=list(MAPPING_COLUMNS))
        path = tmp_path / "technology_mapping.csv"
        frame.to_csv(path, index=False)
        return path

    def test_missing_dimension_file_raises(self, tmp_path):
        # Act & Assert: an empty folder has no vendored vocabulary
        with pytest.raises(MappingError):
            load_cross_vocabulary(tmp_path)

    def test_mapping_to_a_flow_identifier_raises(self, tmp_path):
        # Arrange: exports are written by flow_records from the flows table
        self.write_dimensions(tmp_path)
        vocabulary, ambiguous = load_cross_vocabulary(tmp_path)
        path = self.mapping_file(tmp_path, [["Exports", "exports", "", "", ""]])

        # Act & Assert
        expected_message = "export_results: technology_mapping.csv maps 'Exports' to 'exports', which flow_records writes from the monthly flows table; mark 'Exports' structural so each cell has one source."
        with pytest.raises(MappingError, match=re.escape(expected_message)):
            load_technology_mapping(path, vocabulary, ambiguous)

    def test_shared_identifier_is_flagged_ambiguous(self, tmp_path):
        # Arrange
        self.write_dimensions(tmp_path)

        # Act
        _, ambiguous = load_cross_vocabulary(tmp_path)

        # Assert
        assert ambiguous == {"other"}

    def test_unknown_target_raises(self, tmp_path):
        # Arrange
        self.write_dimensions(tmp_path)
        vocabulary, ambiguous = load_cross_vocabulary(tmp_path)
        path = self.mapping_file(tmp_path, [["Nuclear", "nuclear_pp", "", "", ""]])

        # Act & Assert
        with pytest.raises(MappingError):
            load_technology_mapping(path, vocabulary, ambiguous)

    def test_ambiguous_target_raises(self, tmp_path):
        # Arrange
        self.write_dimensions(tmp_path)
        vocabulary, ambiguous = load_cross_vocabulary(tmp_path)
        path = self.mapping_file(tmp_path, [["Something", "other", "", "", ""]])

        # Act & Assert
        with pytest.raises(MappingError):
            load_technology_mapping(path, vocabulary, ambiguous)

    def test_identifier_and_kind_together_raise(self, tmp_path):
        # Arrange
        self.write_dimensions(tmp_path)
        vocabulary, ambiguous = load_cross_vocabulary(tmp_path)
        path = self.mapping_file(tmp_path, [["Nuclear", "nuclear", "structural", "", ""]])

        # Act & Assert
        with pytest.raises(MappingError):
            load_technology_mapping(path, vocabulary, ambiguous)

    def test_unknown_kind_raises(self, tmp_path):
        # Arrange
        self.write_dimensions(tmp_path)
        vocabulary, ambiguous = load_cross_vocabulary(tmp_path)
        path = self.mapping_file(tmp_path, [["DSM", "", "negligible", "", ""]])

        # Act & Assert
        with pytest.raises(MappingError):
            load_technology_mapping(path, vocabulary, ambiguous)

    def test_dimension_file_with_wrong_columns_raises(self, tmp_path):
        # Arrange: a vendored dimension file whose header is not the one we keep
        wrong = pd.DataFrame({"identifier": ["nuclear"]})
        wrong.to_csv(tmp_path / f"{SUPPLY_DIMENSION}.csv", index=False)
        wrong.to_csv(tmp_path / f"{CONSUMPTION_DIMENSION}.csv", index=False)

        # Act & Assert
        with pytest.raises(MappingError):
            load_cross_vocabulary(tmp_path)

    def test_mapping_file_with_wrong_columns_raises(self, tmp_path):
        # Arrange
        self.write_dimensions(tmp_path)
        vocabulary, ambiguous = load_cross_vocabulary(tmp_path)
        path = tmp_path / "technology_mapping.csv"
        pd.DataFrame({"technology": ["Nuclear"]}).to_csv(path, index=False)

        # Act & Assert
        with pytest.raises(MappingError):
            load_technology_mapping(path, vocabulary, ambiguous)

    def test_missing_bounds_file_raises(self, tmp_path):
        # Act & Assert: an empty folder has no bounds file
        with pytest.raises(MappingError):
            load_value_bounds(tmp_path)

    def test_inverted_bounds_raise(self, tmp_path):
        # Arrange
        rows = [",".join(BOUNDS_COLUMNS), "electricity_supply,5,1", ""]
        (tmp_path / "value_bounds.csv").write_text(chr(10).join(rows))

        # Act & Assert
        with pytest.raises(MappingError):
            load_value_bounds(tmp_path)

    def test_negligible_group_defaults_to_the_name(self, tmp_path):
        # Arrange
        self.write_dimensions(tmp_path)
        vocabulary, ambiguous = load_cross_vocabulary(tmp_path)
        path = self.mapping_file(tmp_path, [["Load Shed", "", "expected_negligible", "", ""]])

        # Act
        mapping = load_technology_mapping(path, vocabulary, ambiguous)

        # Assert
        assert mapping.negligible_group == {"Load Shed": "Load Shed"}


class TestPluginConfig:
    def valid_config(self, **overrides) -> dict:
        parameters = {
            "scenario_group": "g",
            "results_folder": "Results/x",
            "runs": [
                {"schema": "s", "input_database": "i", "scenario_name": "n", "scenario_variant": "v", "year": 2050}
            ],
        }
        parameters.update(overrides)
        return parameters

    def test_valid_config_constructs_without_connecting(self):
        # Arrange
        config = self.valid_config()

        # Act
        plugin = NexusePlugin(parameters=config)

        # Assert
        assert plugin.runs[0].year == 2050

    def test_missing_scenario_group_raises(self):
        # Arrange
        config = self.valid_config(scenario_group="")

        # Act & Assert
        with pytest.raises(ConfigurationError):
            NexusePlugin(parameters=config)

    def test_missing_results_folder_raises(self):
        # Arrange
        config = self.valid_config(results_folder="")

        # Act & Assert
        with pytest.raises(ConfigurationError):
            NexusePlugin(parameters=config)

    def test_missing_runs_raise(self):
        # Arrange
        config = self.valid_config(runs=[])

        # Act & Assert
        with pytest.raises(ConfigurationError):
            NexusePlugin(parameters=config)

    def test_misspelled_run_key_lists_the_expected_keys(self):
        # Arrange
        runs = [{"schema": "s", "input_database": "i", "scenario": "typo", "scenario_variant": "v", "year": 2050}]
        config = self.valid_config(runs=runs)

        # Act & Assert
        expected_message = 'export_results: each [[modules.parameters.runs]] entry needs exactly the keys schema, input_database, scenario_name, scenario_variant and year. Original error: '
        with pytest.raises(ConfigurationError, match=re.escape(expected_message) + ".*"):
            NexusePlugin(parameters=config)

    def test_year_arrives_as_string_from_toml(self):
        # Arrange
        runs = [{"schema": "s", "input_database": "i", "scenario_name": "n", "scenario_variant": "v", "year": "2050"}]
        config = self.valid_config(runs=runs)

        # Act
        plugin = NexusePlugin(parameters=config)

        # Assert
        assert plugin.runs[0].year == 2050

    def test_export_format_string_is_coerced(self):
        # Arrange
        config = self.valid_config(export_format="cross")

        # Act
        plugin = NexusePlugin(parameters=config)

        # Assert
        assert plugin.settings.export_format is Format.CROSS

    def test_invalid_discount_percent_raises(self):
        # Arrange
        config = self.valid_config(system_costs_discount_percent=4)

        # Act & Assert
        with pytest.raises(ConfigurationError):
            NexusePlugin(parameters=config)

    def test_discount_percent_arrives_as_string_from_toml(self):
        # Arrange
        config = self.valid_config(system_costs_discount_percent="7")

        # Act
        plugin = NexusePlugin(parameters=config)

        # Assert
        assert plugin.settings.system_costs_discount_percent == 7

    def test_unknown_export_format_raises(self):
        # Arrange
        config = self.valid_config(export_format="parquet")

        # Act & Assert
        with pytest.raises(ConfigurationError):
            NexusePlugin(parameters=config)

    def test_file_format_strings_are_coerced(self):
        # Arrange
        config = self.valid_config(file_formats=["parquet"])

        # Act
        plugin = NexusePlugin(parameters=config)

        # Assert
        assert plugin.settings.file_formats == [FileFormat.PARQUET]

    def test_file_formats_default_to_csv_and_parquet(self):
        # Arrange
        config = self.valid_config()

        # Act
        plugin = NexusePlugin(parameters=config)

        # Assert
        assert plugin.settings.file_formats == [FileFormat.CSV, FileFormat.PARQUET]

    def test_unknown_file_format_names_the_alternatives(self):
        # Arrange
        config = self.valid_config(file_formats=["csv", "any_unknown_format"])

        # Act & Assert
        expected_message = "export_results: file_formats must be a list drawn from ['csv', 'parquet']; got ['csv', 'any_unknown_format']."
        with pytest.raises(ConfigurationError, match=re.escape(expected_message)):
            NexusePlugin(parameters=config)

    def test_empty_file_formats_raise(self):
        # Arrange
        config = self.valid_config(file_formats=[])

        # Act & Assert
        with pytest.raises(ConfigurationError):
            NexusePlugin(parameters=config)

    def test_get_default_config_exposes_the_parameters(self):
        # Arrange
        plugin = NexusePlugin(parameters=self.valid_config())

        # Act
        defaults = plugin.get_default_parameters()

        # Assert
        assert {"export_format", "scenario_group", "country", "output_name", "file_formats", "runs"} <= set(defaults)


class TestReadTable:
    """The one seam the pure tests cannot cover: statement execution through a
    SQLAlchemy connection. SQLAlchemy 2.x rejects plain strings, so this
    guards the text() wrapping with an in-memory sqlite engine."""

    def test_reads_through_a_sqlalchemy_connection(self):
        # Arrange
        from sqlalchemy import create_engine
        engine = create_engine("sqlite://")
        pd.DataFrame({"Row": ["Nuclear"], "2050": [1.0]}).to_sql(
            "a_table", engine, index=False
        )

        # Act
        with engine.connect() as connection:
            frame = read_table(connection, "a_table", RUN)

        # Assert
        assert list(frame["Row"]) == ["Nuclear"]

    def test_missing_table_names_schema_and_table(self):
        # Arrange
        from sqlalchemy import create_engine
        engine = create_engine("sqlite://")

        # Act & Assert
        with engine.connect() as connection:
            expected_message = 'export_results: cannot read missing from schema_a — check the schema exists on the output server and was postprocessed. Original error: '
            with pytest.raises(SourceTableError, match=re.escape(expected_message) + ".*"):
                read_table(connection, "missing", RUN)


class TestResultsExporterSeam:
    def test_a_format_must_implement_export_all_variables(self):
        # Arrange: without @abstractmethod an incomplete format would no-op
        # silently.
        class IncompleteFormat(ResultsExporter):
            pass

        # Act & Assert
        with pytest.raises(TypeError, match="export_all_variables"):
            IncompleteFormat()


# Row inventories, duplicated from the results tables by design (see module
# docstring). Generation holds everything in capacity plus the flow aggregates.
KNOWN_CAPACITY_ROWS = [
    "Battery", "Battery (Load)", "Biogas", "Biomass", "CAES", "CAES (Load)",
    "CSP", "Coal", "DAC (Load)", "DSM", "DSM (Up)", "EMob Shift",
    "EMob Shift (Up)", "Gas CC", "Gas CC-CCS", "Gas CC-Syn", "Gas Other",
    "Geothermal", "Geothermal-Advanced", "HP Shift", "HP Shift (Up)",
    "Hydro Dam", "Hydro RoR", "LAES", "LAES (Load)", "Lignite", "Load Shed",
    "Load Shed Ind", "Marine", "Methanation (Load)", "Nuclear", "Oil",
    "Other NonRES", "Other RES", "P2G2P", "P2G2P (Load)", "PV Agri",
    "PV Alpine", "PV Facade", "PV Highway", "PV OpenField", "PV Roof", "Pump",
    "Pump (Load)", "Waste", "Wind Offshore", "Wind Onshore",
]
KNOWN_GENERATION_ROWS = KNOWN_CAPACITY_ROWS + [
    "Exports", "Imports", "Imports (Net)", "Load (Net)", "Load (Total)",
]
KNOWN_DEMAND_ROWS = [
    "idProfile", "idProfile_eMobility", "idProfile_eHeatPump", "idProfile_eHydrogen",
]


class TestShippedDataHygiene:
    """Properties every version of the shipped cross_data/ files must keep.
    Paths are repo-relative: pyproject's [tool.pytest.ini_options] sets
    pythonpath and testpaths from the repository root, so pytest runs from
    there, as the other test files assume too."""

    def test_readme_version_matches_version_file(self):
        # Arrange
        version = (CROSS_DATA / "VERSION").read_text().strip()

        # Act
        readme = (CROSS_DATA / "README.md").read_text(encoding="utf-8")

        # Assert
        assert re.search(rf"`{re.escape(version)}`", readme), (
            "README.md must record the bundle version shipped in VERSION"
        )

    def test_shipped_mapping_partitions_the_known_rows(self):
        # Arrange: every technology the results tables contain (module docstring)
        known_rows = set(KNOWN_GENERATION_ROWS) | set(KNOWN_DEMAND_ROWS)

        # Act
        vocabulary, ambiguous = load_cross_vocabulary(CROSS_DATA)
        mapping = load_technology_mapping(
            CROSS_DATA / "technology_mapping.csv", vocabulary, ambiguous
        )

        # Assert: each known row is mapped or excluded, never both, and the
        # mapping carries no row the tables do not have
        mapped = set(mapping.to_cross)
        excluded = mapping.structural | set(mapping.negligible_group)
        assert mapped | excluded == known_rows
        assert mapped & excluded == set()

    def test_submission_columns_follow_the_vendored_contract(self):
        # Arrange: the tableschema fields of submission_contract.yaml are the
        # `- name:` lines before the `extraction:` section.
        contract = (CROSS_DATA / "submission_contract.yaml").read_text(encoding="utf-8")
        tableschema = contract.split("\nextraction:")[0]

        # Act
        contract_columns = re.findall(r"^\s+- name: (\w+)$", tableschema, re.MULTILINE)

        # Assert
        assert contract_columns == CROSS_SUBMISSION_COLUMNS
