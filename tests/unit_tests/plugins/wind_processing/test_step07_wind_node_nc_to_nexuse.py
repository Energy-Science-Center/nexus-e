from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from src.plugins.update_inv_costs.nexus_e_plugin import NexusePlugin as InvCostDataUpdater
from src.plugins.wind_processing.nexus_input import step07_wind_node_nc_to_nexuse
from src.plugins.wind_processing.common.wind_constants import HOURS_PER_YEAR
from src.plugins.wind_processing.nexus_input.step07_wind_node_nc_to_nexuse import (
    COST_DATA_DIR,
    _build_year_config_from_cost_data,
    _build_year_pairs,
    _calculate_annualized_costs,
    extract_template_values,
    generate_new_gens_rows,
    generate_new_profiles_from_nc,
)

class TestGenerateNewProfilesFromNc:

    def test_profile_name_has_no_turbine_suffix_and_type_is_combined_turbines(self):
        # Arrange
        ds = xr.Dataset(
            {
                "P": (("node", "bin"), np.array([[2.0, 3.0]])),
                "hourly_profile": (
                    ("node", "time", "bin"), np.full((1, HOURS_PER_YEAR, 2), 0.5)
                ),
            },
            coords={"node": ["any_node"], "bin": [0, 1], "time": np.arange(HOURS_PER_YEAR)},
        )

        # Act
        df_profiles, next_id = generate_new_profiles_from_nc(ds, starting_id=1, year=2050)

        # Assert
        assert list(df_profiles["Name"]) == [
            "CH_RES_Wind_Cd1_cat2_any_node", "CH_RES_Wind_Cd1_cat1_any_node"
        ]
        assert set(df_profiles["turbine_type"]) == {"combined_turbines"}
        assert next_id == 3


class TestMain:

    def test_failing_nc_file_stops_the_export(self, tmp_path: Path, monkeypatch):
        # Arrange: templates, cost data and the per-file export are replaced; the
        # export of the only NC file fails.
        template_file = tmp_path / "any_template"
        template_file.touch()
        config = {
            "node_nc": {"nc_folder": str(tmp_path)},
            "output": {"nexus_csv_dir": str(tmp_path / "out")},
            "costs": {
                "scenario": "any_scenario",
                "technology": "any_technology",
                "size": "",
            },
            "templates": {
                "template_file_node_codes": str(template_file),
                "template_file_gensTemplate": str(template_file),
            },
            "processing": {"log_level": "INFO"},
            "years": [2050],
            "end_years": {"2050": 2100},
        }
        monkeypatch.setattr(
            step07_wind_node_nc_to_nexuse, "_find_nc_files", lambda folder: [tmp_path / "any.nc"]
        )
        monkeypatch.setattr(pd, "read_excel", lambda *args, **kwargs: pd.DataFrame())
        monkeypatch.setattr(pd, "read_csv", lambda *args, **kwargs: pd.DataFrame())
        monkeypatch.setattr(step07_wind_node_nc_to_nexuse, "build_node_info_lookup", lambda df: {})
        monkeypatch.setattr(
            step07_wind_node_nc_to_nexuse, "_build_year_config_from_cost_data", lambda *a, **k: {}
        )
        monkeypatch.setattr(
            step07_wind_node_nc_to_nexuse,
            "extract_template_values",
            lambda *a, **k: ({}, []),
        )

        def fail_export(*args, **kwargs):
            raise RuntimeError("any export failure")

        monkeypatch.setattr(step07_wind_node_nc_to_nexuse, "_write_nexuse_csvs_for_nc", fail_export)

        # Act & Assert
        with pytest.raises(RuntimeError):
            step07_wind_node_nc_to_nexuse.main(config)


def make_investment_costs(unit: str) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "Technology": ["any_technology"],
            "Size": [""],
            "Year": [2050],
            "Unit": [unit],
            "Investment_cost": [1000.0],
        }
    )


class TestCalculateAnnualizedCosts:

    def test_technology_without_annualization_parameters_raises(self):
        # Arrange
        annualization = pd.DataFrame(
            {"Technology": ["any_other_technology"], "WACC": [0.05], "Lifetime": [30]}
        )

        # Act & Assert
        with pytest.raises(ValueError, match="any_technology"):
            _calculate_annualized_costs(
                make_investment_costs("EUR/kWe"), annualization, {("CHF", "EUR"): 1.1}
            )

    def test_chf_costs_without_conversion_rate_raise(self):
        # Arrange
        annualization = pd.DataFrame(
            {"Technology": ["any_technology"], "WACC": [0.05], "Lifetime": [30]}
        )

        # Act & Assert
        with pytest.raises(ValueError, match="CHF"):
            _calculate_annualized_costs(make_investment_costs("CHF/kWe"), annualization, {})

    def test_chf_costs_are_converted_to_eur(self):
        # Arrange
        annualization = pd.DataFrame(
            {"Technology": ["any_technology"], "WACC": [0.05], "Lifetime": [30]}
        )

        # Act
        costs = _calculate_annualized_costs(
            make_investment_costs("CHF/kWe"), annualization, {("CHF", "EUR"): 1.1}
        )

        # Assert
        assert costs["Investment_cost_EUR"].iloc[0] == pytest.approx(1100.0)


class TestBuildYearPairs:

    def test_pairs_each_start_year_with_its_end_year(self):
        # Act
        pairs = _build_year_pairs([2050, 2040], {"2040": 2090, "2050": 2100})

        # Assert
        assert pairs == [(2040, 2090), (2050, 2100)]

    def test_start_year_without_end_year_raises(self):
        # Act & Assert
        with pytest.raises(ValueError, match="2040"):
            _build_year_pairs([2040], {"2050": 2100})


class TestGenerateNewGensRows:

    def test_gen_numbers_continue_without_gap_across_start_years(self):
        # Arrange: two profiles at one node, exported for two start years in two batches,
        # the second batch starting from the number the first one returned.
        node_info = {
            column: "any_value"
            for column in ["AfemNodeNum", "NodeCode", "NodeName", "Canton", "CantonCode"]
        }
        profiles = pd.DataFrame(
            {
                "node": ["any_node", "any_node"],
                "Name": ["any_gen_a", "any_gen_b"],
                "P": [1.0, 2.0],
                "Profile Number": [1, 2],
            }
        )
        year_config = {
            year: {
                "Fixed O&M Costs (Euro/MW/yr)": 0.0,
                "Investment Cost (Euro/MWel/yr)": 0.0,
            }
            for year in (2040, 2050)
        }

        # Act
        gens_2040, last_gen_num = generate_new_gens_rows(
            profiles, {"any_node": node_info}, {}, 0, year_config, [(2040, 2090)]
        )
        gens_2050, _ = generate_new_gens_rows(
            profiles, {"any_node": node_info}, {}, last_gen_num, year_config, [(2050, 2100)]
        )

        # Assert
        assert list(gens_2040["GenNum"]) + list(gens_2050["GenNum"]) == [1, 2, 3, 4]


class TestExtractTemplateValues:

    def test_ic_lookup_is_left_out(self):
        # Arrange
        template = pd.DataFrame(
            {"UnitType": ["any_unit"], "IC lookup": ["any_lookup"], "SubType": ["any_type"]}
        )

        # Act
        template_values, cols_order = extract_template_values(template)

        # Assert
        assert cols_order == ["UnitType", "SubType", "turbine_type"]
        assert "IC lookup" not in template_values
