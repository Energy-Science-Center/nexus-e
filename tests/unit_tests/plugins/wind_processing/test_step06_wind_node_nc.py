import logging
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from src.plugins.wind_processing.nexus_input.step06_wind_node_nc import (
    NodeDictFromTurbinePlacement,
    build_node_dataset,
)

HOURS_PER_YEAR = 8760


def make_config() -> dict:
    """Return the settings the constructor reads."""
    return {
        "time": {"year": 2019},
        "processing": {
            "use_wind_atlas": False,
            "turbine_capacity_map": {"any_turbine": 2.0},
        },
        "paths": {"municipality_nc_base_dir": "any_folder"},
    }


@pytest.fixture
def processor() -> NodeDictFromTurbinePlacement:
    processor = NodeDictFromTurbinePlacement(config=make_config())
    processor.municipality_to_node = {"any_municipality": "any_node"}
    return processor


def make_turbine_profile(municipality: str, turbine_type: str) -> dict:
    return {
        "municipality": municipality,
        "turbine_type": turbine_type,
        "cf_value": 0.3,
        "matched_cf": 0.3,
        "matched_profile": np.full(HOURS_PER_YEAR, 0.3),
    }


class TestInit:

    def test_missing_setting_raises(self):
        # Arrange
        config = make_config()
        del config["processing"]["use_wind_atlas"]

        # Act & Assert
        with pytest.raises(KeyError):
            NodeDictFromTurbinePlacement(config=config)


class TestMatchTurbineProfilesUnmatchedReport:

    @staticmethod
    def match_turbines(
        processor: NodeDictFromTurbinePlacement,
        monkeypatch: pytest.MonkeyPatch,
        n_matched: int,
        n_unmatched: int,
    ) -> None:
        """Run the matching for n_matched placeable and n_unmatched turbines without municipality."""
        monkeypatch.setattr(
            NodeDictFromTurbinePlacement,
            "_find_closest_profile",
            staticmethod(lambda *args: (np.full(HOURS_PER_YEAR, 0.3), 0.3, "annual_opti", 0.0)),
        )
        processor.municipality_dicts = {"any_turbine": {}}
        processor.turbine_placements = pd.DataFrame({
            "municipality": ["any_municipality"] * n_matched + [None] * n_unmatched,
            "cf_2019": [0.3] * (n_matched + n_unmatched),
            "turbine_type": ["any_turbine"] * (n_matched + n_unmatched),
        })
        processor._match_turbine_profiles()

    def test_small_share_is_logged_as_info_with_percentage(
        self, processor: NodeDictFromTurbinePlacement, monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ):
        # Arrange
        caplog.set_level(logging.INFO)

        # Act
        self.match_turbines(processor, monkeypatch, n_matched=199, n_unmatched=1)

        # Assert
        records = [r for r in caplog.records if "Could not place" in r.getMessage()]
        assert len(records) == 1
        assert records[0].levelno == logging.INFO
        assert "1 of 200 turbines (0.50 %)" in records[0].getMessage()

    def test_large_share_is_logged_as_warning_with_reason_counts(
        self, processor: NodeDictFromTurbinePlacement, monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ):
        # Arrange
        caplog.set_level(logging.INFO)

        # Act
        self.match_turbines(processor, monkeypatch, n_matched=95, n_unmatched=5)

        # Assert
        records = [r for r in caplog.records if "Could not place" in r.getMessage()]
        assert len(records) == 1
        assert records[0].levelno == logging.WARNING
        assert "5 of 100 turbines (5.00 %)" in records[0].getMessage()
        assert "Missing municipality, CF value, or turbine_type: 5" in caplog.text


class TestAggregateToNodeLevel:

    def test_unknown_turbine_type_raises(self, processor: NodeDictFromTurbinePlacement):
        # Arrange
        turbine_profiles = [make_turbine_profile("any_municipality", "any_unknown_turbine")]

        # Act & Assert
        with pytest.raises(KeyError):
            processor._aggregate_to_node_level(turbine_profiles)

    def test_municipality_without_node_is_dropped_with_warning(
        self, processor: NodeDictFromTurbinePlacement, caplog
    ):
        # Arrange
        turbine_profiles = [
            make_turbine_profile("any_municipality", "any_turbine"),
            make_turbine_profile("any_unmapped_municipality", "any_turbine"),
        ]

        # Act
        with caplog.at_level(logging.WARNING):
            node_dict = processor._aggregate_to_node_level(turbine_profiles)

        # Assert
        total_turbines = sum(entry["N"] for entry in node_dict["any_node"].values())
        assert total_turbines == 1
        assert "any_unmapped_municipality" in caplog.text


    @pytest.mark.parametrize(("use_wind_atlas", "expected_cf_windtopo"), [(True, 0.3), (False, None)])
    def test_cf_windtopo_only_in_wind_atlas_mode(
        self, processor: NodeDictFromTurbinePlacement, use_wind_atlas: bool, expected_cf_windtopo
    ):
        # Arrange
        processor.use_wind_atlas = use_wind_atlas
        turbine_profiles = [make_turbine_profile("any_municipality", "any_turbine")]

        # Act
        node_dict = processor._aggregate_to_node_level(turbine_profiles)

        # Assert
        (bin_entry,) = node_dict["any_node"].values()
        assert bin_entry.get("cf_windtopo") == expected_cf_windtopo


class TestTrimProfileTo8760:

    @pytest.mark.parametrize("n_hours", [8760, 8784])
    def test_returns_8760_hours(self, n_hours: int):
        # Act
        trimmed = NodeDictFromTurbinePlacement._trim_profile_to_8760(np.zeros(n_hours))

        # Assert
        assert len(trimmed) == HOURS_PER_YEAR

    def test_other_length_raises(self):
        # Act & Assert
        with pytest.raises(ValueError):
            NodeDictFromTurbinePlacement._trim_profile_to_8760(np.zeros(8761))

    def test_leap_year_loses_29_february(self):
        # Arrange: hour index as value; 29 February is day 60, hours 1416 to 1439
        profile = np.arange(8784)

        # Act
        trimmed = NodeDictFromTurbinePlacement._trim_profile_to_8760(profile)

        # Assert
        assert trimmed[1415] == 1415
        assert trimmed[1416] == 1440
        assert not np.isin(np.arange(1416, 1440), trimmed).any()


class TestFindPlacementFiles:

    @pytest.mark.parametrize(
        ("selected_masks", "expected_names"),
        [
            ([], ["turbine_placement_mask_a_2019.geojson", "turbine_placement_mask_b_2019.geojson"]),
            (["mask_b"], ["turbine_placement_mask_b_2019.geojson"]),
        ],
    )
    def test_returns_files_of_the_placement_year_and_masks(
        self, tmp_path: Path, selected_masks: list[str], expected_names: list[str]
    ):
        # Arrange
        folder = tmp_path / "geojson"
        folder.mkdir()
        for name in ("mask_a_2019", "mask_b_2019", "mask_a_2018"):
            (folder / f"turbine_placement_{name}.geojson").touch()
        config = make_config()
        config["paths"]["folder_placement"] = str(folder)
        config["processing"].update({"placement_year": "2019", "selected_masks": selected_masks})
        processor = NodeDictFromTurbinePlacement(config=config)

        # Act
        files = processor._find_placement_files()

        # Assert
        assert sorted(f.name for f in files) == expected_names


class TestSaveNodeDictNetcdfCharacterization:
    """Pins the NetCDF that _save_node_dict_netcdf writes for a synthetic node dictionary."""

    @staticmethod
    def make_bin_entry(value: float, **extra: float) -> dict:
        return {
            "N": value, "P": 2 * value, "CF_mean": value / 10, "E_ann": 3 * value,
            "hourly_profile": np.full(HOURS_PER_YEAR, value / 10), **extra,
        }

    @pytest.fixture
    def written(self, processor: NodeDictFromTurbinePlacement, tmp_path: Path):
        """Return (processor, node dict, output path) for two nodes in a not yet existing folder."""
        processor.config["paths"]["node_nc_dir"] = str(tmp_path / "new_folder" / "nc")
        node_dict = {
            "node_b": {
                "cat2": self.make_bin_entry(4, cf_windtopo=0.25),
                "unknown_bin": self.make_bin_entry(9),
            },
            "node_a": {
                "cat5": self.make_bin_entry(1, cf_windtopo=0.1),
                "cat1": self.make_bin_entry(2),
            },
        }
        return processor, node_dict, tmp_path / "new_folder" / "nc" / "any_name.nc"

    def test_values_dims_and_nan_fill(self, written):
        # Arrange
        processor, node_dict, nc_path = written

        # Act
        processor._save_node_dict_netcdf(node_dict, "any_name.nc")

        # Assert: nodes sorted; CF bin order is cat5, cat4, cat3, cat2, cat1; unknown bin skipped.
        with xr.open_dataset(nc_path) as ds:
            assert list(ds["node"].values) == ["node_a", "node_b"]
            assert ds["N"].dims == ("node", "bin")
            assert ds["hourly_profile"].dims == ("node", "time", "bin")
            assert ds.sizes == {"node": 2, "bin": 5, "time": HOURS_PER_YEAR}
            np.testing.assert_array_equal(
                ds["N"].values,
                [[1, np.nan, np.nan, np.nan, 2], [np.nan, np.nan, np.nan, 4, np.nan]],
            )
            np.testing.assert_array_equal(ds["P"].values[1, 3], 8)
            np.testing.assert_array_equal(ds["E_ann"].values[0, 4], 6)
            assert ds["CF_mean"].values[0, 4] == pytest.approx(0.2)
            np.testing.assert_array_equal(
                ds["hourly_profile"].values[1, :, 3], np.full(HOURS_PER_YEAR, 0.4)
            )
            assert np.isnan(ds["hourly_profile"].values[1, :, 0]).all()
            np.testing.assert_array_equal(
                ds["cf_windtopo"].values,
                [[0.1, np.nan, np.nan, np.nan, np.nan], [np.nan, np.nan, np.nan, 0.25, np.nan]],
            )

    def test_cf_windtopo_only_when_present(self, written):
        # Arrange
        processor, node_dict, nc_path = written
        for metrics in node_dict.values():
            for entry in metrics.values():
                entry.pop("cf_windtopo", None)

        # Act
        processor._save_node_dict_netcdf(node_dict, "any_name.nc")

        # Assert
        with xr.open_dataset(nc_path) as ds:
            assert "cf_windtopo" not in ds.data_vars

    def test_attributes_units_and_compression(self, written):
        # Arrange
        processor, node_dict, nc_path = written

        # Act
        processor._save_node_dict_netcdf(node_dict, "any_name.nc")

        # Assert
        with xr.open_dataset(nc_path) as ds:
            assert ds.attrs["title"] == "Node-level wind energy data from turbine placement"
            assert ds.attrs["cf_bin_edges"] == str(processor.cf_bin_edges)
            assert ds.attrs["cf_bin_labels"] == str(processor.cf_bin_labels)
            assert "created" in ds.attrs
            assert {name: ds[name].attrs.get("units") for name in ds.variables} == {
                "N": "count", "P": "MW", "CF_mean": "dimensionless", "E_ann": "GWh",
                "hourly_profile": "dimensionless", "cf_windtopo": "dimensionless",
                "node": None, "bin": None, "time": None,
            }
            assert "units" not in ds["time"].encoding
            assert ds["hourly_profile"].attrs["long_name"] == "Hourly capacity factor profiles"
            for name in ds.data_vars:
                assert ds[name].encoding["zlib"] is True
                assert ds[name].encoding["complevel"] == 4
                assert ds[name].encoding["shuffle"] is True


class TestBuildNodeDataset:

    LABELS = ["low", "high"]
    N_HOURS = 4

    def make_entry(self, value: float, **extra: float) -> dict:
        return {
            "N": value, "P": 2 * value, "CF_mean": value / 10, "E_ann": 3 * value,
            "hourly_profile": np.full(self.N_HOURS, value / 10), **extra,
        }

    def build(self, node_dict: dict):
        return build_node_dataset(node_dict, [0.0, 0.5, 1.0], self.LABELS, self.N_HOURS)

    def test_nodes_are_sorted_and_missing_or_unknown_bins_are_nan(self):
        # Arrange
        node_dict = {
            "node_b": {"high": self.make_entry(4), "unknown": self.make_entry(9)},
            "node_a": {"low": self.make_entry(1)},
        }

        # Act
        ds = self.build(node_dict)

        # Assert
        assert list(ds["node"].values) == ["node_a", "node_b"]
        np.testing.assert_array_equal(ds["N"].values, [[1, np.nan], [np.nan, 4]])
        assert np.isnan(ds["hourly_profile"].values[0, :, 1]).all()
        np.testing.assert_array_equal(ds["hourly_profile"].values[1, :, 1], np.full(4, 0.4))

    def test_cf_windtopo_only_when_present_in_any_entry(self):
        # Arrange
        with_windtopo = {"node_a": {"low": self.make_entry(1, cf_windtopo=0.2)}}
        without_windtopo = {"node_a": {"low": self.make_entry(1)}}

        # Act
        ds_with = self.build(with_windtopo)
        ds_without = self.build(without_windtopo)

        # Assert
        np.testing.assert_array_equal(ds_with["cf_windtopo"].values, [[0.2, np.nan]])
        assert "cf_windtopo" not in ds_without.data_vars

    def test_attributes_describe_the_bins_without_creation_time(self):
        # Act
        ds = self.build({"node_a": {"low": self.make_entry(1)}})

        # Assert
        assert "turbine_mode" not in ds.attrs
        assert ds.attrs["cf_bin_edges"] == str([0.0, 0.5, 1.0])
        assert ds.attrs["cf_bin_labels"] == str(self.LABELS)
        assert "created" not in ds.attrs

    def test_same_input_gives_identical_datasets(self):
        # Arrange
        node_dict = {"node_a": {"low": self.make_entry(1)}}

        # Act & Assert
        xr.testing.assert_identical(self.build(node_dict), self.build(node_dict))
