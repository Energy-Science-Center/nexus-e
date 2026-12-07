from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from src.plugins.wind_processing.tools import step08_wind_node_nc_summary
from src.plugins.wind_processing.common.wind_constants import (
    CF_BIN_DISPLAY_LABELS,
    HOURS_PER_YEAR,
)
from src.plugins.wind_processing.tools.step08_wind_node_nc_summary import (
    get_node_nc_summary_rows,
    parse_node_nc_stem,
    write_node_nc_summary,
)


def make_node_dataset() -> xr.Dataset:
    """Two nodes; bin 0 has capacity at node a only, bin 1 at both nodes, bins 2-4 are empty."""
    n_bins = len(CF_BIN_DISPLAY_LABELS)
    capacity = np.full((2, n_bins), np.nan)
    capacity[:, 0] = [1000.0, np.nan]
    capacity[:, 1] = [1000.0, 3000.0]
    cf_mean = np.full((2, n_bins), np.nan)
    cf_mean[:, 0] = [0.5, np.nan]
    cf_mean[:, 1] = [0.2, 0.4]
    profiles = np.full((2, HOURS_PER_YEAR, n_bins), np.nan)
    profiles[0, :, 0] = 0.5
    profiles[:, :, 1] = 0.2
    return xr.Dataset(
        {
            "N": (["node", "bin"], capacity / 1000),
            "P": (["node", "bin"], capacity),
            "CF_mean": (["node", "bin"], cf_mean),
            "E_ann": (["node", "bin"], capacity * 2),
            "hourly_profile": (["node", "time", "bin"], profiles),
        },
        coords={"node": ["a", "b"], "bin": np.arange(n_bins), "time": np.arange(HOURS_PER_YEAR)},
    )


class TestGetNodeNcSummaryRows:

    def test_sums_nodes_and_weights_cf_by_capacity(self):
        # Act
        rows = get_node_nc_summary_rows(make_node_dataset())

        # Assert
        assert [row["cf_range"] for row in rows] == list(CF_BIN_DISPLAY_LABELS)
        assert rows[0]["P_MW"] == 1000.0
        assert rows[1]["N"] == 4.0
        assert rows[1]["E_ann_TWh"] == 8.0
        assert rows[1]["CF_mean"] == pytest.approx((0.2 * 1000 + 0.4 * 3000) / 4000)

    def test_bin_without_capacity_has_no_cf_mean(self):
        # Act
        rows = get_node_nc_summary_rows(make_node_dataset())

        # Assert
        assert np.isnan(rows[2]["CF_mean"])
        assert rows[2]["P_MW"] == 0.0


class TestParseNodeNcStem:

    @pytest.mark.parametrize(
        ("stem", "expected"),
        [("any_mask_2018", ("any_mask", 2018)), ("any_mask", ("any_mask", None))],
    )
    def test_splits_the_trailing_year(self, stem: str, expected: tuple):
        # Act & Assert
        assert parse_node_nc_stem(stem) == expected


class TestWriteNodeNcSummary:

    def test_one_block_per_file_with_the_bins_and_a_total(self, tmp_path: Path):
        # Arrange
        nc_dir = tmp_path / "nc"
        nc_dir.mkdir()
        make_node_dataset().to_netcdf(nc_dir / "node_nc_any_mask_2019.nc")
        make_node_dataset().to_netcdf(nc_dir / "node_nc_other_mask_2018.nc")

        # Act
        summary_path = write_node_nc_summary(str(nc_dir), str(tmp_path / "summary"))

        # Assert
        summary = pd.read_excel(summary_path, sheet_name="summary")
        block = summary[summary["dataset"] == "any_mask_2019"]
        assert set(summary["dataset"]) == {"any_mask_2019", "other_mask_2018"}
        assert list(block["cf_range"]) == [*CF_BIN_DISPLAY_LABELS, "total"]
        assert set(block["mask"]) == {"any_mask"}
        assert set(block["year"]) == {2019}

    def test_total_sums_capacity_and_energy_and_weights_the_cf(self, tmp_path: Path):
        # Arrange
        make_node_dataset().to_netcdf(tmp_path / "node_nc_any_mask_2019.nc")

        # Act
        summary_path = write_node_nc_summary(str(tmp_path), str(tmp_path / "summary"))

        # Assert: bin 0 has 1000 MW at CF 0.5, bin 1 has 4000 MW at CF 0.35, E_ann is 2 per MW
        summary = pd.read_excel(summary_path, sheet_name="summary")
        total = summary[summary["cf_range"] == "total"].iloc[0]
        assert total["P_MW"] == 5000.0
        assert total["N"] == 5.0
        assert total["E_ann_TWh"] == 10.0
        assert total["CF_mean"] == pytest.approx((0.5 * 1000 + 0.35 * 4000) / 5000)

    def test_folder_without_node_netcdf_raises(self, tmp_path: Path):
        # Act & Assert
        with pytest.raises(FileNotFoundError):
            write_node_nc_summary(str(tmp_path), str(tmp_path / "summary"))


class TestMain:

    def test_folders_of_the_config_are_passed_on(self, tmp_path: Path, monkeypatch):
        # Arrange
        config = {
            "paths": {"nc_dir": "any_nc", "output_dir": "any_out"},
            "processing": {"log_level": "INFO"},
        }
        calls: list = []
        monkeypatch.setattr(
            step08_wind_node_nc_summary, "write_node_nc_summary", lambda *paths: calls.append(paths)
        )

        # Act
        step08_wind_node_nc_summary.main(config)

        # Assert
        assert calls == [("any_nc", "any_out")]
