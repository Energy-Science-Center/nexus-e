from pathlib import Path

import matplotlib
import pandas as pd
import pytest

from src.plugins.wind_processing.common.wind_constants import CF_BIN_DISPLAY_LABELS
from src.plugins.wind_processing.tools import step09_wind_node_nc_plots
from src.plugins.wind_processing.tools.step09_wind_node_nc_plots import find_latest_summary

matplotlib.use("Agg")


def write_summary(path: Path) -> Path:
    """Write a summary Excel with one dataset: the five CF ranges and the total row."""
    rows = [
        {"dataset": "any_mask_2019", "mask": "any_mask", "year": 2019, "cf_range": label,
         "N": 1, "P_MW": 1000.0, "E_ann_TWh": 2.0, "CF_mean": 0.2}
        for label in (*CF_BIN_DISPLAY_LABELS, "total")
    ]
    with pd.ExcelWriter(path) as writer:
        pd.DataFrame(rows).to_excel(writer, sheet_name="summary", index=False)
    return path


def run_main(tmp_path: Path, paths: dict) -> None:
    """Run the plots step with the given paths section."""
    step09_wind_node_nc_plots.main({"paths": paths, "processing": {"log_level": "INFO"}})


class TestFindLatestSummary:

    def test_newest_timestamp_wins(self, tmp_path: Path):
        # Arrange
        for name in ("summary_all_datasets_20261101_120000.xlsx",
                     "summary_all_datasets_20261103_080000.xlsx",
                     "summary_all_datasets_20261102_235959.xlsx",
                     "other_20261201_000000.xlsx"):
            (tmp_path / name).touch()

        # Act
        latest = find_latest_summary(str(tmp_path))

        # Assert
        assert latest.name == "summary_all_datasets_20261103_080000.xlsx"

    def test_folder_without_summary_raises(self, tmp_path: Path):
        # Act & Assert
        with pytest.raises(FileNotFoundError):
            find_latest_summary(str(tmp_path))


class TestMain:

    def test_plots_the_newest_summary_and_copies_them_to_the_readme_folder(
        self, tmp_path: Path
    ):
        # Arrange
        analysis = tmp_path / "analysis"
        analysis.mkdir()
        write_summary(analysis / "summary_all_datasets_20261101_120000.xlsx")

        # Act
        run_main(tmp_path, {
            "analysis_dir": str(analysis), "readme_figures_dir": str(tmp_path / "figures"),
        })

        # Assert
        assert len(list(analysis.glob("stacked_bar_P_GW_*.png"))) == 1
        assert len(list(analysis.glob("stacked_bar_E_ann_TWh_*.png"))) == 1
        assert (tmp_path / "figures" / "stacked_bar_P_GW_latest.png").exists()

    def test_without_readme_folder_no_fixed_name_copy_is_written(self, tmp_path: Path):
        # Arrange
        analysis = tmp_path / "analysis"
        analysis.mkdir()
        write_summary(analysis / "summary_all_datasets_20261101_120000.xlsx")

        # Act
        run_main(tmp_path, {"analysis_dir": str(analysis)})

        # Assert
        assert not list(tmp_path.rglob("*_latest.png"))

    def test_total_row_is_not_plotted_as_a_range(self, tmp_path: Path, monkeypatch):
        # Arrange
        analysis = tmp_path / "analysis"
        analysis.mkdir()
        write_summary(analysis / "summary_all_datasets_20261101_120000.xlsx")
        plotted: list = []
        monkeypatch.setattr(
            step09_wind_node_nc_plots, "write_summary_plots",
            lambda df, *args: plotted.append(set(df["cf_range"])),
        )

        # Act
        run_main(tmp_path, {"analysis_dir": str(analysis)})

        # Assert
        assert plotted == [set(CF_BIN_DISPLAY_LABELS)]

    def test_folder_without_summary_raises(self, tmp_path: Path):
        # Act & Assert
        with pytest.raises(FileNotFoundError):
            run_main(tmp_path, {"analysis_dir": str(tmp_path)})

