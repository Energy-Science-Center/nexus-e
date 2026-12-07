import pandas as pd
import pytest

from src.plugins.wind_processing.nexus_input.wind_placement_municipality_summary import (
    calculate_municipality_statistics,
    write_combined_summary,
)


class TestCalculateMunicipalityStatistics:

    def test_energy_is_summed_per_municipality(self):
        # Arrange
        turbines = pd.DataFrame(
            {
                "municipality": ["any_a", "any_a", "any_b"],
                "cf_placement": [0.2, 0.3, 0.4],
                "capacity_mw": [2.0, 4.0, 3.0],
            }
        )

        # Act
        statistics = calculate_municipality_statistics(turbines, "any_mask")

        # Assert
        energy = statistics.set_index("municipality")["E_GWh"]
        assert energy["any_a"] == pytest.approx((0.2 * 2.0 + 0.3 * 4.0) * 8760 / 1e3)
        assert energy["any_b"] == pytest.approx(0.4 * 3.0 * 8760 / 1e3)
        assert list(statistics["N"]) == [2, 1]
        assert set(statistics["mask"]) == {"any_mask"}


class TestWriteCombinedSummary:

    def test_masks_are_written_below_each_other(self, tmp_path):
        # Arrange
        summaries = [
            pd.DataFrame({"municipality": ["any_a"], "mask": ["mask_1"], "P_MW": [2.0]}),
            pd.DataFrame({"municipality": ["any_a"], "mask": ["mask_2"], "P_MW": [5.0]}),
        ]
        output_path = tmp_path / "summary.xlsx"

        # Act
        write_combined_summary(summaries, output_path)

        # Assert
        written = pd.read_excel(output_path)
        assert list(written["mask"]) == ["mask_1", "mask_2"]
        assert list(written["P_MW"]) == [2.0, 5.0]
