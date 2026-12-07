import shutil
import warnings
from pathlib import Path

import numpy as np
import pytest

from src.plugins.wind_processing.common.wind_constants import HOURS_PER_YEAR
from src.plugins.wind_processing.common.wind_cf import asymptotic_cap_cf
from src.plugins.wind_processing.preprocessing.step03_wind_municipality_csv_to_nc import (
    MunicipalityWindDataProcessor,
)


class TestMunicipalityWindDataProcessor:

    def test_capacity_row_in_watts_gives_turbine_count(
        self, municipality_csv_dir: Path, municipality_config: dict
    ):
        # Arrange: the capacity row holds 2, 4, ... 10 MW in W, the turbines have 2 MW.
        processor = MunicipalityWindDataProcessor(str(municipality_csv_dir), config=municipality_config)

        # Act
        processor.build_municipality_data()

        # Assert
        np.testing.assert_allclose(processor.annual_cum["N"][0], [1, 2, 3, 4, 5])

    def test_annual_file_without_winter_partner_raises(
        self, municipality_csv_dir: Path, municipality_config: dict
    ):
        # Arrange
        shutil.copy(
            municipality_csv_dir / "any_municipality.csv",
            municipality_csv_dir / "any_unpaired_municipality.csv",
        )
        processor = MunicipalityWindDataProcessor(str(municipality_csv_dir), config=municipality_config)

        # Act & Assert
        with pytest.raises(ValueError):
            processor.build_municipality_data()


# One municipality, two hours, three bins; bin 1 adds no turbines.
CUMULATIVE_TURBINES = np.array([[1.0, 1.0, 3.0]])
CUMULATIVE_PROFILES = np.array([[[0.4, 0.4, 0.3], [0.2, 0.2, 0.2]]])


class TestCumulativeToIncremental:

    def test_incremental_profiles_and_counts(self, processed: MunicipalityWindDataProcessor):
        # Act
        cf_incr, n_incr = processed._cumulative_to_incremental(
            CUMULATIVE_PROFILES, CUMULATIVE_TURBINES
        )

        # Assert: bin 2 = (3 * 0.3 - 1 * 0.4) / 2 and (3 * 0.2 - 1 * 0.2) / 2
        np.testing.assert_allclose(n_incr, [[1, 0, 2]])
        np.testing.assert_allclose(cf_incr, [[[0.4, np.nan, 0.25], [0.2, np.nan, 0.2]]])

    def test_bin_without_turbines_but_energy_difference_warns(
        self, processed: MunicipalityWindDataProcessor, caplog
    ):
        # Arrange
        profiles = CUMULATIVE_PROFILES.copy()
        profiles[0, 0, 1] += 0.01

        # Act
        cf_incr, _ = processed._cumulative_to_incremental(profiles, CUMULATIVE_TURBINES)

        # Assert
        assert "bin 1" in caplog.text
        assert np.isnan(cf_incr[0, :, 1]).all()

    def test_incremental_cf_mean_is_zero_without_new_turbines(
        self, processed: MunicipalityWindDataProcessor
    ):
        # Act
        cf_incr_mean = processed._incremental_cf_mean(CUMULATIVE_PROFILES, CUMULATIVE_TURBINES)

        # Assert: bin means 0.3, 0.3, 0.25; bin 2 = (3 * 0.25 - 1 * 0.3) / 2
        np.testing.assert_allclose(cf_incr_mean, [[0.3, 0.0, 0.225]])


# 1 to 5 turbines of 2 MW; the capacity row of the CSV is in W.
TURBINE_CAPACITY_MW = 2.0
CUMULATIVE_CAPACITY_W = [2e6, 4e6, 6e6, 8e6, 10e6]
# Mean CF of the five cumulative bins; the incremental bin means are 0.40, 0.36, 0.26, 0.18, 0.10.
CUMULATIVE_BIN_CF = [0.40, 0.38, 0.34, 0.30, 0.26]
# The hourly CF alternates between 0.8 and 1.2 times the bin mean.
HOURLY_SHAPE = np.where(np.arange(HOURS_PER_YEAR) % 2 == 0, 0.8, 1.2)


def write_shaped_csv(path: Path, bin_cf: list[float]) -> None:
    hourly_cf = HOURLY_SHAPE[:, None] * np.array(bin_cf)[None, :]
    rows = np.vstack([CUMULATIVE_CAPACITY_W, hourly_cf])
    np.savetxt(path, rows, header="b1 b2 b3 b4 b5", comments="")


CF_CAP = 0.3


def process_bin_cf(tmp_path: Path, municipality_config: dict, bin_cf: list[float], cap: bool = True):
    """Return the processor of one municipality whose cumulative bins have the mean CF bin_cf.

    The processor is capped with CF_CAP unless cap is False.
    """
    csv_dir = tmp_path / "shaped_csv"
    csv_dir.mkdir()
    write_shaped_csv(csv_dir / "any_municipality.csv", bin_cf)
    write_shaped_csv(csv_dir / "any_municipality_winter.csv", bin_cf)
    processor = MunicipalityWindDataProcessor(str(csv_dir), config=municipality_config).build_municipality_data()
    return processor.apply_cf_cap(CF_CAP) if cap else processor


class TestApplyCfCap:

    def test_process_alone_keeps_the_uncapped_data(self, tmp_path: Path, municipality_config: dict):
        # Act
        processor = process_bin_cf(tmp_path, municipality_config, CUMULATIVE_BIN_CF, cap=False)

        # Assert
        assert processor.cf_cap is None
        np.testing.assert_allclose(processor.annual_incr["CF_mean"][0, 0], 0.40)


    def test_incremental_bin_means_are_capped(self, tmp_path: Path, municipality_config: dict):
        # Act
        processor = process_bin_cf(tmp_path, municipality_config, CUMULATIVE_BIN_CF)

        # Assert: 0.40 and 0.36 and 0.26 are above the threshold 0.25, 0.18 and 0.10 are not
        uncapped = np.array([0.40, 0.36, 0.26, 0.18, 0.10])
        np.testing.assert_allclose(
            processor.annual_incr["CF_mean"][0], asymptotic_cap_cf(uncapped, cap=CF_CAP), rtol=1e-9
        )
        assert processor.annual_incr["CF_mean"].max() < CF_CAP

    def test_hourly_shape_of_a_scaled_profile_is_kept(self, tmp_path: Path, municipality_config: dict):
        # Act
        processor = process_bin_cf(tmp_path, municipality_config, CUMULATIVE_BIN_CF)

        # Assert: the hours alternate between 0.8 and 1.2 times the mean, a ratio of 1.5
        profile = processor.annual_incr["cf_profiles"][0, :, 0]
        np.testing.assert_allclose(profile[1] / profile[0], 1.5)

    def test_cumulative_profiles_are_consistent_with_the_scaled_incremental_ones(
        self, tmp_path: Path, municipality_config: dict
    ):
        # Act
        processor = process_bin_cf(tmp_path, municipality_config, CUMULATIVE_BIN_CF)

        # Assert: cumulative mean of a bin = turbine-weighted mean of the incremental bin means
        incr_means = processor.annual_incr["CF_mean"][0]
        n_incr = processor.annual_incr["N"][0]
        n_cum = processor.annual_cum["N"][0]
        np.testing.assert_allclose(
            processor.annual_cum["CF_mean"][0], np.cumsum(n_incr * incr_means) / n_cum
        )

    def test_energy_is_computed_from_the_scaled_profiles(self, tmp_path: Path, municipality_config: dict):
        # Act
        processor = process_bin_cf(tmp_path, municipality_config, CUMULATIVE_BIN_CF)

        # Assert: first bin, 1 turbine of 2 MW, GWh
        capped_cf = asymptotic_cap_cf(np.array(0.40), cap=CF_CAP)
        expected = capped_cf * TURBINE_CAPACITY_MW * HOURS_PER_YEAR / 1e3
        assert processor.annual_incr["E_ann"][0, 0] == pytest.approx(expected)

    def test_bins_up_to_the_threshold_are_unchanged(self, tmp_path: Path, municipality_config: dict):
        # Act
        processor = process_bin_cf(tmp_path, municipality_config, [0.2, 0.2, 0.2, 0.2, 0.2])

        # Assert
        expected_profile = HOURLY_SHAPE * 0.2
        np.testing.assert_allclose(processor.annual_cum["cf_profiles"][0, :, 4], expected_profile)
        np.testing.assert_allclose(processor.annual_incr["CF_mean"][0], 0.2)


class TestIncrementalCfMean:

    def test_municipality_without_valid_hours_gives_nan_without_warning(
        self, processed: MunicipalityWindDataProcessor
    ):
        # Arrange: one municipality, all hours NaN
        cf_cum = np.full((1, 4, 5), np.nan)
        n_cum = np.zeros((1, 5))

        # Act
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            result = processed._incremental_cf_mean(cf_cum, n_cum)

        # Assert
        assert np.isnan(result[0, 0])
