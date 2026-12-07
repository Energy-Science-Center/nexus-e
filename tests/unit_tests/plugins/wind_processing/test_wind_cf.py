import numpy as np
import pytest

from src.plugins.wind_processing.common.wind_constants import CF_CAP_THRESHOLD
from src.plugins.wind_processing.common.wind_cf import asymptotic_cap_cf, get_cf_category


class TestGetCfCategory:

    @pytest.mark.parametrize(
        ("cf_value", "expected_category"),
        [
            # A CF on an edge belongs to the lower bin.
            (0.0, "cat5"),
            (0.15, "cat5"),
            (0.2, "cat4"),
            (0.25, "cat3"),
            (0.3, "cat2"),
            (0.31, "cat1"),
            (1.0, "cat1"),
        ],
    )
    def test_assigns_edge_values_to_lower_bin(self, cf_value: float, expected_category: str):
        # Act
        category = get_cf_category([cf_value])[0]

        # Assert
        assert category == expected_category


class TestAsymptoticCapCf:

    def test_values_up_to_the_threshold_are_unchanged(self):
        # Arrange
        cf = np.array([0.0, 0.1, CF_CAP_THRESHOLD])

        # Act
        capped = asymptotic_cap_cf(cf, cap=0.30)

        # Assert
        np.testing.assert_array_equal(capped, cf)

    def test_values_above_the_threshold_follow_the_exponential_formula(self):
        # Act
        capped = asymptotic_cap_cf(np.array([0.447]), cap=0.30)

        # Assert: 0.25 + 0.05 * (1 - exp(-(0.447 - 0.25) / 0.05))
        assert capped[0] == pytest.approx(0.25 + 0.05 * (1 - np.exp(-0.197 / 0.05)))

    def test_values_stay_below_the_cap_and_keep_their_order(self):
        # Arrange
        cf = np.linspace(0.0, 1.0, 101)

        # Act
        capped = asymptotic_cap_cf(cf, cap=0.30)

        # Assert
        assert capped.max() < 0.30
        assert np.all(np.diff(capped) > 0)

    def test_nan_stays_nan(self):
        # Act
        capped = asymptotic_cap_cf(np.array([np.nan, 0.4]), cap=0.30)

        # Assert
        assert np.isnan(capped[0])
        assert not np.isnan(capped[1])

    @pytest.mark.parametrize("cap", [CF_CAP_THRESHOLD, 0.2])
    def test_cap_not_above_the_threshold_raises(self, cap: float):
        # Act & Assert
        with pytest.raises(ValueError, match="cf_cap"):
            asymptotic_cap_cf(np.array([0.4]), cap=cap)
