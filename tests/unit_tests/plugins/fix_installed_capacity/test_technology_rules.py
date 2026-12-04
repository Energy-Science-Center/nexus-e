"""Tests of is_daily_pump, which mirrors CentIv's daily pumped-storage class."""

import pytest

from src.plugins.fix_installed_capacity.technology_rules import is_daily_pump


class TestIsDailyPump:
    @pytest.mark.parametrize(
        ("country", "technology", "emax_mwh", "expected"),
        [
            ("CH", "Pump-Open", 4790.0, True),  # 47.9 h
            ("CH", "Pump-Closed", 4800.0, False),  # exactly 48 h is not daily
            ("CH", "Pump", 1000.0, True),
            ("DE", "Pump-Open", 1000.0, False),  # only Swiss pumps are daily
            ("CH", "Dam", 1000.0, False),  # only pumps are daily
        ],
    )
    def test_classifies_unit(self, country, technology, emax_mwh, expected):
        # Arrange: 100 MW, so Emax / 100 gives the storage hours in the cases above.
        pmax_mw = 100.0

        # Act
        is_daily = is_daily_pump(country, technology, emax_mwh, pmax_mw)

        # Assert
        assert is_daily is expected
