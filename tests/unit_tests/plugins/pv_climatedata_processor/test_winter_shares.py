"""Tests for `winter_shares.py`: the winter-share diagnostic of step 02."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from src.plugins.pv_climatedata_processor import winter_shares
from .conftest import CALIBRATION_YEARS, ROOFTOP


class TestCompareWinterShares:
    """Step 03 keeps each block's climate energy, so the output carries the
    climate series' seasons; step 02 sets them beside the historic reference's."""

    BUS = "CH_Aathal_220"
    COLUMNS = {BUS: {"tilt-35_S": {"tilt-35_S": 1.0}}}

    def write(
        self, tmp_path: Path,
        reference_power: tuple[float, float] = (1.0, 3.0),
    ) -> str:
        """Write one bus with one installed orientation, and return the reference.

        The reference: 1 Wh/Wp every hour of January, 3 of July (winter share
        25 %), unless `reference_power` says otherwise. The climate series,
        2018: 3 in January, 1 in July (winter share 75 %); 2029, outside the
        calibration period, the other way round.
        """
        hours = pd.DatetimeIndex(
            list(pd.date_range("2016-01-01", periods=24, freq="h"))
            + list(pd.date_range("2016-07-01", periods=24, freq="h"))
        )
        reference = tmp_path / "reference.nc"
        xr.Dataset(
            {
                "specificPower": (
                    ("unit", "time", "azimuth", "tilt"),
                    np.repeat(reference_power, 24).reshape(1, 48, 1, 1),
                ),
                "Wp": (("unit", "azimuth", "tilt", "size_class"), np.full((1, 1, 1, 1), 1000.0)),
                "name": (("unit", "azimuth", "tilt", "size_class"),
                         np.full((1, 1, 1, 1), f"CH_RES_PV_{self.BUS}_35_180_1-10kW")),
            },
            coords={"unit": [0], "time": hours, "azimuth": [180], "tilt": [35], "size_class": [0]},
        ).to_netcdf(reference)
        blocks = pd.DatetimeIndex(
            ["2018-01-01 01:30", "2018-07-01 01:30", "2029-01-01 01:30", "2029-07-01 01:30"]
        )
        xr.Dataset(
            {"tilt-35_S": ("time", [3.0, 1.0, 1.0, 3.0])}, coords={"time": blocks}
        ).to_netcdf(tmp_path / f"{self.BUS}.nc")
        return str(reference)

    def test_each_bus_is_compared_in_the_calibration_period(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        # Arrange
        reference = self.write(tmp_path)
        sut = winter_shares.compare_winter_shares

        # Act
        with caplog.at_level("INFO"), ROOFTOP.read_historic_reference(reference) as ds:
            result = sut(
                ROOFTOP, self.COLUMNS, ds, str(tmp_path), str(tmp_path / "climate_years"), CALIBRATION_YEARS
            )

        # Assert
        assert result == {self.BUS: (pytest.approx(0.25), pytest.approx(0.75))}
        assert (
            "CH_Aathal_220 winter share: 25.0 % in the historic reference, 75.0 % in the "
            "climate series it is downscaled from"
        ) in caplog.text
        assert (
            "Winter share over 1 buses, capacity-weighted: 25.0 % in the "
            "historic reference, 75.0 % in the climate series"
        ) in caplog.text

    def test_the_climate_side_is_the_weighted_series(
        self, tmp_path: Path
    ) -> None:
        """What step 03 downscales from, not the variable of the column's name."""
        # Arrange
        reference = self.write(tmp_path)
        filtered = tmp_path / f"{self.BUS}.nc"
        with xr.open_dataset(filtered) as ds:
            ds = ds.load()
        ds["tilt-35_W"] = ("time", [0.0, 2.0, 0.0, 0.0])
        ds.to_netcdf(filtered)
        columns = {self.BUS: {"tilt-35_S": {"tilt-35_S": 1.0, "tilt-35_W": 1.0}}}
        sut = winter_shares.compare_winter_shares

        # Act
        with ROOFTOP.read_historic_reference(reference) as opened:
            result = sut(
                ROOFTOP, columns, opened, str(tmp_path), str(tmp_path / "climate_years"), CALIBRATION_YEARS
            )

        # Assert: 3 in January against 1 + 2 in July
        assert result[self.BUS][1] == pytest.approx(0.5)

    def test_the_shares_are_written_beside_the_climate_years(
        self, tmp_path: Path
    ) -> None:
        """Kept with the scenario's output, not only in the log."""
        # Arrange
        reference = self.write(tmp_path)
        sut = winter_shares.compare_winter_shares

        # Act
        with ROOFTOP.read_historic_reference(reference) as opened:
            sut(ROOFTOP, self.COLUMNS, opened, str(tmp_path), str(tmp_path / "climate_years"), CALIBRATION_YEARS)

        # Assert
        written = pd.read_csv(tmp_path / "climate_years" / "winter_shares.csv")
        assert list(written.columns) == ["BusName", "reference_winter_share", "climate_winter_share"]
        assert written["BusName"].tolist() == [self.BUS]
        assert written["reference_winter_share"].tolist() == [pytest.approx(0.25)]
        assert written["climate_winter_share"].tolist() == [pytest.approx(0.75)]

    def test_a_bus_without_reference_energy_has_no_share_and_does_not_stop_the_run(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        """0 / 0 is no share: NaN, a warning, and no summary built on it."""
        # Arrange
        reference = self.write(tmp_path, reference_power=(0.0, 0.0))
        sut = winter_shares.compare_winter_shares

        # Act
        with caplog.at_level("INFO"), ROOFTOP.read_historic_reference(reference) as opened:
            result = sut(
                ROOFTOP, self.COLUMNS, opened, str(tmp_path), str(tmp_path / "climate_years"), CALIBRATION_YEARS
            )

        # Assert
        reference_share, climate_share = result[self.BUS]
        assert np.isnan(reference_share)
        assert climate_share == pytest.approx(0.75)
        assert "CH_Aathal_220 has no energy in the historic reference" in caplog.text
        assert "Winter share over" not in caplog.text
