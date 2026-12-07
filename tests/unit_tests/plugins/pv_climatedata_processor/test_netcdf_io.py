"""Tests for `netcdf_io.py`: how every step writes its NetCDF files."""

from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

from src.plugins.pv_climatedata_processor import netcdf_io


class TestWriteNetcdf:
    """Every step writes its NetCDF files through `write_netcdf`."""

    def test_every_variable_is_written_compressed_and_unchanged(
        self, tmp_path: Path
    ) -> None:
        # Arrange
        sut = netcdf_io.write_netcdf
        dataset = xr.Dataset(
            {
                "tilt-35_S": ("time", np.array([0.0, 1.5, 2.25])),
                "tilt-35_N": ("time", np.array([0.5, 0.0, 1.0])),
            },
            coords={"time": pd.date_range("2016-01-01", periods=3, freq="h")},
        )
        path = tmp_path / "Bus_220.nc"

        # Act
        sut(dataset, str(path))

        # Assert
        with xr.open_dataset(path) as result:
            xr.testing.assert_identical(result, dataset)
            for variable in dataset.data_vars:
                assert result[variable].encoding["zlib"] is True
                assert result[variable].encoding["complevel"] == 5
