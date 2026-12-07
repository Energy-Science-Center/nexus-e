import warnings
from pathlib import Path

import numpy as np
import xarray as xr

from src.plugins.wind_processing.preprocessing.step03_wind_municipality_csv_to_nc import (
    MunicipalityWindDataProcessor,
)
from src.plugins.wind_processing.common.wind_municipality_nc import (
    read_municipality_dict,
    write_municipality_nc,
)


def expected_netcdf_variables() -> list[str]:
    """Return the variable names of a municipality NetCDF in file order."""
    names = ["node_name"]
    for season in ("annual", "winter"):
        for structure in ("cum", "incr"):
            metrics = ["N", "P", "CF_mean", "E_ann", "cf_profiles"]
            if structure == "incr":
                metrics.append("cf_mean")
            names += [f"{season}_{structure}_{metric}" for metric in metrics]
    return names


class TestNetcdf:

    def test_time_has_no_units_and_files_with_hour_units_are_read_without_warning(
        self, tmp_path: Path, processed: MunicipalityWindDataProcessor
    ):
        # Arrange: a file written before the units were dropped has time units "hours"
        new_path = str(tmp_path / "new.nc")
        old_path = str(tmp_path / "old.nc")
        write_municipality_nc(processed, new_path, dataset_name="any_dataset")
        with xr.open_dataset(new_path, decode_timedelta=False) as ds:
            old = ds.load()
        old["time"].attrs["units"] = "hours"
        old.to_netcdf(old_path)

        # Act
        with warnings.catch_warnings():
            warnings.simplefilter("error", FutureWarning)
            old_data = read_municipality_dict(old_path)
            new_data = read_municipality_dict(new_path)

        # Assert
        with xr.open_dataset(new_path) as ds:
            assert "units" not in ds["time"].attrs and "units" not in ds["time"].encoding
        assert old_data.keys() == new_data.keys()

    def test_file_has_the_agreed_variables_and_attributes(
        self, tmp_path: Path, processed: MunicipalityWindDataProcessor
    ):
        # Arrange
        nc_path = str(tmp_path / "out" / "municipality.nc")

        # Act
        write_municipality_nc(processed, nc_path, dataset_name="any_dataset")

        # Assert
        with xr.open_dataset(nc_path) as ds:
            assert list(ds.data_vars) == expected_netcdf_variables()
            assert ds["winter_incr_cf_profiles"].dims == ("municipality", "time", "bin")
            assert ds["annual_cum_N"].dims == ("municipality", "bin")
            assert ds["annual_cum_E_ann"].attrs == {
                "long_name": "Annual energy production (cumulative)",
                "units": "GWh",
                "optimization": "annual",
            }
            assert ds["winter_incr_cf_mean"].attrs == {
                "long_name": "Mean incremental capacity factor (incremental)",
                "units": "dimensionless",
                "optimization": "winter",
            }
            assert ds["winter_incr_CF_mean"].attrs["long_name"] == (
                "Mean capacity factor (incremental)"
            )

    def test_netcdf_round_trip_keeps_the_data(
        self, tmp_path: Path, processed: MunicipalityWindDataProcessor
    ):
        # Arrange
        nc_path = str(tmp_path / "municipality.nc")
        write_municipality_nc(processed, nc_path)

        # Act
        loaded = MunicipalityWindDataProcessor.from_netcdf_processor(nc_path)
        municipality_dict = read_municipality_dict(nc_path)

        # Assert
        np.testing.assert_allclose(loaded.winter_incr["E_ann"], processed.winter_incr["E_ann"])
        np.testing.assert_allclose(loaded.annual_incr["cf_mean"], processed.annual_incr["cf_mean"])
        incr = municipality_dict[processed.municipalities[0]]["annual_opti"]["incr"]
        np.testing.assert_allclose(incr["CF_mean_ann"], processed.annual_incr["CF_mean"][0])
        np.testing.assert_allclose(incr["np_profiles"], processed.annual_incr["cf_profiles"][0])
        np.testing.assert_allclose(incr["np_cf_mean"], processed.annual_incr["cf_mean"][0])
