"""Writing the NetCDF files every step produces."""

import xarray as xr

# The zlib compression level of every NetCDF file the steps write. Lossless:
# it changes only the file size and the write time.
NETCDF_COMPRESSION_LEVEL = 5


def write_netcdf(dataset: xr.Dataset, path: str) -> None:
    """Write `dataset` to `path`, with every variable zlib-compressed."""
    encoding = {
        variable: {"zlib": True, "complevel": NETCDF_COMPRESSION_LEVEL}
        for variable in dataset.data_vars
    }
    dataset.to_netcdf(path, encoding=encoding)
