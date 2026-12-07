"""Step 01: average one climate scenario's climate grid over each bus voronoi.

Reads the climate file and the substation shapefile, and
writes one NetCDF file per bus, a CSV copy on request, and a list of the buses
the climate grid never reached. Terms as in the README (Terms).
"""

import contextlib
import logging
import os
from collections import defaultdict
from dataclasses import dataclass

import dask
import geopandas as gpd
import numpy as np
import pandas as pd
import xarray as xr
from cftime import num2date

from .netcdf_io import (
    write_netcdf,
)
from .paths import (
    CLIMATE_DATA_DIR,
    MODULE_DIR,
    bus_file,
)

logger = logging.getLogger(__name__)

# The climate data folder when the playlist names none. Relative to the module
# folder, so the step reads the same place from any working directory.
DEFAULT_CLIMATE_DATA_DIR = str(MODULE_DIR / CLIMATE_DATA_DIR)

# The CSV of the buses the climate grid reaches nowhere, written next to the
# bus files.
MISSING_BUSES_FILE = "missing_BusNames_{scenario}.csv"

# How far each bus voronoi is widened, in degrees (4.4 km N-S, 3 km E-W): the
# smallest buffer that gives all 135 buses a point on the 0.1 degree climate
# grid. A climate grid of another resolution needs its own value.
VORONOI_BUFFER_DEGREES = 0.04
# Segments per quarter circle of the buffer's rounded corners.
VORONOI_BUFFER_QUARTER_SEGMENTS = 16

# The bus attributes copied from the shapefile onto each bus file. The
# coordinates are written as floats.
BUS_METADATA_FIELDS = ('SwissgridN', 'Country', 'SubRegion')
BUS_COORDINATE_FIELDS = ('X_Coord', 'Y_Coord')

# A climate grid point, as its (lat, lon) position on the climate file's axes.
GridIndex = tuple[int, int]
# One bus's attributes, keyed by the names in the two tuples above.
BusMetadata = dict[str, str | float]


@dataclass
class Step01Config:
    """The settings of one run of this step for one climate scenario, set by `Config`.

    `Config` holds the defaults and describes each setting.
    """

    climate_scenario: str
    shapefile_path: str
    climate_data_dir: str
    output_dir: str
    source_years: list[int]
    export_substation_csv: bool
    use_dask: bool
    n_workers: int
    chunk_size: dict[str, int]
    climate_file_template: str

    @property
    def climate_file_path(self) -> str:
        """The path of this climate scenario's climate file.

        The scenario is written in lower case, as the CNRM files are named ('rcp26').
        """
        file_name = self.climate_file_template.format(
            scenario=self.climate_scenario.lower()
        )
        return os.path.join(self.climate_data_dir, file_name)


@dataclass(frozen=True)
class BusVoronoi:
    """One bus: the climate grid points in its widened bus voronoi, and its metadata."""

    bus_name: str
    grid_indices: list[GridIndex]
    metadata: BusMetadata


@dataclass(frozen=True)
class GridPoints:
    """The climate grid's points as flat arrays, each with its position on both axes."""

    lats: np.ndarray
    lons: np.ndarray
    lat_indices: np.ndarray
    lon_indices: np.ndarray


def _read_substation_shapefile(config: Step01Config) -> gpd.GeoDataFrame:
    """Read the substation shapefile, each bus voronoi widened by the buffer."""
    bus_voronois = gpd.read_file(config.shapefile_path).to_crs("EPSG:4326")

    widened_voronois = bus_voronois.copy()
    widened_voronois["geometry"] = widened_voronois.geometry.apply(
        lambda geom: geom.buffer(
            VORONOI_BUFFER_DEGREES, quad_segs=VORONOI_BUFFER_QUARTER_SEGMENTS,
        )
    )
    return widened_voronois


def _read_climate_dataset(config: Step01Config) -> tuple[xr.Dataset, np.ndarray]:
    """Open the climate file and keep only the climate scenario's source years.

    Also returns the decoded time axis, decoded once for all buses.
    """
    logger.info("Loading dataset from: %s", config.climate_file_path)
    if config.use_dask:
        ds = xr.open_dataset(
            config.climate_file_path, decode_times=False, chunks=config.chunk_size
        )
        logger.info(
            "Using dask with %d workers for parallel processing", config.n_workers
        )
        logger.debug("Chunk size: %s", config.chunk_size)
    else:
        ds = xr.open_dataset(config.climate_file_path, decode_times=False)
        logger.info("Loading entire dataset into memory (no dask)")

    time_units = ds['time'].attrs['units']
    time_calendar = ds['time'].attrs.get('calendar', 'standard')
    decoded_time = num2date(ds['time'].values, units=time_units, calendar=time_calendar)

    time_mask = pd.Series([dt.year in config.source_years for dt in decoded_time])
    filtered_indices = time_mask[time_mask].index.tolist()

    ds = ds.isel(time=filtered_indices)
    decoded_time = decoded_time[filtered_indices]

    # At info level: a wrong count here affects the whole run.
    logger.info(
        "Filtered %s to source years %s: %d timesteps, %d variables",
        config.climate_scenario, config.source_years,
        len(decoded_time), len(list(ds.data_vars)),
    )

    return ds, decoded_time


def _flatten_grid_points(lats: np.ndarray, lons: np.ndarray) -> GridPoints:
    """Flatten the lat/lon grid, keeping each point's position on both axes.

    The spatial join needs flat points, the averaging needs their positions.
    """
    lon_mesh, lat_mesh = np.meshgrid(lons, lats)
    lat_index_mesh, lon_index_mesh = np.meshgrid(
        np.arange(len(lats)), np.arange(len(lons)), indexing='ij'
    )
    return GridPoints(
        lats=lat_mesh.flatten(),
        lons=lon_mesh.flatten(),
        lat_indices=lat_index_mesh.flatten(),
        lon_indices=lon_index_mesh.flatten(),
    )


def _get_bus_voronois(
    ds: xr.Dataset, bus_voronois: gpd.GeoDataFrame
) -> list[BusVoronoi]:
    """Return the climate grid points in each bus voronoi, for buses with any."""
    # The join adds these columns, so the shapefile must not have them already.
    # Otherwise sjoin renames both.
    conflicting_columns = {'lat_idx', 'lon_idx'} & set(bus_voronois.columns)
    if conflicting_columns:
        raise ValueError(
            f"The substation shapefile already carries "
            f"{sorted(conflicting_columns)}, which the grid index columns "
            f"need; the spatial join would rename them"
        )

    lons = ds['lon'].values
    lats = ds['lat'].values

    points = _flatten_grid_points(lats, lons)

    grid_points_gdf = gpd.GeoDataFrame(
        {
            'lon': points.lons,
            'lat': points.lats,
            'lat_idx': points.lat_indices,
            'lon_idx': points.lon_indices,
        },
        geometry=gpd.points_from_xy(points.lons, points.lats),
        crs="EPSG:4326"
    )

    logger.debug("Performing spatial join")
    spatial_join = gpd.sjoin(
        grid_points_gdf, bus_voronois, how="inner", predicate="intersects"
    )

    logger.debug("Creating the climate grid point to bus mapping")
    bus_to_grids: dict[str, list[GridIndex]] = defaultdict(list)
    for bus_name, lat_index, lon_index in zip(
        spatial_join['BusName'], spatial_join['lat_idx'], spatial_join['lon_idx']
    ):
        bus_to_grids[bus_name].append((int(lat_index), int(lon_index)))

    logger.info("Found %d buses with data", len(bus_to_grids))

    buses = []
    for bus_name, grid_indices in bus_to_grids.items():
        meta_row = bus_voronois[bus_voronois['BusName'] == bus_name].iloc[0]
        metadata = {
            **{name: meta_row[name] for name in BUS_METADATA_FIELDS},
            **{name: float(meta_row[name]) for name in BUS_COORDINATE_FIELDS},
        }
        buses.append(BusVoronoi(bus_name, grid_indices, metadata))
    return buses


def _get_bus_climate_series(
    ds: xr.Dataset,
    bus: BusVoronoi,
    decoded_time: np.ndarray,
    config: Step01Config,
) -> xr.Dataset:
    """Return one bus's climate series.

    Every variable is averaged over the bus's climate grid points.
    """
    # All climate grid points of the bus, for all variables at once, along a new
    # `grid_point` dimension that the mean then removes.
    lat_indices, lon_indices = zip(*bus.grid_indices)
    points = ds.isel(
        lat=xr.DataArray(list(lat_indices), dims='grid_point'),
        lon=xr.DataArray(list(lon_indices), dims='grid_point'),
    )
    bus_ds = points.mean(dim='grid_point')

    # Computed here, so that with dask only this bus is in memory.
    if config.use_dask:
        bus_ds = bus_ds.compute()

    # Name the variables as profile columns: tilt_15_azimuth_E -> tilt-15_E.
    bus_ds = bus_ds.rename({
        var: var.replace('tilt_', 'tilt-').replace('_azimuth_', '_')
        for var in bus_ds.data_vars
    })

    bus_ds['time'] = ('time', decoded_time)

    bus_ds.attrs['BusName'] = bus.bus_name
    bus_ds.attrs.update(bus.metadata)
    bus_ds.attrs['Climate_scenario'] = config.climate_scenario
    bus_ds.attrs['n_grid_points'] = len(bus.grid_indices)

    return bus_ds


def _write_bus_climate_series(
    bus_ds: xr.Dataset, bus_name: str, config: Step01Config
) -> None:
    """Write one bus's climate series as NetCDF, and as CSV when asked."""
    netcdf_path = bus_file(config.output_dir, bus_name)
    write_netcdf(bus_ds, netcdf_path)

    if config.export_substation_csv:
        csv_path = os.path.join(config.output_dir, f"{bus_name}.csv")
        bus_ds.to_dataframe().reset_index().to_csv(csv_path, index=False)


def _write_buses_without_climate_data(
    bus_voronois: gpd.GeoDataFrame,
    present_busnames: set[str],
    config: Step01Config,
) -> None:
    """Write the buses the climate grid never reached to a CSV, with a warning.

    Nothing is written when every bus has data.
    """
    all_busnames = set(bus_voronois['BusName'])
    missing_busnames = all_busnames - set(present_busnames)

    if missing_busnames:
        # A bus without climate data gets no profile, so this is a gap in the output.
        logger.warning(
            "%d buses have no data", len(missing_busnames)
        )
        missing_meta = bus_voronois[
            bus_voronois['BusName'].isin(missing_busnames)
        ]
        missing_csv = os.path.join(
            config.output_dir,
            MISSING_BUSES_FILE.format(scenario=config.climate_scenario),
        )
        missing_meta.to_csv(missing_csv, index=False)
        logger.info("Missing buses saved to: %s", missing_csv)
    else:
        logger.info("All buses have data")


def _get_dask_settings(config: Step01Config) -> contextlib.AbstractContextManager:
    """Return dask's scheduler and worker count for this step, as a context manager."""
    if config.use_dask:
        return dask.config.set(scheduler='threads', num_workers=config.n_workers)
    return contextlib.nullcontext()


def run(config: Step01Config) -> None:
    """Run step 01: write one climate series file per bus."""
    os.makedirs(config.output_dir, exist_ok=True)

    # Dask's settings apply to this step only: the data is read lazily and
    # computed bus by bus in the loop below.
    with _get_dask_settings(config):
        logger.info("Loading the bus voronois and the climate dataset")

        bus_voronois = _read_substation_shapefile(config)
        ds, decoded_time = _read_climate_dataset(config)

        logger.info("Mapping the climate grid points onto the buses")

        buses = _get_bus_voronois(ds, bus_voronois)

        # Each bus is written as soon as it is built, so only one bus is in memory
        # at a time.
        written_busnames: set[str] = set()
        logger.info("Processing %d buses", len(buses))
        for bus in buses:
            bus_ds = _get_bus_climate_series(ds, bus, decoded_time, config)
            _write_bus_climate_series(bus_ds, bus.bus_name, config)
            written_busnames.add(bus.bus_name)

        _write_buses_without_climate_data(bus_voronois, written_busnames, config)

    logger.info(
        "Wrote %d buses into %s", len(written_busnames), config.output_dir,
    )
