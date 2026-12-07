"""
Module: wind_municipality_nc
Author: Jara Späte

Description:
Format of the municipality NetCDF (MUNICIPALITY_NC_FILE_NAME) that steps 3 and 4 write and that
step 6 and the summary rebuild read. Each data container is one WIND-TOPO site optimisation (season
"annual" or "winter") in one structure ("cum" cumulative or "incr" incremental); every metric of
a container is stored as the variable <season>_<structure>_<metric>, next to node_name.
"""

import logging
import os
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd
import xarray as xr

from src.plugins.wind_processing.common.wind_constants import CF_CAP_THRESHOLD

if TYPE_CHECKING:
    from src.plugins.wind_processing.preprocessing.step03_wind_municipality_csv_to_nc import (
        MunicipalityWindDataProcessor,
    )

# Data containers (season, structure) of the processor, e.g. annual_cum; each holds the
# metrics of _metrics(structure). NetCDF variable: <season>_<structure>_<metric>.
_DATA_CONTAINERS = [
    (season, structure) for season in ("annual", "winter") for structure in ("cum", "incr")
]
_STRUCTURE_NAMES = {"cum": "cumulative", "incr": "incremental"}
# Long name and unit of each metric in the NetCDF.
_METRIC_ATTRS = {
    'N': ('Number of turbines', 'count'),
    'P': ('Installed capacity', 'MW'),
    'CF_mean': ('Mean capacity factor', 'dimensionless'),
    'E_ann': ('Annual energy production', 'GWh'),
    'cf_profiles': ('Hourly capacity factor profiles', 'dimensionless'),
    'cf_mean': ('Mean incremental capacity factor', 'dimensionless'),
}
# Keys of the read_municipality_dict dictionary that differ from the metric names.
_DICT_KEYS = {'CF_mean': 'CF_mean_ann', 'cf_profiles': 'np_profiles', 'cf_mean': 'np_cf_mean'}


def _metrics(structure: str) -> list[str]:
    """Return the metrics of one data structure; cf_mean exists for "incr" only."""
    metrics = ['N', 'P', 'CF_mean', 'E_ann', 'cf_profiles']
    return metrics + ['cf_mean'] if structure == 'incr' else metrics


def _netcdf_variable_name(season: str, structure: str, metric: str) -> str:
    return f"{season}_{structure}_{metric}"


_NETCDF_VARIABLES = [
    (season, structure, metric)
    for season, structure in _DATA_CONTAINERS
    for metric in _metrics(structure)
]


def write_municipality_nc(
    processor: "MunicipalityWindDataProcessor", file_path: str, dataset_name: str = ""
) -> str:
    """
    Write the data of a processed step 3 processor to a municipality NetCDF.

    Args:
        processor: Processed MunicipalityWindDataProcessor (after process and assign_nodes)
        file_path: Output NetCDF file path
        dataset_name: Name of the dataset for metadata

    Returns:
        str: Path to saved NetCDF file
    """
    # Create output directory if it doesn't exist
    os.makedirs(os.path.dirname(file_path), exist_ok=True)

    # Create coordinates
    coords = {
        'municipality': processor.municipalities,
        'time': np.arange(processor.n_hours),
        'bin': np.arange(processor.n_bins)
    }

    # Create data variables with their attributes
    data_vars = {'node_name': (['municipality'], processor.node_names)}
    for season, structure, metric in _NETCDF_VARIABLES:
        dims = ['municipality', 'time', 'bin'] if metric == 'cf_profiles' else ['municipality', 'bin']
        long_name, units = _METRIC_ATTRS[metric]
        attrs = {
            'long_name': f"{long_name} ({_STRUCTURE_NAMES[structure]})",
            'units': units,
            'optimization': season,
        }
        data_vars[_netcdf_variable_name(season, structure, metric)] = (
            dims, getattr(processor, f"{season}_{structure}")[metric], attrs
        )

    # Create dataset
    ds = xr.Dataset(data_vars=data_vars, coords=coords)

    # Add global metadata (hardcoded defaults - rarely changed)
    ds.attrs.update({
        'title': 'Municipality-level wind energy data',
        'description': 'Hourly wind energy capacity factor profiles and derived metrics',
        'dataset': dataset_name,
        'created': pd.Timestamp.now().isoformat(),
        'turbine_capacity_MW': processor.turbine_capacity_MW,
        'year': processor.config['time']['year'],
        'source': 'WIND-TOPO model',
        'references': 'Dujardin et al. (2021) https://doi.org/10.1016/j.apenergy.2021.117303'
    })

    if processor.cf_cap is not None:
        ds.attrs.update({
            'cf_cap': processor.cf_cap,
            'cf_cap_threshold': CF_CAP_THRESHOLD,
        })

    ds['node_name'].attrs = {'long_name': 'Grid node name'}
    ds['municipality'].attrs = {'long_name': 'Municipality name'}
    ds['time'].attrs = {'long_name': 'Hour of year',
                       'description': f'Hour index from start of {processor.config["time"]["year"]} (leap year)'}
    ds['bin'].attrs = {'long_name': 'Performance bin',
                      'description': f"Wind turbine performance bin (0-{processor.n_bins-1})"}

    # Save with compression (hardcoded defaults - rarely changed)
    encoding = {var: {
        'zlib': True,
        'complevel': 4,  # compression level 1-9
        'shuffle': True
    } for var in ds.data_vars if var != 'node_name'}

    ds.to_netcdf(file_path, encoding=encoding)
    ds.close()

    logging.info(f"Saved NetCDF file to {file_path}")
    return file_path


def read_municipality_data(nc_path: str) -> dict:
    """Return the processor attributes stored in a municipality NetCDF, keyed by attribute name.

    Keys: municipalities, node_names, n_bins, n_hours, turbine_capacity_MW, dataset_name, cf_cap
    (None in uncapped files) and one data container "<season>_<structure>" per entry of
    _DATA_CONTAINERS.
    """
    with xr.open_dataset(nc_path, engine="netcdf4", decode_timedelta=False) as ds:
        data = {
            "municipalities": [str(m) for m in ds.municipality.values],
            "node_names": [str(n) for n in ds["node_name"].values],
            "n_bins": int(ds.sizes["bin"]),
            "n_hours": int(ds.sizes["time"]),
            "turbine_capacity_MW": float(ds.attrs["turbine_capacity_MW"]),
            "cf_cap": ds.attrs.get("cf_cap"),
            "dataset_name": str(ds.attrs.get("dataset", "")),
        }
        for season, structure in _DATA_CONTAINERS:
            data[f"{season}_{structure}"] = {
                metric: ds[_netcdf_variable_name(season, structure, metric)].values
                for metric in _metrics(structure)
            }
    logging.info(f"Loaded {nc_path} ({len(data['municipalities'])} municipalities)")
    return data


def read_municipality_dict(file_path: str) -> dict:
    """
    Return the municipality NetCDF as a nested dictionary, the format step 6 matches against.

    The structure is the one of the former pickle files:
    {municipality: {"<season>_opti": {structure: {metric: values}}, "node_name": ...}}.

    Args:
        file_path: Path to the NetCDF file

    Returns:
        Dictionary with municipality data in original pickle format

    Example:
        >>> muni_dict = read_municipality_dict('data.nc')
        >>> print(muni_dict['Zurich']['annual_opti']['cum']['N'])
    """
    ds = xr.open_dataset(file_path, engine="netcdf4", decode_timedelta=False)

    # Load every variable once; each municipality takes its row.
    arrays = {
        (season, structure, metric): ds[_netcdf_variable_name(season, structure, metric)].values
        for season, structure, metric in _NETCDF_VARIABLES
    }
    node_names = ds['node_name'].values

    municipality_dict = {}
    for i, municipality_name in enumerate(ds.municipality.values):
        municipality_dict[municipality_name] = {
            'mun_idx': i,
            'node_name': str(node_names[i]),
        }
        for season, structure in _DATA_CONTAINERS:
            municipality_dict[municipality_name].setdefault(f"{season}_opti", {})[structure] = {
                _DICT_KEYS.get(metric, metric): arrays[(season, structure, metric)][i]
                for metric in _metrics(structure)
            }

    ds.close()
    return municipality_dict
