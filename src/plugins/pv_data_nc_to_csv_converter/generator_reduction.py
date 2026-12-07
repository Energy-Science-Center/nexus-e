"""
Reduce the number of rooftop generators by merging tilt angles.
"""
import logging
from dataclasses import replace

import numpy as np
import xarray as xr

from src.plugins.pv_data_nc_to_csv_converter.constants import TILT_MERGES
from src.plugins.pv_data_nc_to_csv_converter.rooftop import (
    get_rooftop_generator_name,
    parse_rooftop_generator_name,
)


def apply_generator_number_reduction(rooftop_dataset: xr.Dataset) -> xr.Dataset:
    """Return a rooftop dataset whose tilts are merged by TILT_MERGES, summing Wp and power (in float64).

    Azimuths stay separate; tilts missing from TILT_MERGES stay as they are. Each merged generator keeps
    the name of its first source tilt with the merged tilt written in.
    """
    original_tilts = rooftop_dataset['tilt'].values.tolist()
    merged_tilts = [TILT_MERGES.get(tilt, tilt) for tilt in original_tilts]
    reduced_tilts = sorted(set(merged_tilts))
    capacity_w = rooftop_dataset['Wp'].transpose('unit', 'azimuth', 'tilt', 'size_class')
    power_w = rooftop_dataset['power'].transpose('unit', 'time', 'azimuth', 'tilt')
    reduced_capacity_w = np.zeros(capacity_w.shape[:2] + (len(reduced_tilts),) + capacity_w.shape[3:])
    reduced_power_w = np.zeros(power_w.shape[:3] + (len(reduced_tilts),))
    # One tilt at a time, in the NetCDF's order, so each merged sum adds its sources in a fixed order.
    for tilt_idx, merged_tilt in enumerate(merged_tilts):
        reduced_tilt_idx = reduced_tilts.index(merged_tilt)
        reduced_capacity_w[:, :, reduced_tilt_idx, :] += capacity_w.values[:, :, tilt_idx, :]
        reduced_power_w[..., reduced_tilt_idx] += power_w.values[..., tilt_idx]
    names = rooftop_dataset['name'].transpose('unit', 'azimuth', 'tilt', 'size_class').isel(
        tilt=[merged_tilts.index(tilt) for tilt in reduced_tilts]).assign_coords(tilt=reduced_tilts)
    logging.info(f"Merged {len(original_tilts)} tilts into {len(reduced_tilts)}: "
                 f"{ {tilt: merged for tilt, merged in zip(original_tilts, merged_tilts)} }")
    return xr.Dataset({
        'Wp': _get_reduced_variable(capacity_w, reduced_capacity_w, reduced_tilts),
        'power': _get_reduced_variable(power_w, reduced_power_w, reduced_tilts),
        'name': names.copy(data=_get_names_with_tilts(names)),
    })


def _get_reduced_variable(variable: xr.DataArray, reduced_values: np.ndarray, reduced_tilts: list[int]) -> xr.DataArray:
    """Return reduced_values with the dimensions of variable and reduced_tilts as tilt coordinate."""
    coords = {dim: variable[dim].values for dim in variable.dims if dim != 'tilt'}
    return xr.DataArray(reduced_values, dims=variable.dims, coords={**coords, 'tilt': reduced_tilts})


def _get_names_with_tilts(names: xr.DataArray) -> np.ndarray:
    """Return the generator names with the tilt of their position along the tilt dimension written in."""
    tilts = names['tilt'].broadcast_like(names).transpose(*names.dims).values
    renamed = np.empty(names.shape, dtype=object)
    for indices, generator_name in np.ndenumerate(names.values):
        name_parts = parse_rooftop_generator_name(str(generator_name))
        if name_parts is None:
            raise ValueError(f"Rooftop generator name '{generator_name}' does not parse")
        renamed[indices] = get_rooftop_generator_name(replace(name_parts, tilt=str(int(tilts[indices]))))
    return renamed
