"""
Rooftop PV rules: generator names, the fill of orientations without data and the generators of each orientation.
"""
from dataclasses import dataclass

import numpy as np
import xarray as xr

from src.plugins.pv_data_nc_to_csv_converter.constants import (
    COMBINED_SIZE_CLASS,
    COMBINED_SIZE_CLASSES,
    ROOFTOP_NAME_PREFIX,
    ROOFTOP_SUB_TYPE,
)
from src.plugins.pv_data_nc_to_csv_converter.gens import PvGenerator

ORIENTATION_DIMS = ('unit', 'azimuth', 'tilt', 'time')


@dataclass(frozen=True)
class RooftopGeneratorName:
    """The parts of a rooftop generator name; tilt and orientation in degrees, as text."""
    bus_name: str
    tilt: str
    orientation: str
    size_class: str


def get_rooftop_generator_name(name_parts: RooftopGeneratorName) -> str:
    """Return the rooftop generator name CH_RES_PV_<bus>_<tilt>_<orientation>_<size class>."""
    return '_'.join([ROOFTOP_NAME_PREFIX, name_parts.bus_name, name_parts.tilt, name_parts.orientation,
                     name_parts.size_class])


def parse_rooftop_generator_name(generator_name: str) -> RooftopGeneratorName | None:
    """Return the parts of a rooftop generator name, or None if it has another form.

    The bus name may itself contain underscores, so the name is read from the end.
    """
    parts = generator_name.split('_')
    prefix_parts = ROOFTOP_NAME_PREFIX.split('_')
    # prefix + at least 1 bus part + tilt, orientation and size class
    if len(parts) < len(prefix_parts) + 4 or parts[:len(prefix_parts)] != prefix_parts:
        return None
    return RooftopGeneratorName(
        bus_name='_'.join(parts[len(prefix_parts):-3]), tilt=parts[-3], orientation=parts[-2], size_class=parts[-1]
    )


def fill_missing_orientations(rooftop_dataset: xr.Dataset) -> tuple[xr.Dataset, list[str]]:
    """Return a copy of a rooftop dataset where installed orientations without data in any hour are filled.

    Such an orientation gets the hourly yield (W/Wp) of the nearest installed tilt with complete data at
    the same unit and azimuth, the lower tilt on a tie, times its own Wp. Also returns one description per
    filled orientation. Raises if an installed orientation misses only some hours or has no such tilt.
    """
    capacity_w = rooftop_dataset['Wp'].sum(dim='size_class').transpose(*ORIENTATION_DIMS[:3]).values
    power = rooftop_dataset['power'].transpose(*ORIENTATION_DIMS).values.copy()
    specific_power = rooftop_dataset['specificPower'].transpose(*ORIENTATION_DIMS).values.copy()
    tilts = rooftop_dataset['tilt'].values

    n_hours = power.shape[-1]
    missing_hours = np.isnan(power).sum(axis=-1)
    installed = capacity_w > 0
    complete = installed & (missing_hours == 0)

    def describe_orientation(unit_idx: int, az_idx: int, tilt_idx: int) -> str:
        """Return "unit <id>, azimuth <degrees>, tilt <degrees>" for the indices of an orientation."""
        return (f"unit {rooftop_dataset['unit'].values[unit_idx]}, "
                f"azimuth {rooftop_dataset['azimuth'].values[az_idx]}, tilt {tilts[tilt_idx]}")

    partly_missing = np.argwhere(installed & (missing_hours > 0) & (missing_hours < n_hours))
    if len(partly_missing):
        raise ValueError(
            "Orientations with some hours missing: " + "; ".join(describe_orientation(*idx) for idx in partly_missing)
        )

    filled_orientations = []
    for unit_idx, az_idx, tilt_idx in np.argwhere(installed & (missing_hours == n_hours)):
        candidates = np.flatnonzero(complete[unit_idx, az_idx])
        if len(candidates) == 0:
            raise ValueError(
                f"No installed tilt with complete data to fill {describe_orientation(unit_idx, az_idx, tilt_idx)}")
        nearest_tilt_idx = min(candidates, key=lambda candidate_idx: (abs(tilts[candidate_idx] - tilts[tilt_idx]),
                                                                    tilts[candidate_idx]))
        hourly_yield = power[unit_idx, az_idx, nearest_tilt_idx] / capacity_w[unit_idx, az_idx, nearest_tilt_idx]
        power[unit_idx, az_idx, tilt_idx] = hourly_yield * capacity_w[unit_idx, az_idx, tilt_idx]
        specific_power[unit_idx, az_idx, tilt_idx] = hourly_yield
        filled_orientations.append(
            f"{describe_orientation(unit_idx, az_idx, tilt_idx)} from tilt {tilts[nearest_tilt_idx]}")

    filled = rooftop_dataset.assign(
        power=rooftop_dataset['power'].transpose(*ORIENTATION_DIMS).copy(data=power)
        .transpose(*rooftop_dataset['power'].dims),
        specificPower=rooftop_dataset['specificPower'].transpose(*ORIENTATION_DIMS).copy(data=specific_power)
        .transpose(*rooftop_dataset['specificPower'].dims),
    )
    return filled, filled_orientations


def get_rooftop_generators(rooftop_dataset: xr.Dataset) -> list[PvGenerator]:
    """Return a generator for each size class with capacity of each installed orientation.

    An orientation's hourly power is split over its size classes by capacity. COMBINED_SIZE_CLASSES
    form one generator of size class COMBINED_SIZE_CLASS.
    """
    capacity_w = rooftop_dataset['Wp'].transpose('unit', 'azimuth', 'tilt', 'size_class').values
    power_w = rooftop_dataset['power'].transpose(*ORIENTATION_DIMS).values
    names = rooftop_dataset['name'].transpose('unit', 'azimuth', 'tilt', 'size_class').values
    size_classes = [str(size_class) for size_class in rooftop_dataset['size_class'].values]
    generators = []
    for orientation in np.argwhere(capacity_w.sum(axis=-1) > 0):
        orientation = tuple(orientation)
        generators += _get_orientation_generators(capacity_w[orientation], power_w[orientation],
                                                  names[orientation], size_classes)
    return generators


def _get_orientation_generators(capacity_w: np.ndarray, power_w: np.ndarray, names: np.ndarray,
                                size_classes: list[str]) -> list[PvGenerator]:
    """Return the generators of one orientation from its Wp and name per size class and its hourly power."""
    total_capacity_w = capacity_w.sum()
    generators = []
    combined_capacity_w = 0.0
    combined_energy_wh = None
    combined_name_parts = None
    for size_class, size_class_capacity_w, generator_name in zip(size_classes, capacity_w, names):
        name_parts = parse_rooftop_generator_name(str(generator_name))
        if name_parts is None:
            raise ValueError(f"Rooftop generator name '{generator_name}' does not parse")
        hourly_energy_wh = power_w * (size_class_capacity_w / total_capacity_w)
        if size_class in COMBINED_SIZE_CLASSES:
            combined_capacity_w += float(size_class_capacity_w)
            combined_energy_wh = (hourly_energy_wh if combined_energy_wh is None
                                  else combined_energy_wh + hourly_energy_wh)
            combined_name_parts = combined_name_parts or name_parts
        elif size_class_capacity_w > 0:
            generators.append(_get_rooftop_generator(name_parts, float(size_class_capacity_w), hourly_energy_wh))
    if combined_capacity_w > 0:
        combined_name = RooftopGeneratorName(combined_name_parts.bus_name, combined_name_parts.tilt,
                                             combined_name_parts.orientation, COMBINED_SIZE_CLASS)
        generators.append(_get_rooftop_generator(combined_name, combined_capacity_w, combined_energy_wh))
    return generators


def _get_rooftop_generator(name_parts: RooftopGeneratorName, capacity_w: float,
                           hourly_energy_wh: np.ndarray) -> PvGenerator:
    """Return the rooftop generator of a name; its size class is its investment-cost row."""
    return PvGenerator(
        name=get_rooftop_generator_name(name_parts), bus_name=name_parts.bus_name, capacity_w=capacity_w,
        hourly_energy_wh=hourly_energy_wh, cost_key=name_parts.size_class, sub_type=ROOFTOP_SUB_TYPE,
    )
