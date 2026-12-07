"""
Aggregate the PV-roof generators of a NewUnits result per bus and size class.

NewUnits names may hold the combined 100-1000kW size class and, for a generator_number_reduction run,
merged tilts (generator_reduction.py); each name is expanded to the rooftop NetCDF entries behind it.
"""
import logging
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

from src.plugins.pv_data_nc_to_csv_converter.constants import (
    COMBINED_SIZE_CLASS,
    COMBINED_SIZE_CLASSES,
    ROOFTOP_NAME_PREFIX,
    ROOFTOP_SUB_TYPE,
    TILT_MERGES,
    W_PER_MW,
)
from src.plugins.pv_data_nc_to_csv_converter.gens import PvGenerator
from src.plugins.pv_data_nc_to_csv_converter.rooftop import (
    RooftopGeneratorName,
    get_rooftop_generator_name,
    parse_rooftop_generator_name,
)

# Maps a merged NewUnits tilt to the NC tilts merged into it; any other tilt stands for itself.
TILT_EXPAND = {
    str(merged): [str(tilt) for tilt, target in TILT_MERGES.items() if target == merged]
    for merged in set(TILT_MERGES.values())
}
# Tilts that generator_number_reduction merges into another tilt, so its NewUnits never holds them.
MERGED_AWAY_TILTS = {str(tilt) for tilt, merged in TILT_MERGES.items() if tilt != merged}


@dataclass
class AggregationGroup:
    """The NewUnits PV-roof generators of one bus and size class, aggregated into one generator."""
    bus_name: str
    size_class: str
    new_units_names: list[str] = field(default_factory=list)
    capacity_mw: float = 0.0

    @property
    def aggregated_name(self) -> str:
        """Return CH_RES_PV_<bus>_<size class>; tilt and orientation are aggregated away."""
        return f"{ROOFTOP_NAME_PREFIX}_{self.bus_name}_{self.size_class}"


def read_aggregation_groups(new_units_file: Path) -> list[AggregationGroup]:
    """Return the NewUnits PV-roof generators grouped per bus and size class, sorted by both.

    Raises for a PV-roof name that does not parse.
    """
    logging.info(f"Loading NewUnits: {new_units_file}")
    new_units = pd.read_excel(new_units_file, index_col=0)
    pv_roof = new_units[new_units['Technology'] == ROOFTOP_SUB_TYPE]
    logging.info(f"  {len(pv_roof)} PV-roof generators, {pv_roof['Pmax'].sum():.2f} MW")

    groups = {}
    unparsed_names = []
    for generator_name, capacity_mw in zip(pv_roof['GenName'].astype(str), pv_roof['Pmax']):
        name_parts = parse_rooftop_generator_name(generator_name)
        if name_parts is None:
            unparsed_names.append(generator_name)
            continue
        key = (name_parts.bus_name, name_parts.size_class)
        group = groups.setdefault(key, AggregationGroup(*key))
        group.new_units_names.append(generator_name)
        group.capacity_mw += float(capacity_mw)
    if unparsed_names:
        raise ValueError(f"PV-roof names in NewUnits that do not parse: {', '.join(unparsed_names)}")
    return [groups[key] for key in sorted(groups)]


def get_aggregated_generators(groups: list[AggregationGroup], rooftop_dataset: xr.Dataset,
                              generator_number_reduction: bool) -> list[PvGenerator]:
    """Return one generator per group with its NewUnits capacity and the summed profile of its NetCDF entries.

    generator_number_reduction: NewUnits comes from a run with merged tilts. The summed profile is scaled to
    the NewUnits capacity. Raises if a group has no NetCDF entry with capacity.
    """
    nc_name_index = _get_name_index(rooftop_dataset)
    generators = []
    for group in groups:
        # Capacity comes from NewUnits (the optimisation result), not from the NC Wp values.
        capacity_w = group.capacity_mw * W_PER_MW
        summed_power_w, summed_capacity_w = _sum_group_power(group, rooftop_dataset, nc_name_index,
                                                             generator_number_reduction)
        if summed_capacity_w == 0:
            raise ValueError(f"{group.aggregated_name}: {group.capacity_mw:,.3f} MW in NewUnits "
                             "but no NetCDF entry with capacity")
        generators.append(PvGenerator(
            name=group.aggregated_name, bus_name=group.bus_name, capacity_w=capacity_w,
            hourly_energy_wh=summed_power_w * (capacity_w / summed_capacity_w), cost_key=group.size_class,
            sub_type=ROOFTOP_SUB_TYPE,
        ))
    return generators


def _get_name_index(rooftop_dataset: xr.Dataset) -> dict[str, tuple[int, int, int, int]]:
    """Return generator name -> (unit, azimuth, tilt, size class) indices of a rooftop dataset."""
    names = rooftop_dataset['name'].transpose('unit', 'azimuth', 'tilt', 'size_class').values
    return {str(names[indices]): indices for indices in np.ndindex(names.shape)}


def _sum_group_power(group: AggregationGroup, rooftop_dataset: xr.Dataset,
                     nc_name_index: dict[str, tuple[int, int, int, int]],
                     generator_number_reduction: bool) -> tuple[np.ndarray, float]:
    """Return the summed hourly power (W) and Wp of the NC entries behind a group's NewUnits names.

    Each name is expanded to its NC tilts and size classes; entries without capacity are skipped.
    """
    capacity_w = rooftop_dataset['Wp'].transpose('unit', 'azimuth', 'tilt', 'size_class').values
    specific_power = rooftop_dataset['specificPower'].transpose('unit', 'azimuth', 'tilt', 'time').values
    summed_power_w = np.zeros(rooftop_dataset.sizes['time'], dtype=np.float64)
    summed_capacity_w = 0.0
    for new_units_name in group.new_units_names:
        name_parts = parse_rooftop_generator_name(new_units_name)
        is_combined = name_parts.size_class == COMBINED_SIZE_CLASS
        nc_size_classes = COMBINED_SIZE_CLASSES if is_combined else [name_parts.size_class]
        for nc_tilt in _get_nc_tilts(new_units_name, name_parts.tilt, generator_number_reduction):
            for nc_size_class in nc_size_classes:
                nc_name = get_rooftop_generator_name(RooftopGeneratorName(
                    group.bus_name, nc_tilt, name_parts.orientation, nc_size_class))
                indices = nc_name_index.get(nc_name)
                if indices is None:
                    raise ValueError(f"{nc_name} (from NewUnits {new_units_name}) is not in the NetCDF")
                entry_capacity_w = float(capacity_w[indices])
                # No capacity adds no power, and its yield may be NaN.
                if entry_capacity_w <= 0:
                    continue
                # specificPower (W/Wp) is shared by the size classes of an orientation, so
                # multiplying by this size class's Wp avoids double counting.
                summed_power_w += specific_power[indices[:3]].astype(np.float64) * entry_capacity_w
                summed_capacity_w += entry_capacity_w
    return summed_power_w, summed_capacity_w


def _get_nc_tilts(new_units_name: str, tilt: str, generator_number_reduction: bool) -> list[str]:
    """Return the NC tilts behind a NewUnits tilt: the tilts merged into it for a generator_number_reduction run.

    Raises for a tilt that generator_number_reduction merges away, as NewUnits then comes from a full run.
    """
    if not generator_number_reduction:
        return [tilt]
    if tilt in MERGED_AWAY_TILTS:
        raise ValueError(f"NewUnits {new_units_name} has tilt {tilt}, which generator_number_reduction merges "
                         "away; set generator_number_reduction = false for NewUnits of a full run")
    return TILT_EXPAND.get(tilt, [tilt])
