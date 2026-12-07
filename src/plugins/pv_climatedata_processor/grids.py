"""Where a strgrid2017 input bus attaches on the grid a run exports to."""

import logging
import os
from collections.abc import Collection
from pathlib import Path

import geopandas as gpd
import pandas as pd

from .paths import (
    GRID_ALIASES_FILE,
    grid_bus_table,
    grid_voronoi,
)

logger = logging.getLogger(__name__)


def read_grid_buses(grid_data_dir: str | Path, grid: str) -> set[str]:
    """Return the names of `grid`'s buses, from its bus table."""
    return set(pd.read_excel(grid_bus_table(grid_data_dir, grid))['NodeId'])


def attach_input_buses(
    input_buses: Collection[str], grid_data_dir: str | Path, grid: str,
    substation_shapefile: str | Path,
) -> dict[str, str]:
    """Return the bus of `grid` each strgrid2017 input bus attaches to.

    A bus of its own name, else the grid's alias table, else the bus whose
    bus voronoi holds its substation (README, Methods). An input bus none of these
    places is refused, and each one attached to another name is logged.
    """
    grid_buses = read_grid_buses(grid_data_dir, grid)
    placed = {bus: bus for bus in input_buses if bus in grid_buses}
    rule = {}

    aliases_file = os.path.join(grid_data_dir, grid, GRID_ALIASES_FILE)
    if len(placed) < len(input_buses) and os.path.isfile(aliases_file):
        aliases = pd.read_csv(aliases_file)
        aliases = dict(zip(aliases['bus_name'], aliases['node_id']))
        for input_bus in input_buses:
            if input_bus not in placed and aliases.get(input_bus) in grid_buses:
                placed[input_bus] = aliases[input_bus]
                rule[input_bus] = "the alias table"

    buses_left = [input_bus for input_bus in input_buses if input_bus not in placed]
    voronoi = grid_voronoi(grid_data_dir, grid)
    if buses_left and os.path.isfile(voronoi):
        substations = gpd.read_file(substation_shapefile)
        substations = substations[substations['BusName'].isin(buses_left)]
        points = gpd.GeoDataFrame(
            {'bus': substations['BusName'].values},
            geometry=gpd.points_from_xy(substations['X_Coord'], substations['Y_Coord']),
            crs=substations.crs,
        )
        bus_voronois = gpd.read_file(voronoi)[['node_id', 'geometry']]
        buses_in_voronois = gpd.sjoin(
            points.to_crs(bus_voronois.crs), bus_voronois, predicate='within'
        )
        for input_bus, bus in zip(
            buses_in_voronois['bus'], buses_in_voronois['node_id']
        ):
            if bus in grid_buses:
                placed[input_bus], rule[input_bus] = bus, "its substation's bus voronoi"

    unplaced = sorted(input_bus for input_bus in input_buses if input_bus not in placed)
    if unplaced:
        raise ValueError(
            f"{len(unplaced)} buses attach to no bus of {grid}: {unplaced[:10]}"
        )
    for input_bus in sorted(rule):
        logger.warning(
            "%s attaches to %s's bus %s, by %s",
            input_bus, grid, placed[input_bus], rule[input_bus],
        )
    return placed
