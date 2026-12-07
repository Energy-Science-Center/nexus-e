"""Units identified by their bus id in strgrid2017's substation shapefile.

Open-field's and agri's historic reference files identify their units so.
"""

from collections.abc import Callable
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import xarray as xr

from ..definitions import (
    ORIENTATION_DIMS,
    WATTS_PER_MEGAWATT,
)
from .profile import NameGrammar, TechnologyInputs
from .historic_reference_files import get_installed_orientations

VORONOI_BUS_ID_COLUMN = "# idIntBus"


def _read_buses_by_voronoi_id(shapefile: Path) -> dict[int, str]:
    """Return {`# idIntBus`: BusName} for every bus of a substation shapefile."""
    buses = gpd.read_file(shapefile, ignore_geometry=True)
    duplicated = sorted(
        buses.loc[buses[VORONOI_BUS_ID_COLUMN].duplicated(), VORONOI_BUS_ID_COLUMN]
    )
    if duplicated:
        raise ValueError(
            f"{shapefile} gives several buses the ids {duplicated}; a unit "
            f"would sit on whichever came last"
        )
    return dict(zip(buses[VORONOI_BUS_ID_COLUMN].astype(int), buses['BusName']))


def calculate_units_by_voronoi_id(
    ds: xr.Dataset, inputs: TechnologyInputs
) -> dict[int, str]:
    """Return {unit position: bus}, each `unit` coordinate a bus id of the shapefile.

    Keyed by position, as the steps select a unit with `isel`. An unknown bus id
    is refused, as every unit carries capacity.
    """
    nodes = _read_buses_by_voronoi_id(inputs.substation_shapefile)
    unit_ids = [int(unit) for unit in ds['unit'].values]
    unknown = [unit for unit in unit_ids if unit not in nodes]
    if unknown:
        raise ValueError(
            f"{len(unknown)} unit ids are not buses of "
            f"{inputs.substation_shapefile.name}: "
            f"{unknown[:10]}"
        )
    return {position: nodes[unit] for position, unit in enumerate(unit_ids)}



def read_installations_from_historic_reference(
    historic_reference_path: str,
    names: NameGrammar,
    class_of: Callable[[int, int], str],
    inputs: TechnologyInputs,
) -> pd.DataFrame:
    """Return each installed orientation of a historic reference as one installation.

    For a technology whose installations are the file's own `Wp`, in the file's
    order. `class_of(tilt, azimuth)` gives each its class, and `names` its name.
    """
    with xr.open_dataset(historic_reference_path) as ds:
        buses = calculate_units_by_voronoi_id(ds, inputs)
        wp = ds['Wp'].transpose(*ORIENTATION_DIMS)
        installed = get_installed_orientations(wp).transpose(*ORIENTATION_DIMS).values
        capacity = wp.values
        units, azimuths, tilts = (ds[dim].values for dim in ORIENTATION_DIMS)

    rows = []
    for u, a, t in zip(*np.nonzero(installed)):
        record = {
            'Unit': int(units[u]),
            'Azimuth': int(azimuths[a]),
            'Tilt': int(tilts[t]),
        }
        installation_class = class_of(record['Tilt'], record['Azimuth'])
        rows.append({
            'GenName': names.format({**record, 'PV Size Class': installation_class}),
            'BusName': buses[u],
            **record,
            'PV Size Class': installation_class,
            'P_built': float(capacity[u, a, t]) / WATTS_PER_MEGAWATT,
        })
    return pd.DataFrame(rows)
