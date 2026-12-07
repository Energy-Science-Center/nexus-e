"""Rooftop PV: the installations a prior Nexus-e optimisation selected.

Read from NewUnits.xlsx, at the buses their generator names carry.
"""

import logging
import os

import pandas as pd
import xarray as xr

from ..definitions import (
    climate_column_for,
)
from ..paths import (
    DEFAULT_ROOFTOP_HISTORIC_REFERENCE,
)
from .profile import ByColumn, NameGrammar, TechnologyProfile
from .historic_reference_files import get_mean_yield

logger = logging.getLogger(__name__)

# CH_RES_PV_<bus name>_<tilt>_<azimuth>_<size class>, as in
# CH_RES_PV_CH_Aathal_220_35_180_1-10kW. The bus name is the part that may
# carry underscores.
ROOFTOP_GENERATOR_NAMES = NameGrammar(
    prefix='CH_RES_PV_',
    fields=('BusName', 'Tilt', 'Azimuth', 'PV Size Class'),
    open_field='BusName',
)

# Rooftop's built units, inside the input data folder.
NEW_UNITS_FILE = "NewUnits.xlsx"
# The columns read from it, and the value its Technology column gives rooftop.
NEW_UNITS_COLUMNS = ("GenName", "Technology", "Pmax")
NEW_UNITS_TECHNOLOGY = "PV-roof"


def get_units_by_generator_name(ds: xr.Dataset) -> dict[int, str]:
    """Return rooftop's units, {unit: bus}, read from each unit's generator name.

    'CH_RES_PV_CH_Aathal_220_0_0_1-10kW' is at CH_Aathal_220. A name the parser
    refuses is counted and left out, never keyed on an empty bus.
    """
    names = ds['name'].transpose('unit', ...).values
    units = {}
    for unit in range(ds.sizes['unit']):
        try:
            units[unit] = ROOFTOP_GENERATOR_NAMES.parse(
                str(names[unit].flat[0])
            )['BusName']
        except ValueError:
            continue
    skipped = ds.sizes['unit'] - len(units)
    if skipped:
        logger.warning(
            "%d of %d units carry no parseable %s name and were skipped",
            skipped, ds.sizes['unit'], ROOFTOP_GENERATOR_NAMES.prefix,
        )
    return units


def _get_rooftop_climate_weights(profile_column: str) -> dict[str, float]:
    """Return rooftop's climate weights: one climate variable, at weight 1.

    The column's own variable, except a flat roof, which reads the nearest
    climate tilt (`climate_column_for`).
    """
    return {climate_column_for(profile_column): 1.0}


def _read_rooftop_installations(
    input_data_path: str, historic_reference_path: str
) -> pd.DataFrame:
    """Return rooftop's installations: the `PV-roof` rows of `NewUnits.xlsx`.

    Bus, class, azimuth and tilt come from each generator name, and a name the
    parser refuses stops the read. The historic reference file is not read.
    """
    newunits_file = os.path.join(input_data_path, NEW_UNITS_FILE)
    if not os.path.exists(newunits_file):
        raise FileNotFoundError(
            f"Input workbook not found: {newunits_file}. The later stages "
            f"must not fall back on a previous run's aggregate."
        )

    new_units = pd.read_excel(newunits_file)
    logger.info("Loaded Excel: %s", os.path.basename(newunits_file))

    missing_columns = [c for c in NEW_UNITS_COLUMNS if c not in new_units.columns]
    if missing_columns:
        raise ValueError(
            f"{newunits_file} has no {missing_columns} column; "
            f"it has {list(new_units.columns)}"
        )
    new_units = new_units[new_units['Technology'] == NEW_UNITS_TECHNOLOGY].copy()

    # An empty cell reads as NaN, not as text. It is refused where the workbook
    # enters, so the parser only ever sees names.
    empty = new_units['GenName'].isna()
    if empty.any():
        # Excel numbers its rows from 1, after a header row.
        rows = (new_units.index[empty] + 2).tolist()
        raise ValueError(
            f"{int(empty.sum())} PV-roof rows of {newunits_file} have no "
            f"GenName, first Excel rows: {rows[:5]}"
        )

    parsed_rows = []
    malformed = []
    for gen_name in new_units['GenName']:
        try:
            parsed_rows.append(ROOFTOP_GENERATOR_NAMES.parse(gen_name))
        except ValueError as error:
            malformed.append(str(error))

    if malformed:
        raise ValueError(
            f"{len(malformed)} of {len(new_units)} generator names could not be "
            f"parsed: " + "; ".join(malformed[:5])
        )

    # The four parsed columns, in the order the export writes them.
    parsed_columns = ['BusName', 'PV Size Class', 'Azimuth', 'Tilt']
    new_units[parsed_columns] = pd.DataFrame(
        parsed_rows, columns=parsed_columns, index=new_units.index
    )

    # The built capacity in MW, under the name every technology's loader gives it.
    return new_units.rename(columns={'Pmax': 'P_built'})


def _get_rooftop_cost_key(size_class: str) -> str:
    """Return rooftop's cost key: the cost table has one row per size class."""
    return size_class


ROOFTOP = TechnologyProfile(
    key="rooftop",
    default_historic_reference=DEFAULT_ROOFTOP_HISTORIC_REFERENCE,
    required_dims=("unit", "time", "azimuth", "tilt", "size_class"),
    required_vars=("Wp", "name", "specificPower"),
    optional_vars=(),
    wp_dims=("unit", "azimuth", "tilt", "size_class"),
    get_unit_buses=get_units_by_generator_name,
    get_annual_yield=get_mean_yield,
    get_climate_weights=ByColumn(_get_rooftop_climate_weights),
    read_installations=_read_rooftop_installations,
    get_cost_key=_get_rooftop_cost_key,
    generator_names=ROOFTOP_GENERATOR_NAMES,
    # 'PV-roof' is what NewUnits.xlsx calls it in its Technology column.
    aliases=("roof", "rooftop-pv", "roof-pv", "pv-roof"),
)
