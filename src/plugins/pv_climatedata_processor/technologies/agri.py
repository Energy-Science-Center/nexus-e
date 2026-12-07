"""Agri-PV: four types told apart by their geometry, T2 bifacial."""

import logging

import pandas as pd
import xarray as xr

from ..definitions import (
    ORIENTATION_DIMS,
    profile_column,
)
from .profile import (
    ByColumn,
    NameGrammar,
    TechnologyInputs,
    TechnologyProfile,
    UsingInputs,
)
from .historic_reference_files import get_mean_yield
from .voronoi_units import (
    calculate_units_by_voronoi_id,
    read_installations_from_historic_reference,
)

logger = logging.getLogger(__name__)

# Agri-PV's four types, each one geometry, by (tilt, azimuth). The historic
# reference carries only the geometry, so this is how an installation's type is
# known. T1 to T4 are the names every output uses.
AGRI_TYPES = {
    (25, 225): "T1",  # elevated fixed-tilt
    (90, 90): "T2",   # vertical bifacial
    (15, 225): "T3",  # overhead canopy
    (25, 180): "T4",  # grazing-compatible
}

# Each bifacial type's back side: the azimuth it faces and the share of the
# irradiance it converts (T2: a fence facing east, its back west). Each agri
# file states the same as `agri_T2_azimuth_back` and `agri_T2_back_side_factor`.
AGRI_BACK_SIDES = {"T2": (270, 0.85)}

# CH_RES_AgriPV_<type>_<unit>_<azimuth>_<tilt>, as in CH_RES_AgriPV_T2_4_90_90,
# the names pv_data_nc_to_csv_converter exports.
AGRI_GENERATOR_NAMES = NameGrammar(
    prefix='CH_RES_AgriPV_',
    fields=('PV Size Class', 'Unit', 'Azimuth', 'Tilt'),
    open_field='Unit',
)


def _get_agri_type(tilt: int, azimuth: int) -> str:
    """Return the agri type of an installation's geometry, or raise a ValueError.

    An installation of no known type has no cost row to price it by.
    """
    try:
        return AGRI_TYPES[(tilt, azimuth)]
    except KeyError:
        raise ValueError(
            f"no agri type is tilt {tilt}, azimuth {azimuth}; the types are "
            f"{ {t: g for g, t in AGRI_TYPES.items()} } as (tilt, azimuth)"
        ) from None


def _get_agri_climate_weights(column: str) -> dict[str, float]:
    """Return agri's climate weights: a column's own variable, and any back side.

    A bifacial type also reads its back side at the back-side factor: T2's
    `tilt-90_E` is `tilt-90_E + 0.85 tilt-90_W`.
    """
    weights = {column: 1.0}
    for (tilt, azimuth), agri_type_name in AGRI_TYPES.items():
        if (
            agri_type_name in AGRI_BACK_SIDES
            and column == profile_column(tilt, azimuth)
        ):
            back_azimuth, factor = AGRI_BACK_SIDES[agri_type_name]
            weights[profile_column(tilt, back_azimuth)] = factor
    return weights


def _check_agri_metadata(ds: xr.Dataset) -> None:
    """Refuse an agri historic reference that describes its types otherwise.

    The file states each type's geometry and T2's back side. A file that states
    nothing is read on the profile's word, and says so.
    """
    attrs = ds['power'].attrs if 'power' in ds.variables else {}
    stated = {k: v for k, v in attrs.items() if k.startswith('agri_')}
    if not stated:
        logger.info(
            "The agri historic reference states no types; reading them as %s",
            AGRI_TYPES,
        )
        return
    expected = {
        f"agri_{name}_azi_tilt": f"{azimuth}_{tilt}"
        for (tilt, azimuth), name in AGRI_TYPES.items()
    }
    for name, (back_azimuth, factor) in AGRI_BACK_SIDES.items():
        expected[f"agri_{name}_azimuth_back"] = back_azimuth
        expected[f"agri_{name}_back_side_factor"] = factor
    disagree = {
        key: (stated.get(key), value)
        for key, value in expected.items()
        if key not in stated
        or (
            float(stated[key]) != value if isinstance(value, float)
            else str(stated[key]) != str(value)
        )
    }
    if disagree:
        raise ValueError(
            f"the agri historic reference describes its types otherwise, as "
            f"{{key: (stated, assumed)}}: {disagree}"
        )


def _read_agri_installations(
    _input_data_path: str, historic_reference_path: str, inputs: TechnologyInputs
) -> pd.DataFrame:
    """Return agri's installations: each installed orientation of its file.

    Each one's type comes from its geometry. The step 04 input folder is not read.
    """
    return read_installations_from_historic_reference(
        historic_reference_path, AGRI_GENERATOR_NAMES, _get_agri_type, inputs
    )


def _get_agri_cost_key(agri_type_name: str) -> str:
    """Return agri's cost key: each type is its own row, PV-agri-T1 to PV-agri-T4."""
    if agri_type_name not in AGRI_TYPES.values():
        raise ValueError(
            f"agri's classes are its types {sorted(AGRI_TYPES.values())}; got "
            f"{agri_type_name!r}"
        )
    return f"PV-agri-{agri_type_name}"


AGRI = TechnologyProfile(
    key="agri",
    # Delivered outside the module, under any name, so it is always declared.
    default_historic_reference=None,
    required_dims=("unit", "time", "azimuth", "tilt"),
    required_vars=("Wp", "specificPower"),
    optional_vars=(),
    wp_dims=ORIENTATION_DIMS,
    # Built on the same grid as open-field: its units are bus ids.
    get_unit_buses=UsingInputs(calculate_units_by_voronoi_id),
    # One bias factor for all four types, from the one file.
    get_annual_yield=get_mean_yield,
    # Every tilt and azimuth of the four types is a variable of the climate file.
    # T2's is read with its back side.
    get_climate_weights=ByColumn(_get_agri_climate_weights),
    read_installations=UsingInputs(_read_agri_installations),
    get_cost_key=_get_agri_cost_key,
    generator_names=AGRI_GENERATOR_NAMES,
    aliases=("agri-pv", "agripv", "pv-agri", "agrivoltaic", "agrivoltaics"),
    check_metadata=_check_agri_metadata,
)
