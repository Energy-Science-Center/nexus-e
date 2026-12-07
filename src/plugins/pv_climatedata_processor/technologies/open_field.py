"""Open-field PV: each installed orientation of its historic reference, one class."""

import pandas as pd

from ..definitions import (
    ORIENTATION_DIMS,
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

# CH_RES_PV-open_<unit>_<azimuth>_<tilt>, as pv_data_nc_to_csv_converter
# exports them. The name carries no bus, so step 04 reads it from the record.
OPEN_FIELD_GENERATOR_NAMES = NameGrammar(
    prefix='CH_RES_PV-open_',
    fields=('Unit', 'Azimuth', 'Tilt'),
    open_field='Unit',
)

# Open-field has one class, so a bus's open-field capacity is one gen.
OPEN_FIELD_CLASS = "open"


def _get_own_climate_column(profile_column: str) -> dict[str, float]:
    """Return the column's own climate variable, at weight 1.

    The climate weights of a technology whose every tilt the climate file has.
    """
    return {profile_column: 1.0}


def _read_open_field_installations(
    _input_data_path: str, historic_reference_path: str, inputs: TechnologyInputs
) -> pd.DataFrame:
    """Return open-field's installations: each installed orientation of its file.

    The step 04 input folder is not read.
    """
    return read_installations_from_historic_reference(
        historic_reference_path, OPEN_FIELD_GENERATOR_NAMES,
        lambda tilt, azimuth: OPEN_FIELD_CLASS, inputs,
    )


def _get_open_field_cost_key(installation_class: str) -> str:
    """Return open-field's cost key: its one class is the PV_Openfield row."""
    if installation_class != OPEN_FIELD_CLASS:
        raise ValueError(
            f"open-field has one class, {OPEN_FIELD_CLASS!r}; got "
            f"{installation_class!r}"
        )
    return "PV_Openfield"


OPEN_FIELD = TechnologyProfile(
    key="openfield",
    # Delivered outside the module, under any name, so it is always declared.
    default_historic_reference=None,
    required_dims=("unit", "time", "azimuth", "tilt"),
    required_vars=("Wp", "specificPower"),
    optional_vars=(),
    wp_dims=ORIENTATION_DIMS,
    get_unit_buses=UsingInputs(calculate_units_by_voronoi_id),
    # Rooftop's rule: the unweighted mean over installed orientations.
    get_annual_yield=get_mean_yield,
    # Tilt 45 at five azimuths, each one a variable of the climate file.
    get_climate_weights=ByColumn(_get_own_climate_column),
    read_installations=UsingInputs(_read_open_field_installations),
    get_cost_key=_get_open_field_cost_key,
    generator_names=OPEN_FIELD_GENERATOR_NAMES,
    # 'PV-open' is the Technology the open-field generators were exported with.
    aliases=("open-field", "open-field-pv", "openfield-pv", "pv-open"),
)
