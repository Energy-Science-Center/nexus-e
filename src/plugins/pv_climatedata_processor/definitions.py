"""Constants and naming rules that several modules of this package share.

Sections: time and calendar, model years and run choices, orientations and
profile columns, the exported table schema, and units. Paths are in
`paths.py`. Terms as in the README (Terms). Imports no other module of this
package.
"""

import re

import pandas as pd

# ---------------------------------------------------------------------------
# Time and calendar
# ---------------------------------------------------------------------------

# The year of every historic reference file. The hourly profiles keep the
# historic reference's hours, so they are dated in this year.
REFERENCE_YEAR = 2016

# The climate series' time step, in hours. Each value is a power that holds
# for this many hours, so the sum of the values times this is an energy.
CLIMATE_TIMESTEP_HOURS = 3

# A climate block is labelled at its centre (01:30 for 00:00 to 03:00). A
# historic block resampled with label='left' is moved by this to match.
BLOCK_CENTRE_SHIFT = pd.Timedelta(hours=CLIMATE_TIMESTEP_HOURS / 2)

# The start of each hour of a block, relative to the block's centre label: a
# block centred at 01:30 holds 00:00, 01:00 and 02:00, at -90, -30 and +30 minutes.
HOURLY_OFFSETS_MINUTES = [
    60 * hour - 30 * CLIMATE_TIMESTEP_HOURS for hour in range(CLIMATE_TIMESTEP_HOURS)
]

# Every exported year has 365 days, so day N of one year lines up with day N
# of another. 29 February of a leap year is dropped.
HOURS_PER_YEAR = 8760

# October to March: the months a winter share is taken over.
WINTER_MONTHS = (10, 11, 12, 1, 2, 3)


def calibration_slice(calibration_years: tuple[int, int]) -> slice:
    """Return the time slice of the calibration years, (first, last), both included."""
    first, last = calibration_years
    return slice(str(first), str(last))

# ---------------------------------------------------------------------------
# Model years and run choices
# ---------------------------------------------------------------------------

# The years Nexus-e models, in order. A climate scenario's source years are
# listed in this order, and the investment costs are priced for these years.
MODEL_YEARS = (2020, 2030, 2040, 2050)

# Default of `Config.years`. The export of exactly these years goes into the
# folder 'allyears'.
DEFAULT_TARGET_YEARS = (2030, 2040, 2050)

# Default of `Config.climate_source_years`: for each climate scenario, the
# year of the climate file that stands for each model year, in the order of
# MODEL_YEARS. Example: RCP26 uses 2039 for 2040. Valid for the CNRM-ALADIN63
# climate file.
DEFAULT_CLIMATE_SOURCE_YEARS = {
    "RCP26": [2018, 2030, 2039, 2052],
    "RCP45": [2018, 2029, 2039, 2051],
    "RCP85": [2018, 2032, 2039, 2051],
}

# The optimisation result folders of the input data that steps 04 and 05 can
# read, and the default of `Config.pv_optimization_folder`.
PV_OPTIMIZATION_FOLDERS = ("ewopt", "winteropt")
DEFAULT_PV_OPTIMIZATION_FOLDER = "winteropt"

# Default of `Config.data_source_scenario`: the Nexus-e run whose
# NewUnits.xlsx rooftop reads.
DEFAULT_DATA_SOURCE_SCENARIO = "2009"

# The price variants of the investment-cost table. A run is priced by the one
# the playlist chooses.
PRICE_VARIANTS = ("Low", "Reference", "High")
DEFAULT_PRICE_VARIANT = "Reference"

# Default of `Config.grid`: the grid rooftop's historic reference file and
# NewUnits.xlsx are built on.
DEFAULT_GRID = "strgrid2017"

# ---------------------------------------------------------------------------
# Orientations and profile columns
# ---------------------------------------------------------------------------

# The axes of a historic reference file that identify one installed
# orientation. Any other axis of `Wp`, such as rooftop's size_class, only
# splits that orientation's capacity.
ORIENTATION_DIMS = ("unit", "azimuth", "tilt")

# The compass label of each azimuth the profile columns use.
AZIMUTH_MAP = {0: 'N', 90: 'E', 135: 'SE', 180: 'S', 225: 'SW', 270: 'W'}

# The climate file has no tilt 0, so a flat roof's climate is read from tilt
# 3. Only the climate side changes: the profile column stays tilt 0's.
CLIMATE_TILT_SUBSTITUTIONS = {0: 3}

# A profile column's name, as in "tilt-35_S": the tilt in degrees and the
# compass label. Every step names columns with `profile_column` and reads
# them back with the pattern.
PROFILE_COLUMN_FORMAT = "tilt-{tilt}_{label}"
PROFILE_COLUMN_PATTERN = re.compile(r"tilt-(\d+)_([A-Z]+)")

# Each bus's installed orientations and the climate weights of each:
# {bus: {profile column: {climate variable: weight}}}.
InstalledColumns = dict[str, dict[str, dict[str, float]]]


def azimuth_label(azimuth: float) -> str:
    """Return the compass label of `azimuth` (degrees), as in `AZIMUTH_MAP`.

    Raises:
        KeyError: if `AZIMUTH_MAP` has no label for the azimuth. A column
            named after the number instead would be one no step reads.
    """
    key = int(azimuth)
    try:
        return AZIMUTH_MAP[key]
    except KeyError:
        raise KeyError(
            f"Azimuth {key} has no compass label; AZIMUTH_MAP covers "
            f"{sorted(AZIMUTH_MAP)}. Naming a column after the number instead "
            f"would name a variable no other step writes."
        ) from None


def profile_column(tilt: int, azimuth: int) -> str:
    """Return the profile column of a tilt and an azimuth in degrees ("tilt-35_S")."""
    return PROFILE_COLUMN_FORMAT.format(tilt=int(tilt), label=azimuth_label(azimuth))


def climate_column_for(profile_column: str) -> str:
    """Return the climate variable a rooftop profile column is read from.

    `tilt-0_S` is read from `tilt-3_S` (`CLIMATE_TILT_SUBSTITUTIONS`). Every other
    column is read from the climate variable of its own name.
    """
    match = PROFILE_COLUMN_PATTERN.fullmatch(profile_column)
    if match is None:
        raise ValueError(
            f"{profile_column!r} is not a profile column name; expected "
            f"'tilt-<degrees>_<compass label>', as in 'tilt-35_S'"
        )
    tilt = int(match.group(1))
    tilt = CLIMATE_TILT_SUBSTITUTIONS.get(tilt, tilt)
    return PROFILE_COLUMN_FORMAT.format(tilt=tilt, label=match.group(2))


# ---------------------------------------------------------------------------
# The exported table schema
# ---------------------------------------------------------------------------

# Step 04 writes the gens table and the profiles table, and step 05 reads
# them back. Both follow the DB column names `upload_res_data` reads directly.

GEN_CAPACITY_COLUMN = "Pmax"

# The generator's id; must be unique across the export (`check_gen_num_unique`).
GEN_NUMBER_COLUMN = "GenNum"

# The year the generator enters the optimisation. Its capacity and costs are
# those of this year.
GEN_START_YEAR_COLUMN = "StartYr"

# The generator's name in each table. A profile belongs to the generator with
# the same name and year.
GEN_NAME_COLUMN = "GenName"
PROFILE_NAME_COLUMN = "name"

# The profile's year, and its annual total, which step 05 checks against the
# 8760 hourly columns.
PROFILE_YEAR_COLUMN = "year"
PROFILE_SUM_COLUMN = "SUM"

# ---------------------------------------------------------------------------
# Units
# ---------------------------------------------------------------------------

WATTS_PER_MEGAWATT = 1e6
WATTS_PER_KILOWATT = 1e3
KW_PER_MW = 1000
MWH_PER_TWH = 1e6
METRES_PER_KILOMETRE = 1000
