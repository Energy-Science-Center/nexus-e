"""Where the module reads its inputs and writes its outputs.

Every folder and file name that one step writes and another step reads is
built here, so two steps cannot disagree on a path. Terms as in the README
(Terms).

The output tree, under `Config.path_output` (default: `output/` in this
folder). `<run>` is the run folder, `<technology>/<historic reference file
name>`. `<bus>.nc` is one file per bus.

    output/
      01_substation_data/<climate scenario>/<bus>.nc       step 01: climate series
      temp_processing/<run>/<climate scenario>/            step 02: scratch space,
        filtered/<bus>.nc                                    deleted after each
        scaled/<bus>.nc                                      climate scenario
      02_filter_and_scale/<run>/<climate scenario>/        step 02
        winter_shares.csv
        climate_year_<target year>/<bus>.nc                  climate years
      03_temporal_downscaling/<run>/<climate scenario>/    step 03
        artificial_<target year>/<bus>.nc                    hourly profiles
      diagnostics/<grid>/<run>/<climate scenario>/         step 04: workbooks for
                                                             people, nothing reads them
      final_results/<grid>/<run>/<climate scenario>/<years>/<pv optimization folder>/
                                                           step 04: the export,
        [ZENGARDEN/]                                         read by step 05
"""

import os
from pathlib import Path

from .definitions import DEFAULT_TARGET_YEARS

# The module's own folder. Relative paths in the playlist are resolved against
# it, not against the folder the process was started in.
MODULE_DIR = Path(__file__).parent

# ---------------------------------------------------------------------------
# Inputs
# ---------------------------------------------------------------------------

# The input folders inside the module folder, used when the playlist names no
# other folder.
CLIMATE_DATA_DIR = "pv_climate_data"
GIS_DATA_DIR = "gis_data"
GRID_DATA_DIR = "grid_data"
HISTORIC_PV_DATA_DIR = "historic_pv_data"
CONFIGURATION_DATA_DIR = "configuration_data"
# Rooftop's NewUnits.xlsx, one per data source scenario and optimisation
# result folder: `<INPUT_DATA_DIR>/<data source scenario>/<optimisation folder>/`.
INPUT_DATA_DIR = "nexus_run_highresolution_dataset"

DEFAULT_GRID_DATA_DIR = MODULE_DIR / GRID_DATA_DIR

# The substation shapefile: every strgrid2017 bus's substation and bus voronoi.
# Default of `Config.path_gis_data`.
DEFAULT_SUBSTATION_SHAPEFILE = MODULE_DIR / GIS_DATA_DIR / "Voronoi_2050_revised_clipped.shp"

# Rooftop's historic reference file, relative to the module folder. Read when
# the playlist names none.
DEFAULT_ROOFTOP_HISTORIC_REFERENCE = f"{HISTORIC_PV_DATA_DIR}/2016_flat_ew_optimized.nc"

# The climate file's name inside `Config.path_climate_data`. `{scenario}` is
# replaced by the lower-case climate scenario, and `Config` requires it.
CLIMATE_FILE_SCENARIO_FIELD = "{scenario}"
DEFAULT_CLIMATE_FILE_TEMPLATE = (
    "pv_CNRM-ALADIN63_CNRM-CERFACS-CNRM-CM5_r1i1p1_"
    "{scenario}_all_tilts_azimuths.nc"
)

# A grid may carry this file, which renames input buses to its buses (README,
# Methods, Grids).
GRID_ALIASES_FILE = "bus_name_mapping.csv"


def grid_bus_table(grid_data_dir: str | Path, grid: str) -> str:
    """Return the path of `grid`'s bus table inside `grid_data_dir`."""
    return os.path.join(grid_data_dir, grid, f"nodeCodes_{grid}.xlsx")


def grid_voronoi(grid_data_dir: str | Path, grid: str) -> str:
    """Return the path of the shapefile with `grid`'s bus voronois."""
    return os.path.join(grid_data_dir, grid, f"voronoi_{grid}.shp")


# ---------------------------------------------------------------------------
# Outputs
# ---------------------------------------------------------------------------

OUTPUT_DIR = "output"
DEFAULT_OUTPUT_DIR = MODULE_DIR / OUTPUT_DIR

# One folder per stage, directly under the output root.
SUBSTATION_DATA_DIR = "01_substation_data"
FILTER_AND_SCALE_DIR = "02_filter_and_scale"
TEMPORAL_DOWNSCALING_DIR = "03_temporal_downscaling"
TEMP_PROCESSING_DIR = "temp_processing"
DIAGNOSTICS_DIR = "diagnostics"
FINAL_RESULTS_DIR = "final_results"

# Step 02's scratch folders: first the filtered series, then the
# bias-corrected ones.
FILTERED_DIR = "filtered"
SCALED_DIR = "scaled"

# One folder per target year: `<prefix><target year>`.
CLIMATE_YEAR_DIR_PREFIX = "climate_year_"
HOURLY_PROFILES_DIR_PREFIX = "artificial_"

# The ZenGarden export's folder inside the export folder.
ZENGARDEN_SUBDIR = "ZENGARDEN"

# Every per-bus file of steps 01 to 03 is `<bus><BUS_FILE_SUFFIX>`.
BUS_FILE_SUFFIX = ".nc"


def run_folder(technology_key: str, historic_reference_path: str) -> str:
    """Return the run folder, `<technology key>/<historic reference file name>`.

    The file name is taken without its extension. Two historic reference files
    of one technology (agri_pv.nc, agri_scenario2.nc) so get separate outputs.
    """
    return os.path.join(technology_key, Path(historic_reference_path).stem)


def bus_file(folder: str, bus: str) -> str:
    """Return the path of `bus`'s file inside `folder`."""
    return os.path.join(folder, f"{bus}{BUS_FILE_SUFFIX}")


def bus_climate_dir(output_root: str, climate_scenario: str) -> str:
    """Return the folder of step 01's climate series, one file per bus."""
    return os.path.join(output_root, SUBSTATION_DATA_DIR, climate_scenario)


def temp_processing_dir(output_root: str, run: str, climate_scenario: str) -> str:
    """Return step 02's scratch folder for one run and climate scenario."""
    return os.path.join(output_root, TEMP_PROCESSING_DIR, run, climate_scenario)


def filter_and_scale_dir(output_root: str, run: str, climate_scenario: str) -> str:
    """Return step 02's output folder: the climate years and winter shares."""
    return os.path.join(output_root, FILTER_AND_SCALE_DIR, run, climate_scenario)


def climate_year_folder(target_year: int) -> str:
    """Return the name of the folder holding one target year's climate year."""
    return f"{CLIMATE_YEAR_DIR_PREFIX}{target_year}"


def climate_year_dir(
    output_root: str, run: str, climate_scenario: str, target_year: int
) -> str:
    """Return the folder step 02 writes one target year's climate year to."""
    return os.path.join(
        filter_and_scale_dir(output_root, run, climate_scenario),
        climate_year_folder(target_year),
    )


def hourly_profiles_dir(
    output_root: str, run: str, climate_scenario: str, target_year: int
) -> str:
    """Return the folder step 03 writes one target year's hourly profiles to."""
    return os.path.join(
        output_root, TEMPORAL_DOWNSCALING_DIR, run, climate_scenario,
        f"{HOURLY_PROFILES_DIR_PREFIX}{target_year}",
    )


def diagnostics_dir(output_root: str, grid: str, run: str, climate_scenario: str) -> str:
    """Return the folder of step 04's diagnostic workbooks."""
    return os.path.join(output_root, DIAGNOSTICS_DIR, grid, run, climate_scenario)


def _target_years_folder(target_years: list[int]) -> str:
    """Return the export folder's name for the target years it covers.

    `DEFAULT_TARGET_YEARS` give 'allyears', a single year gives that year, and
    any other set gives the sorted years joined by hyphens.
    """
    if not target_years:
        # os.path.join drops an empty part, which would put the export one
        # folder higher, where the next run reads it as a sibling.
        raise ValueError("target_years is empty, so the export has no folder name")

    if sorted(target_years) == list(DEFAULT_TARGET_YEARS):
        return 'allyears'
    if len(target_years) == 1:
        return str(target_years[0])
    return '-'.join(str(year) for year in sorted(target_years))


def export_output_dir(
    output_root: str,
    grid: str,
    run: str,
    climate_scenario: str,
    target_years: list[int],
    pv_optimization_folder: str,
    export_to_zengarden: bool = False,
) -> str:
    """Return the folder step 04 exports to and step 05 validates.

    `final_results/<grid>/<run>/<climate scenario>/<years>/<optimisation
    folder>`, plus `ZENGARDEN` for the ZenGarden export. Nothing is created.
    """
    path = os.path.join(
        output_root,
        FINAL_RESULTS_DIR,
        grid,
        run,
        climate_scenario,
        _target_years_folder(target_years),
        pv_optimization_folder,
    )
    return os.path.join(path, ZENGARDEN_SUBDIR) if export_to_zengarden else path


def gens_table_file(year: int | None = None) -> str:
    """Return the file name of the gens table step 04 exports.

    The ZenGarden export writes one file per `year`, the standard export one file
    for all years (`year` None). Named as Nexus-e reads it.
    """
    return f"NexusInput_genstab_newPV{'' if year is None else f'_{year}'}.csv"


def profiles_table_file(year: int | None = None) -> str:
    """Return the file name of the profiles table step 04 exports.

    One per `year` or one for all years, as `gens_table_file`.
    """
    return f"NexusInput_profiles_newPV_mv{'' if year is None else f'_{year}'}.csv"
