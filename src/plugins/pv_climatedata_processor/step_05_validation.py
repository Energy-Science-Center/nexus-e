"""Step 05: check that the exported gens and profiles tables agree.

Every problem found is logged, and the step fails at the end if there was any.
Reads step 04's export. Terms as in the README (Terms).
"""

import logging
import os
from dataclasses import dataclass

import numpy as np
import pandas as pd

from .definitions import (
    GEN_CAPACITY_COLUMN,
    GEN_NAME_COLUMN,
    GEN_NUMBER_COLUMN,
    GEN_START_YEAR_COLUMN,
    HOURS_PER_YEAR,
    MWH_PER_TWH,
    PROFILE_NAME_COLUMN,
    PROFILE_SUM_COLUMN,
    PROFILE_YEAR_COLUMN,
)
from .paths import (
    export_output_dir,
    gens_table_file,
    profiles_table_file,
    run_folder,
)
from .technologies.profile import (
    TechnologyProfile,
)
from .technologies.historic_reference_files import (
    locate_historic_reference,
)

logger = logging.getLogger(__name__)

# The columns the capacity check, the (name, year) join and the SUM check need.
REQUIRED_GENS_COLUMNS = (
    GEN_NAME_COLUMN,
    GEN_NUMBER_COLUMN,
    GEN_START_YEAR_COLUMN,
    GEN_CAPACITY_COLUMN,
)
REQUIRED_PROFILES_COLUMNS = (
    PROFILE_NAME_COLUMN, PROFILE_YEAR_COLUMN, PROFILE_SUM_COLUMN,
)

# How closely a profile's SUM must match the total of its hourly values: the
# relative tolerance, and the absolute one in MWh.
SUM_RELATIVE_TOLERANCE = 1e-6
SUM_ABSOLUTE_TOLERANCE = 1e-6


@dataclass
class Step05Config:
    """The settings of one run of this step for one climate scenario, set by `Config`.

    `Config` holds the defaults and describes each setting.
    """

    climate_scenario: str
    target_years: list[int]
    # The export mode comes from the configuration, not from what is on disk.
    export_to_zengarden: bool
    # The technology whose export is validated.
    technology: TechnologyProfile
    # The technology's historic reference file, None for its default. It names
    # the export's folder, as in step 04.
    historic_reference_path: str | None
    # The grid the export is attached to, which also names its folder.
    grid: str
    # The optimisation result folder step 04 wrote into.
    pv_optimization_folder: str
    # Where step 04 wrote its export.
    output_root: str


def _validate_export(
    export_dir: str, export_to_zengarden: bool, target_years: list[int],
) -> bool:
    """Validate the export in `export_dir`, in the configured export mode.

    The mode comes from the configuration, so a `ZENGARDEN` folder left by an
    earlier run does not change how a standard export is checked.
    """
    logger.info(
        "Validating %s in %s mode",
        export_dir, 'ZenGarden Export' if export_to_zengarden else 'Standard CSV',
    )
    if export_to_zengarden:
        return _validate_zengarden_export(export_dir, target_years)
    return _validate_standard_export(export_dir)


def _validate_zengarden_export(export_dir: str, target_years: list[int]) -> bool:
    """Validate the table pair of every target year, and return True if all pass.

    A missing file fails its year, and the other years are still checked.
    """
    passed = True

    for year in target_years:
        logger.info("Validating year %s", year)

        gens_file = os.path.join(export_dir, gens_table_file(year))
        profiles_file = os.path.join(export_dir, profiles_table_file(year))

        # Logged as an error, so the severity stays visible in the framework's log.
        if not os.path.exists(gens_file):
            logger.error("Gens table missing: %s", gens_file)
            passed = False
            continue

        if not os.path.exists(profiles_file):
            logger.error("Profiles table missing: %s", profiles_file)
            passed = False
            continue

        if not _validate_table_pair(gens_file, profiles_file, str(year)):
            passed = False

    _log_verdict(passed, export_dir)
    return passed


def _validate_standard_export(export_dir: str) -> bool:
    """Validate the one table pair for all years, and return True if it passes."""
    gens_file = os.path.join(export_dir, gens_table_file())
    profiles_file = os.path.join(export_dir, profiles_table_file())

    missing_files = [
        path for path in (gens_file, profiles_file)
        if not os.path.exists(path)
    ]
    if missing_files:
        logger.error(
            "Validation failed: %d of the 2 expected output files are "
            "missing: %s", len(missing_files), ", ".join(missing_files),
        )
        return False

    passed = _validate_table_pair(gens_file, profiles_file, "Global (All Data)")
    _log_verdict(passed, export_dir)
    return passed


def _validate_table_pair(gens_file: str, profiles_file: str, label: str) -> bool:
    """Run every check on one gens and profiles table, and return True if all pass.

    An unreadable or empty table, or a missing column, stops the checks. Otherwise
    all checks run, so that every problem is logged. `label` starts each message.
    """
    tables = _read_export_tables(gens_file, profiles_file, label)
    if tables is None:
        return False
    gens_table, profiles_table = tables

    if not _validate_tables_not_empty(gens_table, profiles_table, label):
        return False
    if not _validate_required_columns(gens_table, profiles_table, label):
        return False

    check_results = [
        _validate_capacity(gens_table, label),
        _validate_gen_num_unique(gens_table, label),
        _validate_name_year_keys(gens_table, profiles_table, label),
        _validate_hourly_values(profiles_table, label),
    ]
    return all(check_results)


def _log_verdict(passed: bool, export_dir: str) -> None:
    """Log whether the export in `export_dir` passed, as info or as error."""
    if passed:
        logger.info("VALIDATION PASSED: files are ready in %s", export_dir)
    else:
        logger.error("VALIDATION FAILED in %s: see the errors above", export_dir)


def _read_export_tables(
    gens_file: str, profiles_file: str, label: str,
) -> tuple[pd.DataFrame, pd.DataFrame] | None:
    """Return the gens and profiles tables, or None if either cannot be read."""
    try:
        gens_table = pd.read_csv(gens_file)
        profiles_table = pd.read_csv(profiles_file)
    except Exception:
        logger.exception("%s: could not read the exported CSVs", label)
        return None
    return gens_table, profiles_table


def _validate_tables_not_empty(
    gens_table: pd.DataFrame, profiles_table: pd.DataFrame, label: str,
) -> bool:
    """Return True if both tables have rows, and log an error for an empty one.

    A table without rows would pass every other check.
    """
    if gens_table.empty:
        logger.error("%s: the gens table has no rows", label)
        return False
    if profiles_table.empty:
        logger.error("%s: the profiles table has no rows", label)
        return False
    return True


def _validate_required_columns(
    gens_table: pd.DataFrame, profiles_table: pd.DataFrame, label: str,
) -> bool:
    """Return True if both tables have the columns step 04 writes.

    Logs the missing columns as an error.
    """
    missing_gens_columns = [
        column for column in REQUIRED_GENS_COLUMNS
        if column not in gens_table.columns
    ]
    missing_profiles_columns = [
        column for column in REQUIRED_PROFILES_COLUMNS
        if column not in profiles_table.columns
    ]
    if missing_gens_columns:
        logger.error(
            "%s: gens table is missing %s", label, missing_gens_columns
        )
        return False
    if missing_profiles_columns:
        logger.error(
            "%s: profiles table is missing %s", label, missing_profiles_columns
        )
        return False
    return True


def _validate_capacity(gens_table: pd.DataFrame, label: str) -> bool:
    """Return True if every generator's capacity is a positive number.

    Logs non-numeric capacities (such as '1,5') apart from those <= 0, and the total.
    """
    # A local series, so the validator does not change the table it checks.
    capacity = pd.to_numeric(
        gens_table[GEN_CAPACITY_COLUMN], errors='coerce'
    )
    # The two never overlap: NaN <= 0 is False.
    non_numeric = capacity.isna()
    non_positive = capacity <= 0

    if non_numeric.any():
        logger.error(
            "%s: %d generator(s) have a non-numeric %s, first: %s",
            label, int(non_numeric.sum()), GEN_CAPACITY_COLUMN,
            gens_table.loc[non_numeric, GEN_CAPACITY_COLUMN].head(3).tolist(),
        )
    if non_positive.any():
        logger.error(
            "%s: %d generator(s) have %s <= 0",
            label, int(non_positive.sum()), GEN_CAPACITY_COLUMN,
        )
    passed = not non_numeric.any() and not non_positive.any()
    if passed:
        logger.info(
            "%s: all %d generators have positive capacity",
            label, len(gens_table),
        )

    _log_total_capacity(capacity, label)
    return passed


def _log_total_capacity(capacity: pd.Series, label: str) -> None:
    """Log the total capacity, and how many rows it covers if some are not numeric."""
    # `Series.sum` skips NaN, so the total covers only the numeric rows.
    numeric_rows = int(capacity.notna().sum())
    if numeric_rows < len(capacity):
        logger.info(
            "%s: total capacity %.2f MW over the %d numeric row(s) of %d",
            label, capacity.sum(), numeric_rows, len(capacity),
        )
    else:
        logger.info("%s: total capacity %.2f MW", label, capacity.sum())


def _validate_gen_num_unique(gens_table: pd.DataFrame, label: str) -> bool:
    """Return True if no GenNum repeats, and log the repeated ones.

    `scenario_upload.py` uses GenNum as generator id, so a repeat would collide there.
    """
    gen_nums = gens_table[GEN_NUMBER_COLUMN]
    repeated_gen_nums = gen_nums[gen_nums.duplicated()]
    if repeated_gen_nums.empty:
        return True
    logger.error(
        "%s: GenNum repeats %d time(s), first: %s",
        label, len(repeated_gen_nums), sorted(set(repeated_gen_nums))[:5],
    )
    return False


def _validate_name_year_keys(
    gens_table: pd.DataFrame, profiles_table: pd.DataFrame, label: str,
) -> bool:
    """Return True if the (name, year) keys are unique and each generator has a profile.

    A profile for another year does not count. A profile without a generator is
    only a warning.
    """
    generator_keys = list(zip(
        gens_table[GEN_NAME_COLUMN],
        gens_table[GEN_START_YEAR_COLUMN],
    ))
    profile_keys = list(zip(
        profiles_table[PROFILE_NAME_COLUMN], profiles_table[PROFILE_YEAR_COLUMN],
    ))
    generator_keys_unique = _validate_unique_keys(generator_keys, "generator", label)
    profile_keys_unique = _validate_unique_keys(profile_keys, "profile", label)

    generator_key_set, profile_key_set = set(generator_keys), set(profile_keys)

    unmatched_generators = generator_key_set - profile_key_set
    if unmatched_generators:
        logger.error(
            "%s: %d generator(s) have no profile for their own year",
            label, len(unmatched_generators),
        )
        logger.debug(
            "%s: unmatched generators: %s", label, sorted(unmatched_generators)[:20]
        )
    else:
        logger.info("%s: every generator has a profile for its year", label)

    orphan_profiles = profile_key_set - generator_key_set
    if orphan_profiles:
        logger.warning(
            "%s: %d profile(s) match no generator", label, len(orphan_profiles)
        )
        logger.debug("%s: orphan profiles: %s", label, sorted(orphan_profiles)[:20])

    return generator_keys_unique and profile_keys_unique and not unmatched_generators


def _validate_unique_keys(
    keys: list[tuple[str, int]], table_description: str, label: str,
) -> bool:
    """Return True if no (name, year) key repeats, and log the repeated ones."""
    seen_keys: set[tuple[str, int]] = set()
    repeated_keys: set[tuple[str, int]] = set()
    for key in keys:
        if key in seen_keys:
            repeated_keys.add(key)
        seen_keys.add(key)
    if not repeated_keys:
        return True
    logger.error(
        "%s: %d %s (name, year) key(s) repeat, first: %s",
        label, len(repeated_keys), table_description, sorted(repeated_keys)[:5],
    )
    return False


def _validate_hourly_values(profiles_table: pd.DataFrame, label: str) -> bool:
    """Return True if the profiles have all 8760 hours, finite values and right totals.

    Also logs the total annual generation.
    """
    hour_columns = [str(hour) for hour in range(1, HOURS_PER_YEAR + 1)]
    missing_hour_columns = [
        column for column in hour_columns if column not in profiles_table.columns
    ]
    if missing_hour_columns:
        logger.error(
            "%s: profiles table is missing %d of the %d hourly columns, first: %s",
            label, len(missing_hour_columns), HOURS_PER_YEAR, missing_hour_columns[:3],
        )
        return False

    hourly_values = _get_hourly_matrix(profiles_table, hour_columns)
    values_finite = _validate_hourly_values_finite(hourly_values, label)
    sums_match = _validate_annual_totals(profiles_table, hourly_values, label)
    logger.info(
        "%s: total annual generation %.3f TWh",
        label, float(np.nansum(hourly_values)) / MWH_PER_TWH,
    )
    return values_finite and sums_match


def _get_hourly_matrix(
    profiles_table: pd.DataFrame, hour_columns: list[str],
) -> np.ndarray:
    """Return the hourly columns as a float matrix, NaN where a value is not numeric."""
    cells = profiles_table[hour_columns].to_numpy(dtype=object).ravel()
    return pd.to_numeric(cells, errors='coerce').astype(float).reshape(
        len(profiles_table), len(hour_columns)
    )


def _validate_hourly_values_finite(hourly_values: np.ndarray, label: str) -> bool:
    """Return True if every hourly value is finite, and log how many are not."""
    non_finite_count = int((~np.isfinite(hourly_values)).sum())
    if not non_finite_count:
        return True
    logger.error(
        "%s: %d hourly value(s) are missing or non-finite", label, non_finite_count,
    )
    return False


def _validate_annual_totals(
    profiles_table: pd.DataFrame, hourly_values: np.ndarray, label: str,
) -> bool:
    """Return True if every profile's SUM equals the total of its hourly values."""
    declared_sums = pd.to_numeric(
        profiles_table[PROFILE_SUM_COLUMN], errors='coerce'
    ).to_numpy(dtype=float)
    disagrees = ~np.isclose(
        hourly_values.sum(axis=1), declared_sums,
        rtol=SUM_RELATIVE_TOLERANCE,
        atol=SUM_ABSOLUTE_TOLERANCE,
    )
    if not disagrees.any():
        return True
    logger.error(
        "%s: %d profile(s) whose SUM disagrees with their hourly values",
        label, int(disagrees.sum()),
    )
    return False


def _get_export_dir(
    output_root: str, grid: str, run: str, climate_scenario: str,
    target_years: list[int], pv_optimization_folder: str, export_to_zengarden: bool,
) -> str:
    """Return the folder step 04 exported to, or raise if it does not exist.

    Built with the same function step 04 uses, so the two cannot differ.
    """
    expected = export_output_dir(
        output_root, grid, run, climate_scenario, target_years, pv_optimization_folder,
        export_to_zengarden,
    )
    if not os.path.isdir(expected):
        raise FileNotFoundError(
            f"Nothing to validate: step 04's export {expected} does not exist"
        )
    return expected


def run(config: Step05Config) -> None:
    """Run step 05: validate the export, and raise if it fails."""
    output_dir = _get_export_dir(
        config.output_root,
        config.grid,
        run_folder(
            config.technology.key,
            locate_historic_reference(config.historic_reference_path, config.technology),
        ),
        config.climate_scenario, config.target_years, config.pv_optimization_folder,
        config.export_to_zengarden,
    )
    passed = _validate_export(
        output_dir, config.export_to_zengarden, config.target_years
    )
    if not passed:
        raise RuntimeError(f"Validation failed in {output_dir}; see the errors above")
