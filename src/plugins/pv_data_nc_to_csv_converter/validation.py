"""
Check that a written generator table and profiles agree.
"""
import logging
from pathlib import Path

import pandas as pd

from src.plugins.pv_data_nc_to_csv_converter.constants import CAPACITY_COLUMN, OutputFiles


def validate_output_files(output_folder: Path, output_files: OutputFiles) -> None:
    """Raise listing every inconsistency between the generator table and profiles in output_folder."""
    generator_table = pd.read_csv(output_folder / output_files.generator_table_file)
    profile_table = pd.read_csv(output_folder / output_files.profile_table_file,
                                usecols=['idProfile', 'name', 'SUM'])
    problems = find_inconsistencies(generator_table, profile_table)
    if problems:
        raise ValueError(f"Generator table and profiles in {output_folder} do not agree: {'; '.join(problems)}")
    logging.info(f"Generator table and profiles in {output_folder} agree ({len(generator_table)} generators)")


def find_inconsistencies(generator_table: pd.DataFrame, profile_table: pd.DataFrame) -> list[str]:
    """Return a description of each failed check; empty if the generator table and profiles agree."""
    checks = (_check_profile_numbers, _check_capacities, _check_productions, _check_names,
              _check_profile_ids)
    return [problem for check in checks if (problem := check(generator_table, profile_table))]


def _check_profile_numbers(generator_table: pd.DataFrame, profile_table: pd.DataFrame) -> str | None:
    """Return a problem if idProfile values are empty or repeated, else None."""
    profile_numbers = profile_table['idProfile']
    if profile_numbers.isnull().any() or profile_numbers.nunique() != len(profile_table):
        return f"idProfile values are not unique: {profile_numbers.nunique()} unique of {len(profile_table)} profiles"
    return None


def _check_capacities(generator_table: pd.DataFrame, profile_table: pd.DataFrame) -> str | None:
    """Return a problem if a generator has no capacity, else None."""
    zero_capacity_count = int((generator_table[CAPACITY_COLUMN] <= 0).sum())
    return f"{zero_capacity_count} generators with capacity <= 0 MW" if zero_capacity_count else None


def _check_productions(generator_table: pd.DataFrame, profile_table: pd.DataFrame) -> str | None:
    """Return a problem if a profile produces nothing, else None."""
    zero_production_count = int((profile_table['SUM'] <= 0).sum())
    return f"{zero_production_count} profiles with production <= 0 MWh" if zero_production_count else None


def _check_names(generator_table: pd.DataFrame, profile_table: pd.DataFrame) -> str | None:
    """Return a problem if the generator names of the two tables differ, else None."""
    generator_names = set(generator_table['GenName'])
    profile_names = set(profile_table['name'])
    if generator_names == profile_names:
        return None
    only_in_table = sorted(generator_names - profile_names)
    only_in_profiles = sorted(profile_names - generator_names)
    return (f"{len(only_in_table)} generators only in the table (first: {', '.join(only_in_table[:10])}), "
            f"{len(only_in_profiles)} only in the profiles (first: {', '.join(only_in_profiles[:10])})")


def _check_profile_ids(generator_table: pd.DataFrame, profile_table: pd.DataFrame) -> str | None:
    """Return a problem if a generator's idProfile is not the idProfile of its profile, else None."""
    profile_id_by_name = dict(zip(profile_table['name'], profile_table['idProfile']))
    mismatches = [name for name, id_profile in zip(generator_table['GenName'], generator_table['idProfile'])
                  if profile_id_by_name.get(name) != id_profile]
    return f"idProfile values differ between the generator and its profile for {len(mismatches)} generators" if mismatches else None
