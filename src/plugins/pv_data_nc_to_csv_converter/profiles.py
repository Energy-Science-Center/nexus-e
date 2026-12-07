"""
Build and write the Nexus profiles of a generator list: one row per generator, numbered as in
the generator table.
"""
import logging
from pathlib import Path

import numpy as np
import pandas as pd

from src.plugins.pv_data_nc_to_csv_converter.constants import WH_PER_MWH, OutputFiles
from src.plugins.pv_data_nc_to_csv_converter.gens import PvGenerator


def build_profile_table(generators: list[PvGenerator], climate_year: int) -> pd.DataFrame:
    """Return the profiles: one row per generator, numbered from 1 in list order, hourly energy in MWh."""
    # One float64 array, divided in place and wrapped without copying: the hourly values exist once more
    # besides the generators.
    hourly_energy_mwh = np.vstack([generator.hourly_energy_wh for generator in generators], dtype=np.float64)
    hourly_energy_mwh /= WH_PER_MWH
    profile_table = pd.DataFrame(hourly_energy_mwh, columns=range(1, hourly_energy_mwh.shape[1] + 1), copy=False)
    metadata = {"idProfile": range(1, len(generators) + 1), "name": [generator.name for generator in generators]}
    if any(generator.agripv_technology for generator in generators):
        metadata["tech"] = [generator.agripv_technology for generator in generators]
    metadata |= {"Country": "CH", "year": climate_year, "type": "SolarGen", "resolution": 1, "unit": "MWh"}
    for position, (column, values) in enumerate(metadata.items()):
        profile_table.insert(position, column, values)
    profile_table["SUM"] = hourly_energy_mwh.sum(axis=1)
    profile_table["MAX"] = hourly_energy_mwh.max(axis=1)
    profile_table["MIN"] = hourly_energy_mwh.min(axis=1)
    profile_table["AVG"] = hourly_energy_mwh.mean(axis=1)
    # Row by row, as std over all rows at once allocates temporary arrays of the full size.
    profile_table["Std Dev"] = [profile.std() for profile in hourly_energy_mwh]
    return profile_table


def write_profile_table(profile_table: pd.DataFrame, output_folder: Path, output_files: OutputFiles) -> None:
    """Write the profiles to output_folder and log their total energy."""
    output_folder.mkdir(parents=True, exist_ok=True)
    profile_table.to_csv(output_folder / output_files.profile_table_file, index=False)
    logging.info(f"Wrote {len(profile_table)} profiles to {output_folder}: "
                 f"{profile_table['SUM'].sum():,.2f} MWh per year")
