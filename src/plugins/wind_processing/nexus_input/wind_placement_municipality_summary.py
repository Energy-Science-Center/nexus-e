"""
Module: wind_placement_municipality_summary
Author: Jara Späte

Description:
Municipality summary of the turbine placement (step 5): per mask and municipality the CF
statistics, turbine count, installed capacity and annual energy of the placed turbines, written
as one Excel file for all masks.
"""

import logging
from pathlib import Path

import geopandas as gpd
import pandas as pd

from src.plugins.wind_processing.common.wind_constants import HOURS_PER_YEAR


def calculate_municipality_statistics(gdf_placed: gpd.GeoDataFrame, mask_name: str) -> pd.DataFrame:
    """Return per municipality the CF statistics, turbine count, capacity and annual energy."""
    energy_gwh = gdf_placed['cf_placement'] * gdf_placed['capacity_mw'] * HOURS_PER_YEAR / 1e3
    agg = gdf_placed.assign(E_GWh=energy_gwh).groupby('municipality').agg(
        cf_mean=('cf_placement', 'mean'),
        N=('cf_placement', 'count'),
        cf_min=('cf_placement', 'min'),
        cf_max=('cf_placement', 'max'),
        P_MW=('capacity_mw', 'sum'),
        E_GWh=('E_GWh', 'sum'),
    ).reset_index()
    agg['mask'] = mask_name
    return agg


def write_combined_summary(summaries: list[pd.DataFrame], output_path: Path | str) -> None:
    """Write the municipality summaries of all masks as one Excel sheet."""
    pd.concat(summaries, ignore_index=True).to_excel(output_path, index=False)
    logging.info(f"Saved municipality summary: {output_path}")
