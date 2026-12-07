"""
Module: step08_wind_node_nc_summary
Author: Jara Späte

Description:
Step 8 of the wind processing. Summarises the node NetCDF files (NODE_NC_FILE_NAME) of a folder in
one Excel file: per file (mask and year) and CF range the number of turbines N, the installed
capacity P_MW, the annual energy E_ann_TWh and the capacity-weighted CF_mean, plus a total row per
file.

Invoked by WindDataProcessor._run_node_nc_summary() when run_node_nc_summary = true.
"""

import logging
import re
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

from src.plugins.wind_processing.common.wind_constants import (
    CF_BIN_DISPLAY_LABELS,
    NODE_NC_PREFIX,
)
from src.plugins.wind_processing.common.wind_step_logging import configure_step_logging

TOTAL_LABEL = "total"
SUMMARY_FILE_PREFIX = "summary_all_datasets_"


def parse_node_nc_stem(stem: str) -> tuple[str, int | None]:
    """Split 'any_mask_2018' into (mask, year); a stem without trailing year gives (stem, None)."""
    match = re.search(r"_(\d{4})$", stem)
    if match:
        return stem[: match.start()], int(match.group(1))
    return stem, None


def get_node_nc_summary_rows(ds: xr.Dataset) -> list[dict]:
    """Return one summary row per CF bin of a node NetCDF dataset.

    Each row has cf_range (display label), N, P_MW, E_ann_TWh and CF_mean, summed over the nodes;
    CF_mean is weighted by capacity and NaN for a bin without capacity.
    Wind atlas datasets also get cf_windtopo, the capacity-weighted CF of the matched WIND-TOPO
    profiles (None without capacity).
    """
    capacity = ds['P'].transpose('node', 'bin').values
    n_total = np.nansum(ds['N'].transpose('node', 'bin').values, axis=0)
    p_total = np.nansum(capacity, axis=0)
    e_ann_twh = np.nansum(ds['E_ann'].transpose('node', 'bin').values, axis=0) / 1e3

    def calculate_capacity_weighted_mean(variable: str) -> np.ndarray:
        weighted_sum = np.nansum(ds[variable].transpose('node', 'bin').values * capacity, axis=0)
        with np.errstate(divide='ignore', invalid='ignore'):
            return np.where(p_total > 0, weighted_sum / p_total, np.nan)

    cf_mean = calculate_capacity_weighted_mean('CF_mean')
    has_cf_windtopo = 'cf_windtopo' in ds
    if has_cf_windtopo:
        cf_windtopo_mean = calculate_capacity_weighted_mean('cf_windtopo')

    rows = []
    for bin_idx, cf_label in enumerate(CF_BIN_DISPLAY_LABELS):
        row = {
            'cf_range': cf_label,
            'N': float(n_total[bin_idx]),
            'P_MW': round(float(p_total[bin_idx]), 2),
            'E_ann_TWh': round(float(e_ann_twh[bin_idx]), 2),
            'CF_mean': round(float(cf_mean[bin_idx]), 4),
        }
        if has_cf_windtopo:
            value = float(cf_windtopo_mean[bin_idx])
            row['cf_windtopo'] = None if np.isnan(value) else round(value, 4)
        rows.append(row)
    return rows


def _add_total_rows(df_summary: pd.DataFrame) -> pd.DataFrame:
    """Return the summary with a total row per dataset, sorted by dataset and CF range.

    The total sums N, P_MW and E_ann_TWh over the CF ranges; its CF_mean is weighted by capacity.
    """
    cf_order = {label: i for i, label in enumerate((*CF_BIN_DISPLAY_LABELS, TOTAL_LABEL))}
    totals = []
    for dataset, group in df_summary.groupby("dataset", sort=False):
        capacity = group["P_MW"].to_numpy()
        total_capacity = capacity.sum()
        weighted_cf = np.nansum(group["CF_mean"].to_numpy() * capacity)
        cf_mean = weighted_cf / total_capacity if total_capacity > 0 else np.nan
        totals.append({
            "dataset": dataset,
            "mask": group["mask"].iloc[0],
            "year": group["year"].iloc[0],
            "cf_range": TOTAL_LABEL,
            "N": group["N"].sum(),
            "P_MW": round(float(total_capacity), 2),
            "E_ann_TWh": round(float(group["E_ann_TWh"].sum()), 2),
            "CF_mean": round(float(cf_mean), 4),
        })
    df = pd.concat([df_summary, pd.DataFrame(totals)], ignore_index=True)
    return df.sort_values(
        ["dataset", "cf_range"],
        key=lambda column: column.map(cf_order) if column.name == "cf_range" else column,
    ).reset_index(drop=True)


def write_node_nc_summary(nc_dir: str, output_dir: str) -> Path:
    """Write SUMMARY_FILE_PREFIX<timestamp>.xlsx for the node NetCDF files in nc_dir.

    Sheets: summary (one row per file and CF range, plus a total row per file) and summary_pivot.
    Returns the path of the Excel; raises FileNotFoundError if nc_dir holds no node NetCDF file.
    """
    nc_files = sorted(Path(nc_dir).glob(f"{NODE_NC_PREFIX}*.nc"))
    if not nc_files:
        raise FileNotFoundError(f"No {NODE_NC_PREFIX}*.nc files found in: {nc_dir}")

    summary_data = []
    for nc_path in nc_files:
        dataset_name = nc_path.stem.removeprefix(NODE_NC_PREFIX)
        mask, year = parse_node_nc_stem(dataset_name)
        logging.info("Summarising %s", nc_path.name)
        with xr.open_dataset(nc_path, decode_timedelta=False) as ds:
            for row in get_node_nc_summary_rows(ds):
                summary_data.append({"dataset": dataset_name, "mask": mask, "year": year, **row})

    df_summary = _add_total_rows(pd.DataFrame(summary_data))

    Path(output_dir).mkdir(parents=True, exist_ok=True)
    summary_path = Path(output_dir) / (
        f"{SUMMARY_FILE_PREFIX}{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.xlsx"
    )
    with pd.ExcelWriter(summary_path, engine="openpyxl") as writer:
        df_summary.to_excel(writer, sheet_name="summary", index=False)
        df_pivot = df_summary.pivot(
            index="cf_range", columns="dataset", values=["N", "P_MW", "E_ann_TWh", "CF_mean"],
        )
        df_pivot.to_excel(writer, sheet_name="summary_pivot")

    logging.info("Saved summary to %s", summary_path)
    return summary_path


def main(config: dict) -> None:
    """Run the step with the given config dict.

    Writes the summary Excel of the node NetCDF files in paths.nc_dir to paths.output_dir.
    """
    configure_step_logging(config["processing"]["log_level"])
    write_node_nc_summary(config["paths"]["nc_dir"], config["paths"]["output_dir"])
