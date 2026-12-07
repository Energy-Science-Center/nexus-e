"""
Module: step11_wind_node_nc_comparison
Author: Jara Späte

Description:
Step 11 of the wind processing: comparison of the windtopo and Wind Atlas node NC files.

Reads all node_nc_*.nc files from:
  <nc_dir>/            -> profile_source = "windtopo"
  <nc_dir>/windatlas/  -> profile_source = "windatlas"

Produces one Excel sheet with per-CF-bin summary metrics for every file.
Columns:
  dataset | mask | year | profile_source | cf_range |
  N | P_MW | E_ann_TWh | CF_mean | cf_windtopo

  cf_windtopo: only for windatlas rows. It is the capacity-weighted CF of the matched
  WIND-TOPO profiles before scaling, for a direct comparison with CF_mean (the Wind Atlas
  CF the profiles are scaled to).

Sorting: mask → year → profile_source → cf_range, so windatlas and windtopo
rows for the same mask/year are always adjacent for easy comparison.

Invoked by WindDataProcessor._run_node_nc_comparison() when run_node_nc_comparison = true.
"""

import logging
from pathlib import Path

import pandas as pd
import xarray as xr

from src.plugins.wind_processing.common.wind_constants import (
    CF_BIN_DISPLAY_LABELS,
    NODE_NC_PREFIX,
    WIND_ATLAS_FOLDER_NAME,
)
from src.plugins.wind_processing.common.wind_step_logging import configure_step_logging
from src.plugins.wind_processing.tools.step08_wind_node_nc_summary import (
    get_node_nc_summary_rows,
    parse_node_nc_stem,
)

_CF_BIN_ORDER = {label: i for i, label in enumerate(CF_BIN_DISPLAY_LABELS)}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Per-file summarisation
# ---------------------------------------------------------------------------

def _summarise_nc(nc_path: Path, profile_source: str) -> list[dict]:
    """Return one summary dict per CF bin for a single node NC file."""
    stem = nc_path.stem.removeprefix(NODE_NC_PREFIX)
    mask, year = parse_node_nc_stem(stem)
    with xr.open_dataset(nc_path, decode_timedelta=False) as ds:
        return [
            {"dataset": stem, "mask": mask, "year": year, "profile_source": profile_source, **row}
            for row in get_node_nc_summary_rows(ds)
        ]


# ---------------------------------------------------------------------------
# Main logic
# ---------------------------------------------------------------------------

def run_comparison(nc_dir: str, output_dir: str) -> Path:
    """Write one Excel with the summary rows of the WIND-TOPO and wind atlas node NetCDF files.

    WIND-TOPO files are read from nc_dir, wind atlas files from its windatlas subfolder.
    Returns the path of the written Excel; raises FileNotFoundError if nc_dir does not exist.
    """
    nc_path = Path(nc_dir)
    atlas_path = nc_path / WIND_ATLAS_FOLDER_NAME

    if not nc_path.exists():
        raise FileNotFoundError(f"NC directory not found: {nc_path}")

    all_rows: list = []

    # windtopo: NC files directly in nc_dir
    windtopo_files = sorted(nc_path.glob(f"{NODE_NC_PREFIX}*.nc"))
    logging.info(f"windtopo: {len(windtopo_files)} files in {nc_path}")
    for f in windtopo_files:
        logging.info(f"  {f.name}")
        all_rows.extend(_summarise_nc(f, "windtopo"))

    # windatlas: NC files in windatlas subfolder
    if atlas_path.exists():
        atlas_files = sorted(atlas_path.glob(f"{NODE_NC_PREFIX}*.nc"))
        logging.info(f"windatlas: {len(atlas_files)} files in {atlas_path}")
        for f in atlas_files:
            logging.info(f"  {f.name}")
            all_rows.extend(_summarise_nc(f, "windatlas"))
    else:
        logging.info(f"No windatlas subfolder found at {atlas_path}")

    if not all_rows:
        raise ValueError("No data collected — check nc_dir and subfolder paths.")

    df = pd.DataFrame(all_rows)

    # Ensure the cf_windtopo column is present for windtopo rows too (as None/NaN)
    if "cf_windtopo" not in df.columns:
        df["cf_windtopo"] = None

    # Sort: mask → year → profile_source → cf_range order
    df["_cf_order"] = df["cf_range"].map(_CF_BIN_ORDER).fillna(999).astype(int)
    df = (
        df.sort_values(["mask", "year", "profile_source", "_cf_order"])
        .drop(columns=["_cf_order"])
        .reset_index(drop=True)
    )

    col_order = [
        "dataset", "mask", "year", "profile_source", "cf_range",
        "N", "P_MW", "E_ann_TWh", "CF_mean", "cf_windtopo",
    ]
    df = df[[c for c in col_order if c in df.columns]]

    Path(output_dir).mkdir(parents=True, exist_ok=True)
    ts = pd.Timestamp.now().strftime("%Y%m%d_%H%M%S")
    out_path = Path(output_dir) / f"comparison_windatlas_windtopo_{ts}.xlsx"

    with pd.ExcelWriter(out_path, engine="openpyxl") as writer:
        df.to_excel(writer, sheet_name="comparison", index=False)

    logging.info(f"\nSaved: {out_path}")
    logging.info(f"  Rows: {len(df)}  (windtopo: {(df['profile_source']=='windtopo').sum()}, windatlas: {(df['profile_source']=='windatlas').sum()})")
    return out_path


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main(config: dict) -> None:
    """Run the step with the given config dict.

    Compares the node NetCDF files of paths.nc_dir (and its windatlas folder) and writes the Excel
    to paths.output_dir.
    """
    configure_step_logging(config["processing"]["log_level"])
    run_comparison(config["paths"]["nc_dir"], config["paths"]["output_dir"])
