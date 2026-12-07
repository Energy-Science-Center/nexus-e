"""
Module: wind_municipality_summary
Author: Jara Späte

Description:
Summary Excel of step 3 (MUNICIPALITY_SUMMARY_FILE_NAME): capacity, energy and CF of a processed
municipality data set per municipality, per node and grouped by CF category. Step 3 writes it
after the conversion; the orchestrator rebuilds it from a kept municipality NetCDF.
"""

import logging
import os
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd

from src.plugins.wind_processing.common.wind_constants import CUMULATIVE_BIN_LABELS
from src.plugins.wind_processing.common.wind_cf import get_cf_category

if TYPE_CHECKING:
    from src.plugins.wind_processing.preprocessing.step03_wind_municipality_csv_to_nc import (
        MunicipalityWindDataProcessor,
    )


def _summarize_by_group(df: pd.DataFrame, group_keys: list, cf_col: str = "cf_mean", label: str | None = None) -> pd.DataFrame:
    """
    Return the grouped summary of municipality or node rows.

    Adds a cf_bin_new column (CF-range label), groups, adds a "season=sum"
    cross-season total, and appends a "cf_bin_new=total" grand-total row.

    Args:
        df: Input DataFrame (municipality or node level).
        group_keys: Columns to group by (must include "season" if cross-season sum is desired).
        cf_col: Column name with mean CF values used to assign CF-range bins.
        label: Value written to the "data_structure" column in the result.

    Returns:
        Grouped DataFrame with season-sum and total rows appended.
    """
    agg_dict  = {"N": "sum", "P": "sum", "E_ann": "sum", cf_col: "mean"}

    df = df.copy()
    df["cf_bin_new"] = get_cf_category(df[cf_col])

    grouped = (
        df.groupby(group_keys + ["cf_bin_new"], observed=True)
        .agg(agg_dict)
        .reset_index()
    )

    # Sum across seasons (collapse "season" dimension)
    sum_keys = [k for k in group_keys if k != "season"] + ["cf_bin_new"]
    if sum_keys != ["cf_bin_new"]:  # only meaningful when there is another key
        seasonal_sum = grouped.groupby(sum_keys, observed=True).agg(agg_dict).reset_index()
        seasonal_sum["season"] = "sum"
        all_data = pd.concat([grouped, seasonal_sum], ignore_index=True)
    else:
        all_data = grouped

    # Grand total per group_keys (sum across cf_bin_new)
    total = all_data.groupby(group_keys, as_index=False).agg(agg_dict)
    total["cf_bin_new"] = "total"
    total = total[all_data.columns.tolist()]

    summary_table = pd.concat([all_data, total], ignore_index=True)
    if label:
        summary_table["data_structure"] = label
    return summary_table

def save_summary_excel(processor: "MunicipalityWindDataProcessor", output_path: str) -> None:
    """Save the tables of build_summary_tables as sheets of one Excel file."""
    if not processor.municipalities:
        logging.warning("No municipalities available for summary (call build_municipality_data() first).")
        return

    out_dir = os.path.dirname(output_path)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)

    with pd.ExcelWriter(output_path, engine="openpyxl") as writer:
        for sheet_name, table in build_summary_tables(processor).items():
            table.to_excel(writer, sheet_name=sheet_name, index=False)

    logging.info(f"Saved summary Excel to {output_path}")

def build_summary_tables(processor: "MunicipalityWindDataProcessor") -> dict[str, pd.DataFrame]:
    """
    Return the three summary tables of the processed wind data, keyed by sheet name.

    Sheet "municipality":
        One row per (municipality, season, bin, data_structure).
        Cumulative: bin_label = "Top 20%" ... "All locations".
        Incremental: bin_label = CF category ("cat5" ... "cat1", see wind_constants).

    Sheet "node":
        Municipality data aggregated to node level (same columns,
        summed N/P/E_ann, mean cf_mean per node/season/bin).

    Sheet "grouped":
        Three concatenated blocks (matching grouped_bins output):
        1. cum  -- _summarize_by_group on municipality cum rows,
                   group_keys=[season, bin_label]
        2. incr -- _summarize_by_group on municipality incr rows,
                   group_keys=[season]
        3. incr, node -- _summarize_by_group on node incr rows,
                         group_keys=[season]
    """
    seasons = {
        "annual_opti": (processor.annual_cum, processor.annual_incr),
        "winter_opti": (processor.winter_cum, processor.winter_incr),
    }

    # ── Build flat municipality DataFrame ────────────────────────────────
    rows = []
    for municipality_index, municipality_name in enumerate(processor.municipalities):
        node = processor.node_names[municipality_index] if processor.node_names else "N/A"
        for season_name, (cum_data, incr_data) in seasons.items():
            for b in range(processor.n_bins):
                # Cumulative row (always present)
                rows.append({
                    "municipality":   municipality_name,
                    "node":           node,
                    "season":         season_name,
                    "data_structure": "cum",
                    "bin_index":      b + 1,
                    "bin_label":      CUMULATIVE_BIN_LABELS[b],
                    "N":              cum_data["N"][municipality_index, b],
                    "P":              cum_data["P"][municipality_index, b],
                    "E_ann":          cum_data["E_ann"][municipality_index, b],
                    "cf_mean":        cum_data["CF_mean"][municipality_index, b],
                })

                # Incremental row (skip empty bins)
                N_i  = incr_data["N"][municipality_index, b]
                cf_i = incr_data["CF_mean"][municipality_index, b]
                if N_i == 0 or np.isnan(cf_i):
                    continue
                cf_range = str(get_cf_category([cf_i])[0])
                rows.append({
                    "municipality":   municipality_name,
                    "node":           node,
                    "season":         season_name,
                    "data_structure": "incr",
                    "bin_index":      b + 1,
                    "bin_label":      cf_range,
                    "N":              N_i,
                    "P":              incr_data["P"][municipality_index, b],
                    "E_ann":          incr_data["E_ann"][municipality_index, b],
                    "cf_mean":        cf_i,
                })

    df_muni = pd.DataFrame(rows)
    df_muni.dropna(subset=["N", "P", "E_ann", "cf_mean"], how="all", inplace=True)

    # ── Build node DataFrame (aggregate municipalities to node) ───────────
    node_rows = (
        df_muni.groupby(["node", "season", "data_structure", "bin_index", "bin_label"], observed=True)
        .agg(N=("N", "sum"), P=("P", "sum"), E_ann=("E_ann", "sum"),
             cf_mean=("cf_mean", "mean"))
        .reset_index()
    )

    # ── Grouped summary (mirrors municipality_node_dict_summary_grouped_bins) ──
    df_cum  = df_muni[df_muni["data_structure"] == "cum"].copy()
    df_incr = df_muni[df_muni["data_structure"] == "incr"].copy()
    df_node_incr = node_rows[node_rows["data_structure"] == "incr"].copy()

    grouped_cum  = _summarize_by_group(df_cum,  ["season", "bin_label"], label="cum")
    grouped_incr = _summarize_by_group(df_incr, ["season"],              label="incr")
    grouped_node = _summarize_by_group(df_node_incr, ["season"],         label="incr, node")

    df_grouped = pd.concat([grouped_cum, grouped_incr, grouped_node], ignore_index=True)

    return {"municipality": df_muni, "node": node_rows, "grouped": df_grouped}
