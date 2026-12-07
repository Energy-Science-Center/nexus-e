"""
Module: step09_wind_node_nc_plots
Author: Jara Späte

Description:
Step 9 of the wind processing. Stacked bar plots of the installed capacity and the annual energy
per CF range, one bar per file of the newest summary Excel in the analysis folder (written by
step08_wind_node_nc_summary). Copies of the plots with a fixed name (*_latest.png) go to
paths.readme_figures_dir when it is set, for the README figures.

Invoked by WindDataProcessor._run_node_nc_plots() when run_node_nc_plots = true.
"""

import logging
import os
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.ticker import MaxNLocator

from src.plugins.wind_processing.common.wind_constants import CF_BIN_DISPLAY_LABELS
from src.plugins.wind_processing.common.wind_step_logging import configure_step_logging
from src.plugins.wind_processing.tools.step08_wind_node_nc_summary import (
    SUMMARY_FILE_PREFIX,
    TOTAL_LABEL,
)


def find_latest_summary(analysis_dir: str) -> Path:
    """Return the newest SUMMARY_FILE_PREFIX*.xlsx in analysis_dir.

    Raises FileNotFoundError if the folder holds none.
    """
    summaries = sorted(Path(analysis_dir).glob(f"{SUMMARY_FILE_PREFIX}*.xlsx"))
    if not summaries:
        raise FileNotFoundError(
            f"No {SUMMARY_FILE_PREFIX}*.xlsx in {analysis_dir}; run the node NetCDF summary first"
        )
    return summaries[-1]


def write_summary_plots(
    df_summary: pd.DataFrame,
    output_dir: str,
    readme_figures_dir: str | None = None,
) -> None:
    """Write stacked bar plots of capacity and annual energy per dataset and CF category.

    Fixed-name copies (*_latest.png) go to readme_figures_dir if it is given.
    """
    logging.info("\nCreating summary plots...")

    color_palette = ["#fee5d9", "#fcae91", "#fb6a4a", "#de2d26", "#a50f15"]
    df_plot = df_summary.copy()
    df_plot['P_GW'] = df_plot['P_MW'] / 1000

    metrics = {
        'P_GW': 'Installed Capacity [GW]',
        'E_ann_TWh': 'Annual Energy [TWh]',
    }

    for metric, ylabel in metrics.items():
        fig, ax = plt.subplots(figsize=(7, 6))
        df_pivot = df_plot.pivot_table(
            index='dataset', columns='cf_range', values=metric, aggfunc='sum'
        ).fillna(0)
        df_pivot = df_pivot[list(CF_BIN_DISPLAY_LABELS)]

        bottom = np.zeros(len(df_pivot))
        for color, cf_label in zip(color_palette[::-1], list(CF_BIN_DISPLAY_LABELS)[::-1]):
            if cf_label in df_pivot.columns:
                values = df_pivot[cf_label].values
                ax.bar(df_pivot.index, values, label=cf_label, bottom=bottom,
                       color=color, width=0.6)
                bottom += values

        ax.set_xlabel("Scenarios", fontsize=12, fontweight='bold')
        ax.set_ylabel(ylabel, fontsize=12, fontweight='bold')
        ax.set_title(ylabel, fontsize=16, fontweight='bold', pad=20)
        ax.set_ylim(0, bottom.max() * 1.1)
        ax.yaxis.set_major_locator(MaxNLocator(nbins=5))
        ax.legend(title="CF Ranges", loc='best', fontsize=12)
        ax.spines['top'].set_visible(False)
        ax.spines['right'].set_visible(False)
        plt.xticks(rotation=90, ha='right', fontsize=10)
        plt.tight_layout()

        timestamp = pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')
        filepath = os.path.join(output_dir, f"stacked_bar_{metric}_{timestamp}.png")
        fig.savefig(filepath, dpi=300, bbox_inches='tight')

        if readme_figures_dir:
            os.makedirs(readme_figures_dir, exist_ok=True)
            fixed_path = os.path.join(readme_figures_dir, f"stacked_bar_{metric}_latest.png")
            fig.savefig(fixed_path, dpi=300, bbox_inches='tight')

        plt.close()
        logging.info(f"Saved plot: {filepath}")


def main(config: dict) -> None:
    """Run the step with the given config dict.

    Plots the newest summary Excel in paths.analysis_dir into the same folder; paths.readme_figures_dir
    (optional) receives the fixed-name copies.
    """
    configure_step_logging(config["processing"]["log_level"])
    analysis_dir = config["paths"]["analysis_dir"]
    summary_path = find_latest_summary(analysis_dir)
    logging.info("Plotting %s", summary_path)
    df_summary = pd.read_excel(summary_path, sheet_name="summary")
    df_summary = df_summary[df_summary["cf_range"] != TOTAL_LABEL]
    os.makedirs(analysis_dir, exist_ok=True)
    write_summary_plots(df_summary, analysis_dir, config["paths"].get("readme_figures_dir"))
