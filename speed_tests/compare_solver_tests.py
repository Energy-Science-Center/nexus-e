"""Compare every solver test of one exported model with its baseline.

Usage: python compare_solver_tests.py MODEL_FOLDER RESULTS_FOLDER BASELINE_NAME
The objective is in CHF. Prices are the duals of NodalConstraint divided by baseMVA, in CHF/MWh.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

BASE_MVA = 100.0  # the exported runs use the electric network, where CentIv sets baseMVA to 100
PRICE_BLOCK = "NodalConstraint"


def nodal_prices(result_folder: Path, row_blocks: pd.DataFrame) -> np.ndarray:
    block = row_blocks.loc[PRICE_BLOCK]
    duals = np.load(result_folder / "solution.npz")["duals"]
    return duals[block.first_row:block.first_row + block.rows] / BASE_MVA


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model_folder", type=Path)
    parser.add_argument("results_folder", type=Path)
    parser.add_argument("baseline")
    arguments = parser.parse_args()
    row_blocks = pd.read_csv(arguments.model_folder / "rows.csv", index_col="block")
    baseline = json.loads((arguments.results_folder / arguments.baseline / "summary.json").read_text())
    baseline_prices = nodal_prices(arguments.results_folder / arguments.baseline, row_blocks)
    table = []
    for summary_path in sorted(arguments.results_folder.glob("*/summary.json")):
        summary = json.loads(summary_path.read_text())
        line = {"test": summary_path.parent.name, "gurobi": summary["gurobi"], "status": summary["status"],
                "hours": summary["solve_seconds"] / 3600, "iterations": summary["iterations"],
                "seconds_per_iteration": summary["solve_seconds"] / summary["iterations"],
                "work_units": summary["work_units"],
                "time_against_baseline": summary["solve_seconds"] / baseline["solve_seconds"]}
        if "objective" in summary:
            price_gap = np.abs(nodal_prices(summary_path.parent, row_blocks) - baseline_prices)
            line |= {"objective_gap_MCHF": (summary["objective"] - baseline["objective"]) / 1e6,
                     "price_gap_median": np.median(price_gap), "price_gap_p99": np.quantile(price_gap, 0.99),
                     "price_gap_max": price_gap.max(), "max_row_violation": summary["max_row_violation"]}
        table.append(line)
    print(pd.DataFrame(table).round(5).to_string(index=False))


if __name__ == "__main__":
    main()
