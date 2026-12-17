"""Solve one exported CentIv model with one changed setting, and record speed and solution quality.

Usage: python solve_exported_model.py MODEL_FOLDER RESULT_FOLDER [--set Name=Value ...] [--rescale] [--clean]
Needs only gurobipy, numpy and scipy, so any Gurobi version can be tested without Pyomo.
"""

from __future__ import annotations

import argparse
import json
import time
from dataclasses import dataclass
from pathlib import Path

import gurobipy
import numpy as np
import scipy.sparse

# What the round 2 runs used; every test changes one entry.
STUDY_OPTIONS: dict[str, float | int] = {
    "Threads": 8, "BarConvTol": 1e-6, "Method": 2, "Aggregate": 1, "Crossover": 0,
    "BarHomogeneous": -1, "NumericFocus": 1,
}
INTEGER_OPTIONS = {"Threads", "Method", "Aggregate", "Crossover", "BarHomogeneous", "NumericFocus", "ScaleFlag",
                   "BarIterLimit", "PreSparsify", "Presolve", "BarOrder", "PreDual", "BarCorrectors", "Seed"}
SCALING_PASSES = 4
SMALL_RIGHT_HAND_SIDE = 1e-4  # per unit, i.e. 10 kW or 10 kWh
PLACEHOLDER_RIGHT_HAND_SIDE = 1e8


@dataclass
class LinearProgram:
    matrix: scipy.sparse.csr_matrix
    senses: np.ndarray
    right_hand_sides: np.ndarray
    objective: np.ndarray
    objective_constant: float
    lower_bounds: np.ndarray
    upper_bounds: np.ndarray

    @classmethod
    def of(cls, model: gurobipy.Model) -> LinearProgram:
        lower_bounds, upper_bounds = np.array(model.getAttr("LB")), np.array(model.getAttr("UB"))
        lower_bounds[lower_bounds <= -gurobipy.GRB.INFINITY] = -np.inf
        upper_bounds[upper_bounds >= gurobipy.GRB.INFINITY] = np.inf
        return cls(model.getA().tocsr(), np.array(model.getAttr("Sense")), np.array(model.getAttr("RHS")),
                   np.array(model.getAttr("Obj")), model.ObjCon, lower_bounds, upper_bounds)

    def to_gurobi(self) -> gurobipy.Model:
        model = gurobipy.Model("rebuilt")
        columns = model.addMVar(len(self.objective), lb=self.lower_bounds, ub=self.upper_bounds, obj=self.objective)
        model.ObjCon = self.objective_constant
        model.addMConstr(self.matrix, columns, self.senses, self.right_hand_sides)
        model.update()
        return model


@dataclass
class Scaling:
    """x = columns * x_scaled and dual = rows * dual_scaled / objective, all factors powers of two."""

    rows: np.ndarray
    columns: np.ndarray
    objective: float


def find_scaling(program: LinearProgram) -> Scaling:
    """Geometric-mean scaling of rows and columns, then one factor each for the right-hand sides and the costs."""
    by_row = program.matrix.tocsr()
    by_column = program.matrix.tocsc()
    log_rows, log_columns = np.zeros(by_row.shape[0]), np.zeros(by_row.shape[1])
    for _ in range(SCALING_PASSES):
        log_rows = -_middle_exponent(np.log2(np.abs(by_row.data)) + log_columns[by_row.indices], by_row.indptr)
        log_columns = -_middle_exponent(np.log2(np.abs(by_column.data)) + log_rows[by_column.indices], by_column.indptr)
    log_rows, log_columns = np.round(log_rows), np.round(log_columns)
    shift = np.round(_median_exponent(program.right_hand_sides * np.exp2(log_rows)))
    log_rows, log_columns = log_rows - shift, log_columns + shift
    log_objective = -np.round(_median_exponent(program.objective * np.exp2(log_columns)))
    return Scaling(np.exp2(log_rows), np.exp2(log_columns), float(np.exp2(log_objective)))


def _middle_exponent(exponents: np.ndarray, starts: np.ndarray) -> np.ndarray:
    """Return (min + max) / 2 of each slice of `exponents`, 0 for an empty slice."""
    middle = np.zeros(len(starts) - 1)
    filled = np.diff(starts) > 0
    first = starts[:-1][filled]
    middle[filled] = (np.minimum.reduceat(exponents, first) + np.maximum.reduceat(exponents, first)) / 2
    return middle


def _median_exponent(numbers: np.ndarray) -> float:
    return float(np.median(np.log2(np.abs(numbers[numbers != 0]))))


def apply_scaling(program: LinearProgram, scaling: Scaling) -> LinearProgram:
    matrix = (scipy.sparse.diags(scaling.rows) @ program.matrix @ scipy.sparse.diags(scaling.columns)).tocsr()
    return LinearProgram(matrix, program.senses, program.right_hand_sides * scaling.rows,
                         program.objective * scaling.columns * scaling.objective,
                         program.objective_constant * scaling.objective,
                         program.lower_bounds / scaling.columns, program.upper_bounds / scaling.columns)


def clean(program: LinearProgram) -> LinearProgram:
    """Relax limits that are placeholders and set right-hand sides below 10 kW to zero; row order is kept."""
    right_hand_sides = program.right_hand_sides.copy()
    placeholder = (program.senses == "<") & (right_hand_sides >= PLACEHOLDER_RIGHT_HAND_SIDE)
    small = (right_hand_sides != 0) & (np.abs(right_hand_sides) < SMALL_RIGHT_HAND_SIDE)
    keep = scipy.sparse.diags((~placeholder).astype(float))
    right_hand_sides[placeholder | small] = 0.0
    print(f"clean: {placeholder.sum()} placeholder rows emptied, {small.sum()} small right-hand sides set to 0", flush=True)
    matrix = (keep @ program.matrix).tocsr()
    matrix.eliminate_zeros()
    return LinearProgram(matrix, program.senses, right_hand_sides, program.objective, program.objective_constant,
                         program.lower_bounds, program.upper_bounds)


def solution_quality(program: LinearProgram, values: np.ndarray, duals: np.ndarray) -> dict[str, float]:
    """Largest violations, always measured on the original, unscaled model."""
    excess = program.matrix @ values - program.right_hand_sides
    violation = np.where(program.senses == "=", np.abs(excess), np.where(program.senses == "<", excess, -excess))
    reduced_costs = program.objective - program.matrix.T @ duals
    at_no_lower = np.isneginf(program.lower_bounds)
    at_no_upper = np.isposinf(program.upper_bounds)
    dual_violation = np.maximum(np.where(at_no_upper, -reduced_costs, 0), np.where(at_no_lower, reduced_costs, 0))
    return {
        "objective": float(program.objective @ values + program.objective_constant),
        "max_row_violation": float(max(violation.max(), 0)),
        "max_bound_violation": float(max((program.lower_bounds - values).max(), (values - program.upper_bounds).max(), 0)),
        "max_dual_violation": float(max(dual_violation.max(), 0)),
    }


def read_option(text: str) -> tuple[str, float | int]:
    name, setting = text.split("=", 1)
    return name, int(setting) if name in INTEGER_OPTIONS else float(setting)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model_folder", type=Path)
    parser.add_argument("result_folder", type=Path)
    parser.add_argument("--set", action="append", default=[], type=read_option, dest="changes", metavar="Name=Value")
    parser.add_argument("--rescale", action="store_true")
    parser.add_argument("--clean", action="store_true")
    parser.add_argument("--fingerprint", help="stop unless the model read has this Gurobi fingerprint")
    arguments = parser.parse_args()
    arguments.result_folder.mkdir(parents=True, exist_ok=False)

    environment = gurobipy.Env(empty=True)
    environment.setParam("LogFile", str(arguments.result_folder / "gurobi.log"))
    environment.start()
    started = time.perf_counter()
    model = gurobipy.read(str(arguments.model_folder / "model.mps"), env=environment)
    read_seconds = time.perf_counter() - started
    fingerprint = f"0x{model.Fingerprint & 0xFFFFFFFF:08x}"
    if arguments.fingerprint and fingerprint != arguments.fingerprint:
        raise SystemExit(f"model fingerprint is {fingerprint}, expected {arguments.fingerprint}")

    original = LinearProgram.of(model)
    scaling = None
    if arguments.clean or arguments.rescale:
        changed = clean(original) if arguments.clean else original
        if arguments.rescale:
            scaling = find_scaling(changed)
            changed = apply_scaling(changed, scaling)
        model = changed.to_gurobi()
        model.setParam("LogFile", str(arguments.result_folder / "gurobi.log"))
        del changed
    options = {**STUDY_OPTIONS, **dict(arguments.changes)}
    for name, setting in options.items():
        model.setParam(name, setting)
        # setParam only prints a warning for a name it does not know
        if (parameter := model.getParamInfo(name)) is None or parameter[2] != setting:
            raise SystemExit(f"Gurobi did not take {name} = {setting}")
    model.optimize()

    summary = {
        "gurobi": ".".join(map(str, gurobipy.gurobi.version())), "options": options, "rescale": arguments.rescale,
        "clean": arguments.clean, "fingerprint": fingerprint, "read_seconds": read_seconds, "status": model.Status,
        "solve_seconds": model.Runtime, "work_units": model.Work, "iterations": model.BarIterCount,
    }
    if model.SolCount:
        values, duals = np.array(model.getAttr("X")), np.array(model.getAttr("Pi"))
        if scaling is not None:
            values, duals = scaling.columns * values, scaling.rows * duals / scaling.objective
        summary |= solution_quality(original, values, duals)
        np.savez(arguments.result_folder / "solution.npz", values=values, duals=duals)
    (arguments.result_folder / "summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
