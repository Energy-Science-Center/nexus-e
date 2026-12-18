"""Hand a linear Pyomo model to Gurobi as one sparse matrix, and read values and duals back.

Pyomo's gurobi_direct adds each variable and constraint with its own Python call and keeps
five lookup tables per row. Building the matrix first gives Gurobi the same model (same
order, same numbers) with a fraction of the calls. On request the rows and columns are
rescaled by powers of two before Gurobi sees them, and values and duals scaled back.
"""

from __future__ import annotations

import logging
import math
import time
from array import array
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import gurobipy
import numpy as np
import pandas as pd
import scipy.sparse
from pyomo.environ import ConcreteModel, Constraint, Objective, Var, minimize, value
from pyomo.repn import generate_standard_repn

logger = logging.getLogger(__name__)

_LESS_EQUAL, _GREATER_EQUAL, _EQUAL = (ord(sense) for sense in "<>=")
SCALING_PASSES = 4
"""Rounds of alternating row and column scaling, as in the speed tests of December 2026."""


class HandoverError(ValueError):
    """The Pyomo model holds something the matrix hand-over does not support."""


class SolveNotOptimalError(RuntimeError):
    """Gurobi ended without an optimal solution."""


@dataclass
class Scaling:
    """Power-of-two factors: value = columns * scaled value, dual = rows * scaled dual / objective."""

    rows: np.ndarray
    columns: np.ndarray
    objective: float


@dataclass(frozen=True)
class SolveReport:
    """Gurobi's figures for an optimal solve, for selected_stats.csv. The objective is in the model's
    own units, also when the matrix was rescaled."""

    runtime_s: float
    barrier_iterations: int
    objective: float


@dataclass
class Handover:
    """The Gurobi model with the Pyomo objects behind its columns and rows, in order.

    Columns past `len(variables)` are the slack columns of two-sided constraints. `matrix` is the
    matrix Gurobi holds, so it is rescaled when `scaling` is set."""

    gurobi_model: gurobipy.Model
    matrix: scipy.sparse.csr_matrix
    variables: list
    constraints: list
    scaling: Scaling | None = None


def build(model: ConcreteModel, rescale: bool = False) -> Handover:
    """Return the Gurobi twin of a linear, continuous Pyomo model, rescaled if asked."""
    started = time.perf_counter()
    variables, column_of, lower_bounds, upper_bounds = _collect_variables(model)
    variables_done = time.perf_counter()
    rows = _collect_rows(model, column_of)
    rows_done = time.perf_counter()

    n_slacks = len(rows.slack_rows)
    n_columns = len(variables) + n_slacks
    matrix = scipy.sparse.csr_matrix(
        (np.frombuffer(rows.coefficients), np.frombuffer(rows.columns, dtype=np.int64),
         np.frombuffer(rows.row_starts, dtype=np.int64)),
        shape=(len(rows.constraints), len(variables)))
    if n_slacks:
        slack_columns = scipy.sparse.csr_matrix(
            (np.ones(n_slacks), (np.frombuffer(rows.slack_rows, dtype=np.int64), np.arange(n_slacks))),
            shape=(len(rows.constraints), n_slacks))
        matrix = scipy.sparse.hstack([matrix, slack_columns], format="csr")

    objective = _objective_vector(model, column_of, n_columns)
    lower = np.concatenate([np.frombuffer(lower_bounds), np.zeros(n_slacks)])
    upper = np.concatenate([np.frombuffer(upper_bounds), np.frombuffer(rows.slack_widths)])
    right_hand_sides = np.frombuffer(rows.right_hand_sides)
    objective_coefficients, objective_constant = objective.coefficients, objective.constant
    scaling = None
    if rescale:
        scaling = find_scaling(matrix, right_hand_sides, objective_coefficients)
        matrix = _scaled_matrix(matrix, scaling)
        right_hand_sides = right_hand_sides * scaling.rows
        objective_coefficients = objective_coefficients * scaling.columns * scaling.objective
        objective_constant = objective_constant * scaling.objective
        lower, upper = lower / scaling.columns, upper / scaling.columns
    scaled = time.perf_counter()

    gurobi_model = gurobipy.Model(model.name)
    columns = gurobi_model.addMVar(n_columns, lb=lower, ub=upper, obj=objective_coefficients)
    gurobi_model.ObjCon = objective_constant
    senses = np.frombuffer(bytes(rows.senses), dtype="S1").astype("U1")
    gurobi_model.addMConstr(matrix, columns, senses, right_hand_sides)
    gurobi_model.update()
    logger.info("matrix hand-over: %d rows, %d columns, %d nonzeros; variables %.0f s, rows %.0f s, "
                "scaling %.0f s, Gurobi %.0f s",
                gurobi_model.NumConstrs, gurobi_model.NumVars, gurobi_model.NumNZs, variables_done - started,
                rows_done - variables_done, scaled - rows_done, time.perf_counter() - scaled)
    return Handover(gurobi_model, matrix, variables, rows.constraints, scaling)


def find_scaling(matrix: scipy.sparse.csr_matrix, right_hand_sides: np.ndarray, objective: np.ndarray) -> Scaling:
    """Geometric-mean scaling of rows and columns, then one common factor for the right-hand sides
    and one for the costs. Stored zeros in `matrix` are left out."""
    by_column = matrix.tocsc()
    log_rows, log_columns = np.zeros(matrix.shape[0]), np.zeros(matrix.shape[1])
    for _ in range(SCALING_PASSES):
        log_rows = -_middle_exponent(_exponents(matrix.data) + log_columns[matrix.indices], matrix.indptr)
        log_columns = -_middle_exponent(_exponents(by_column.data) + log_rows[by_column.indices], by_column.indptr)
    log_rows, log_columns = np.round(log_rows), np.round(log_columns)
    shift = np.round(_median_exponent(right_hand_sides * np.exp2(log_rows)))
    log_rows, log_columns = log_rows - shift, log_columns + shift
    log_objective = -np.round(_median_exponent(objective * np.exp2(log_columns)))
    scaling = Scaling(np.exp2(log_rows), np.exp2(log_columns), float(np.exp2(log_objective)))
    logger.info("rescaling: rows by 2^%d to 2^%d, columns by 2^%d to 2^%d, costs by 2^%d",
                log_rows.min(), log_rows.max(), log_columns.min(), log_columns.max(), log_objective)
    return scaling


def solve(model: ConcreteModel, solver_options: Mapping[str, float | int | str], rescale: bool = False) -> SolveReport:
    """Solve `model`, store its values and its `dual` suffix, and return Gurobi's figures; raise unless
    it is optimal."""
    handover = build(model, rescale)
    gurobi_model = handover.gurobi_model
    for name, setting in solver_options.items():
        gurobi_model.setParam(name, setting)
    gurobi_model.optimize()
    if gurobi_model.Status != gurobipy.GRB.OPTIMAL:
        raise SolveNotOptimalError(f"Gurobi ended with status {gurobi_model.Status}")
    load_solution(handover, model)
    cost_factor = 1.0 if handover.scaling is None else handover.scaling.objective
    return SolveReport(gurobi_model.Runtime, gurobi_model.BarIterCount, gurobi_model.ObjVal / cost_factor)


def load_solution(handover: Handover, model: ConcreteModel) -> None:
    """Write the values of every used variable and the dual of every constraint into `model`.

    As with gurobi_direct, a variable without a coefficient is left as it was, and the duals of an
    earlier solve are cleared first: a row switched off since then has no dual."""
    started = time.perf_counter()
    n_variables = len(handover.variables)
    has_coefficient = np.diff(handover.matrix.tocsc().indptr)[:n_variables] > 0
    has_coefficient |= np.array(handover.gurobi_model.getAttr("Obj"))[:n_variables] != 0
    values = handover.gurobi_model.getAttr("X")
    duals = handover.gurobi_model.getAttr("Pi")
    if handover.scaling is not None:
        values = (np.array(values) * handover.scaling.columns).tolist()
        duals = (np.array(duals) * handover.scaling.rows / handover.scaling.objective).tolist()
    for variable, is_used, solved_value in zip(handover.variables, has_coefficient, values):
        if is_used:
            variable.value = solved_value
            variable.stale = False
    model.dual.clear_all_values()
    for constraint, dual in zip(handover.constraints, duals):
        model.dual[constraint] = dual
    logger.info("solution loaded in %.0f s", time.perf_counter() - started)


def export(handover: Handover, folder: Path) -> None:
    """Write the model as `model.mps`, with `rows.csv` and `columns.csv`: one line per Pyomo
    block with its first index, its size and its number ranges."""
    folder.mkdir(parents=True, exist_ok=True)
    started = time.perf_counter()
    _row_blocks(handover).to_csv(folder / "rows.csv", index=False)
    _column_blocks(handover).to_csv(folder / "columns.csv", index=False)
    logger.info("block tables written in %.0f s", time.perf_counter() - started)
    started = time.perf_counter()
    handover.gurobi_model.write(str(folder / "model.mps"))
    fingerprint = f"0x{handover.gurobi_model.Fingerprint & 0xFFFFFFFF:08x}"
    (folder / "fingerprint.txt").write_text(fingerprint)
    logger.info("model.mps written in %.0f s; fingerprint %s", time.perf_counter() - started, fingerprint)


@dataclass
class _Rows:
    coefficients: array
    columns: array
    row_starts: array
    right_hand_sides: array
    senses: bytearray
    constraints: list
    slack_rows: array
    slack_widths: array


@dataclass
class _ObjectiveVector:
    coefficients: np.ndarray
    constant: float


def _collect_variables(model: ConcreteModel) -> tuple[list, dict[int, int], array, array]:
    variables: list = []
    column_of: dict[int, int] = {}
    lower_bounds, upper_bounds = array("d"), array("d")
    for variable in model.component_data_objects(ctype=Var, descend_into=True, active=True, sort=True):
        if not variable.is_continuous():
            raise HandoverError(f"{variable.name} is not continuous")
        column_of[id(variable)] = len(variables)
        variables.append(variable)
        if variable.fixed:
            # As gurobi_direct: a column locked to the value, which the rows hold as a constant.
            lower_bounds.append(value(variable))
            upper_bounds.append(value(variable))
            continue
        lower_bounds.append(value(variable.lb) if variable.has_lb() else -math.inf)
        upper_bounds.append(value(variable.ub) if variable.has_ub() else math.inf)
    return variables, column_of, lower_bounds, upper_bounds


def _collect_rows(model: ConcreteModel, column_of: dict[int, int]) -> _Rows:
    rows = _Rows(array("d"), array("q"), array("q", [0]), array("d"), bytearray(), [], array("q"), array("d"))
    for constraint in model.component_data_objects(ctype=Constraint, descend_into=True, active=True, sort=True):
        has_lower, has_upper = constraint.has_lb(), constraint.has_ub()
        if not has_lower and not has_upper:
            continue
        expression = generate_standard_repn(constraint.body, quadratic=False)
        if not expression.is_linear():
            raise HandoverError(f"{constraint.name} is not linear")
        rows.coefficients.extend(expression.linear_coefs)
        rows.columns.extend([column_of[id(variable)] for variable in expression.linear_vars])
        rows.row_starts.append(len(rows.coefficients))
        if constraint.equality:
            rows.senses.append(_EQUAL)
            bound = value(constraint.lower)
        elif has_lower and has_upper:
            # Gurobi's own form of a two-sided row: body + slack = upper, 0 <= slack <= upper - lower.
            rows.senses.append(_EQUAL)
            bound = value(constraint.upper)
            rows.slack_rows.append(len(rows.constraints))
            rows.slack_widths.append(bound - value(constraint.lower))
        elif has_upper:
            rows.senses.append(_LESS_EQUAL)
            bound = value(constraint.upper)
        else:
            rows.senses.append(_GREATER_EQUAL)
            bound = value(constraint.lower)
        rows.right_hand_sides.append(bound - expression.constant)
        rows.constraints.append(constraint)
    return rows


def _objective_vector(model: ConcreteModel, column_of: dict[int, int], n_columns: int) -> _ObjectiveVector:
    objectives = list(model.component_data_objects(ctype=Objective, descend_into=True, active=True))
    if len(objectives) != 1 or objectives[0].sense != minimize:
        raise HandoverError(f"expected one active objective to minimise, got {len(objectives)}")
    expression = generate_standard_repn(objectives[0].expr, quadratic=False)
    if not expression.is_linear():
        raise HandoverError("the objective is not linear")
    coefficients = np.zeros(n_columns)
    for coefficient, variable in zip(expression.linear_coefs, expression.linear_vars):
        coefficients[column_of[id(variable)]] += value(coefficient)
    return _ObjectiveVector(coefficients, value(expression.constant))


def _scaled_matrix(matrix: scipy.sparse.csr_matrix, scaling: Scaling) -> scipy.sparse.csr_matrix:
    row_of_entry = np.repeat(np.arange(matrix.shape[0]), np.diff(matrix.indptr))
    factors = scaling.rows[row_of_entry] * scaling.columns[matrix.indices]
    return scipy.sparse.csr_matrix((matrix.data * factors, matrix.indices, matrix.indptr), shape=matrix.shape)


def _exponents(coefficients: np.ndarray) -> np.ndarray:
    """Return log2 of each magnitude, NaN for a stored zero."""
    exponents = np.full(coefficients.shape, np.nan)
    nonzero = coefficients != 0
    exponents[nonzero] = np.log2(np.abs(coefficients[nonzero]))
    return exponents


def _middle_exponent(exponents: np.ndarray, starts: np.ndarray) -> np.ndarray:
    """Return (smallest + largest) / 2 of each slice of `exponents`, ignoring NaN; 0 for a slice
    without numbers, which leaves that row or column as it is."""
    middle = np.zeros(len(starts) - 1)
    filled = np.diff(starts) > 0
    first = starts[:-1][filled]
    middle[filled] = (np.fmin.reduceat(exponents, first) + np.fmax.reduceat(exponents, first)) / 2
    return np.nan_to_num(middle, nan=0.0)


def _median_exponent(numbers: np.ndarray) -> float:
    """Return the median log2 magnitude of the nonzero numbers; 0, i.e. no shift, when there are none."""
    nonzero = numbers[numbers != 0]
    return float(np.median(np.log2(np.abs(nonzero)))) if nonzero.size else 0.0


def _block_starts(components: list) -> list[tuple[str, int, int]]:
    """Return (block name, first index, size) of each run of components with the same parent."""
    blocks: list[tuple[str, int, int]] = []
    first, parent = 0, None
    for position, component in enumerate(components):
        if component.parent_component() is not parent:
            if parent is not None:
                blocks.append((parent.name, first, position - first))
            first, parent = position, component.parent_component()
    if parent is not None:
        blocks.append((parent.name, first, len(components) - first))
    return blocks


def _magnitudes(numbers: np.ndarray) -> tuple[float, float]:
    """Return the smallest and largest nonzero finite magnitude, NaN when there is none."""
    sizes = np.abs(numbers[np.isfinite(numbers) & (numbers != 0)])
    return (float(sizes.min()), float(sizes.max())) if sizes.size else (math.nan, math.nan)


def _row_blocks(handover: Handover) -> pd.DataFrame:
    right_hand_sides = np.array(handover.gurobi_model.getAttr("RHS"))
    n_variables = len(handover.variables)
    starts, coefficients = handover.matrix.indptr, handover.matrix.data
    slack_entries_before = np.concatenate([[0], np.cumsum(handover.matrix.indices >= n_variables)])
    table = []
    for name, first, size in _block_starts(handover.constraints):
        slack_entries = np.diff(slack_entries_before[starts[first:first + size + 1]])
        nonzeros_per_row = np.diff(starts[first:first + size + 1]) - slack_entries
        block_rhs = right_hand_sides[first:first + size]
        coefficient_range = _magnitudes(coefficients[starts[first]:starts[first + size]])
        rhs_range = _magnitudes(block_rhs)
        table.append({"block": name, "first_row": first, "rows": size, "nonzeros": int(nonzeros_per_row.sum()),
                      "empty_rows": int((nonzeros_per_row == 0).sum()),
                      "single_column_rows": int((nonzeros_per_row == 1).sum()),
                      "two_sided_rows": int(slack_entries.sum()),
                      "zero_rhs_rows": int((block_rhs == 0).sum()),
                      "coefficient_min": coefficient_range[0], "coefficient_max": coefficient_range[1],
                      "rhs_min": rhs_range[0], "rhs_max": rhs_range[1]})
    return pd.DataFrame(table)


def _column_blocks(handover: Handover) -> pd.DataFrame:
    objective = np.array(handover.gurobi_model.getAttr("Obj"))
    upper_bounds = np.array(handover.gurobi_model.getAttr("UB"))
    upper_bounds[upper_bounds >= gurobipy.GRB.INFINITY] = np.inf
    entries_per_column = np.diff(handover.matrix.tocsc().indptr)
    table = []
    for name, first, size in _block_starts(handover.variables):
        span = slice(first, first + size)
        objective_range, bound_range = _magnitudes(objective[span]), _magnitudes(upper_bounds[span])
        table.append({"block": name, "first_column": first, "columns": size,
                      "unused_columns": int(((entries_per_column[span] == 0) & (objective[span] == 0)).sum()),
                      "objective_min": objective_range[0], "objective_max": objective_range[1],
                      "upper_bound_min": bound_range[0], "upper_bound_max": bound_range[1]})
    return pd.DataFrame(table)
