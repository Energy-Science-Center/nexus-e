"""Hand a linear Pyomo model to Gurobi as one sparse matrix, and read values and duals back.

Pyomo's gurobi_direct adds each variable and constraint with its own Python call and keeps
five lookup tables per row. Building the matrix first gives Gurobi the same model (same
order, same numbers) with a fraction of the calls.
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


class HandoverError(ValueError):
    """The Pyomo model holds something the matrix hand-over does not support."""


class SolveNotOptimalError(RuntimeError):
    """Gurobi ended without an optimal solution."""


@dataclass
class Handover:
    """The Gurobi model with the Pyomo objects behind its columns and rows, in order.

    Columns past `len(variables)` are the slack columns of two-sided constraints."""

    gurobi_model: gurobipy.Model
    matrix: scipy.sparse.csr_matrix
    variables: list
    constraints: list


def build(model: ConcreteModel) -> Handover:
    """Return the Gurobi twin of a linear, continuous Pyomo model."""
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
    gurobi_model = gurobipy.Model(model.name)
    columns = gurobi_model.addMVar(
        n_columns,
        lb=np.concatenate([np.frombuffer(lower_bounds), np.zeros(n_slacks)]),
        ub=np.concatenate([np.frombuffer(upper_bounds), np.frombuffer(rows.slack_widths)]),
        obj=objective.coefficients)
    gurobi_model.ObjCon = objective.constant
    senses = np.frombuffer(bytes(rows.senses), dtype="S1").astype("U1")
    gurobi_model.addMConstr(matrix, columns, senses, np.frombuffer(rows.right_hand_sides))
    gurobi_model.update()
    logger.info("matrix hand-over: %d rows, %d columns, %d nonzeros; variables %.0f s, rows %.0f s, Gurobi %.0f s",
                gurobi_model.NumConstrs, gurobi_model.NumVars, gurobi_model.NumNZs,
                variables_done - started, rows_done - variables_done, time.perf_counter() - rows_done)
    return Handover(gurobi_model, matrix, variables, rows.constraints)


def solve(model: ConcreteModel, solver_options: Mapping[str, float | int | str]) -> None:
    """Solve `model` and store its values and its `dual` suffix; raise unless it is optimal."""
    handover = build(model)
    for name, setting in solver_options.items():
        handover.gurobi_model.setParam(name, setting)
    handover.gurobi_model.optimize()
    if handover.gurobi_model.Status != gurobipy.GRB.OPTIMAL:
        raise SolveNotOptimalError(f"Gurobi ended with status {handover.gurobi_model.Status}")
    load_solution(handover, model)


def load_solution(handover: Handover, model: ConcreteModel) -> None:
    """Write the values of every used variable and the dual of every constraint into `model`.

    A variable without a coefficient keeps no value, as with gurobi_direct."""
    started = time.perf_counter()
    n_variables = len(handover.variables)
    has_coefficient = np.diff(handover.matrix.tocsc().indptr)[:n_variables] > 0
    has_coefficient |= np.array(handover.gurobi_model.getAttr("Obj"))[:n_variables] != 0
    values = handover.gurobi_model.getAttr("X")
    for variable, is_used, solved_value in zip(handover.variables, has_coefficient, values):
        if is_used:
            variable.value = solved_value
            variable.stale = False
    duals = handover.gurobi_model.getAttr("Pi")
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
