from pathlib import Path

import pandas as pd
import pytest
from pyomo.environ import Constraint
from pyomo.opt import SolverFactory

# Package import: save_results uses relative imports.
from src.plugins.centiv.cgep import matrix_handover
from src.plugins.centiv.cgep.save_results import saveSelectedStats
from src.plugins.centiv.cgep.system_state import SystemState

RUN_SETTINGS = {"last_stage": "operation"}


def read_selected_stats(folder: Path) -> pd.Series:
    """Return selected_stats.csv as one text value per statistic, as the file holds it."""
    return pd.read_csv(folder / "selected_stats.csv", index_col=0, dtype=str)["Value"]


class TestSaveSelectedStats:
    def test_writes_the_figures_of_a_matrix_handover_solve(self, tmp_path: Path) -> None:
        # Arrange
        state = SystemState(1, 1)
        report = matrix_handover.SolveReport(runtime_s=12.5, barrier_iterations=69, objective=162_000.0)

        # Act
        saveSelectedStats(state, {}, str(tmp_path), RUN_SETTINGS, handover_report=report)

        # Assert: the hand-over returns a report only for an optimal solve
        stats = read_selected_stats(tmp_path)
        assert stats["Termination_Condition"] == "optimal"
        assert stats["Solver_Status"] == "ok"
        assert float(stats["solve_time"]) == report.runtime_s
        assert int(stats["barrier_iterations"]) == report.barrier_iterations
        assert float(stats["Objective_Value"]) == report.objective

    def test_writes_the_solve_time_of_a_pyomo_solve(self, tmp_path: Path) -> None:
        # Arrange: a solve through Pyomo leaves its results on the SystemState, as solve_linear_LP does
        state = SystemState(1, 1)
        state.model.Need = Constraint(expr=state.model.PowerGenerated[0, 0] >= 1)
        state.set_objective_function_LP(state.model.PowerGenerated[0, 0])
        state.results = SolverFactory("gurobi_direct").solve(state.model)

        # Act
        saveSelectedStats(state, {}, str(tmp_path), RUN_SETTINGS, handover_report=None)

        # Assert
        stats = read_selected_stats(tmp_path)
        assert stats["Termination_Condition"] == "optimal"
        assert float(stats["solve_time"]) == pytest.approx(state.results.solver.wallclock_time, rel=1e-12)
