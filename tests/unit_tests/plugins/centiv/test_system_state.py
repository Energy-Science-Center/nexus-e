from types import SimpleNamespace

import pytest
from pyomo.opt import SolverStatus, TerminationCondition

from plugins.centiv.cgep.create_scenario_fast import Config
import plugins.centiv.cgep.system_state as system_state
from plugins.centiv.cgep.system_state import DEFAULT_RESOLVE_SOLVER_OPTIONS, DEFAULT_SOLVER_OPTIONS, SystemState

# The Gurobi settings on master before they became configurable, except BarConvTol (1e-4 there).
EXPECTED_OPTIONS = {
    "Threads": 2, "BarConvTol": 1e-6, "Method": 2, "Aggregate": 1, "Crossover": 0,
    "BarHomogeneous": -1, "NumericFocus": 1,
}
SOLVES = [
    ("solve_linear", "set_objective_function", "test_2018.ilp"),
    ("solve_linear_LP", "set_objective_function_LP", "test_2018_LP.ilp"),
]


def solver_options_used(monkeypatch, solve_method, objective_method, **kwargs):
    state = SystemState(1, 1)
    getattr(state, objective_method)(0)
    results = SimpleNamespace(solver=SimpleNamespace(
        status=SolverStatus.ok, termination_condition=TerminationCondition.optimal,
    ))
    solver = SimpleNamespace(options={}, solve=lambda *args, **kw: results)
    monkeypatch.setattr(system_state, "SolverFactory", lambda name: solver)
    monkeypatch.setattr(state.model.solutions, "load_from", lambda result: None)
    getattr(state, solve_method)(threads=2, **kwargs)
    return solver.options


@pytest.mark.parametrize(("solve_method", "objective_method", "result_file"), SOLVES)
def test_both_solves_use_the_default_solver_options(monkeypatch, solve_method, objective_method, result_file):
    used = solver_options_used(monkeypatch, solve_method, objective_method)
    assert used == {**EXPECTED_OPTIONS, "ResultFile": result_file}


@pytest.mark.parametrize(("solve_method", "objective_method", "result_file"), SOLVES)
def test_solver_options_replace_single_defaults(monkeypatch, solve_method, objective_method, result_file):
    overrides = {"BarConvTol": 1e-8, "NumericFocus": 3, "ScaleFlag": 2}
    used = solver_options_used(monkeypatch, solve_method, objective_method, options=overrides)
    assert used == {**EXPECTED_OPTIONS, "ResultFile": result_file, **overrides}
    assert DEFAULT_SOLVER_OPTIONS["BarConvTol"] == DEFAULT_RESOLVE_SOLVER_OPTIONS["BarConvTol"] == 1e-6


def test_config_uses_the_default_solver_options_unless_a_study_sets_them():
    config = Config()
    assert config.solver_options == config.resolve_solver_options == {}
    assert Config().solver_options is not config.solver_options


class TestSolverParameters:
    def test_overrides_replace_single_defaults_after_the_thread_count(self) -> None:
        # Arrange
        defaults = {"Method": 2, "BarConvTol": 1e-4}
        overrides = {"BarConvTol": 1e-8}

        # Act
        parameters = system_state.solver_parameters(4, defaults, overrides)

        # Assert
        assert parameters == {"Threads": 4, "Method": 2, "BarConvTol": 1e-8}

    def test_without_overrides_gives_the_defaults(self) -> None:
        # Arrange
        defaults = {"Method": 2}

        # Act
        parameters = system_state.solver_parameters(4, defaults, None)

        # Assert
        assert parameters == {"Threads": 4, "Method": 2}
