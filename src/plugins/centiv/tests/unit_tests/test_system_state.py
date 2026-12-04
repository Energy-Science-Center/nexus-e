from types import SimpleNamespace

import pytest
from pyomo.opt import SolverStatus, TerminationCondition

# Package imports: create_scenario_fast uses relative imports, and system_state must be the
# same module object that create_scenario_fast uses, so that the monkeypatch reaches it.
from src.plugins.centiv.cgep import system_state
from src.plugins.centiv.cgep.create_scenario_fast import Config
from src.plugins.centiv.cgep.system_state import SystemState

# Gurobi settings the two linear solves hard-coded before they became configurable;
# written out so that a change of the defaults fails these tests on purpose.
PREVIOUS_SOLVE_LINEAR_OPTIONS = {
    "Threads": 2, "BarConvTol": 1e-4, "Method": 2, "Aggregate": 1, "Crossover": 0,
    "BarHomogeneous": -1, "NumericFocus": 1, "ResultFile": "test_2018.ilp",
}
PREVIOUS_SOLVE_LINEAR_LP_OPTIONS = {
    **PREVIOUS_SOLVE_LINEAR_OPTIONS, "ResultFile": "test_2018_LP.ilp",
}
# Replaces one default and adds a parameter that has no default.
OVERRIDES = {"BarConvTol": 1e-6, "ScaleFlag": 2}


@pytest.fixture
def fake_solver(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """Stand-in for Gurobi that records the options it receives and reports an optimal solve."""
    optimal = SimpleNamespace(solver=SimpleNamespace(
        status=SolverStatus.ok, termination_condition=TerminationCondition.optimal,
    ))
    solver = SimpleNamespace(options={}, solve=lambda *args, **kwargs: optimal)
    monkeypatch.setattr(system_state, "SolverFactory", lambda name: solver)
    return solver


@pytest.fixture
def state(monkeypatch: pytest.MonkeyPatch) -> SystemState:
    """Smallest model the solve methods accept: constant objectives, nothing to load back."""
    state = SystemState(1, 1)
    state.set_objective_function(0)
    state.set_objective_function_LP(0)
    monkeypatch.setattr(state.model.solutions, "load_from", lambda results: None)
    return state


def test_solve_linear_without_options_keeps_previous_settings(
    fake_solver: SimpleNamespace, state: SystemState,
) -> None:
    # Arrange: fixtures replace Gurobi by a recorder

    # Act
    state.solve_linear(threads=2)

    # Assert
    assert fake_solver.options == PREVIOUS_SOLVE_LINEAR_OPTIONS


def test_solve_linear_LP_without_options_keeps_previous_settings(
    fake_solver: SimpleNamespace, state: SystemState,
) -> None:
    # Arrange: fixtures replace Gurobi by a recorder

    # Act
    state.solve_linear_LP(threads=2)

    # Assert
    assert fake_solver.options == PREVIOUS_SOLVE_LINEAR_LP_OPTIONS


def test_solve_linear_options_replace_only_the_named_settings(
    fake_solver: SimpleNamespace, state: SystemState,
) -> None:
    # Arrange: fixtures replace Gurobi by a recorder

    # Act
    state.solve_linear(threads=2, options=OVERRIDES)

    # Assert
    assert fake_solver.options == {**PREVIOUS_SOLVE_LINEAR_OPTIONS, **OVERRIDES}


def test_solve_linear_LP_options_replace_only_the_named_settings(
    fake_solver: SimpleNamespace, state: SystemState,
) -> None:
    # Arrange: fixtures replace Gurobi by a recorder

    # Act
    state.solve_linear_LP(threads=2, options=OVERRIDES)

    # Assert
    assert fake_solver.options == {**PREVIOUS_SOLVE_LINEAR_LP_OPTIONS, **OVERRIDES}


def test_config_sets_no_solver_options_unless_a_playlist_does() -> None:
    # Arrange: a Config with every field at its default

    # Act
    config = Config()

    # Assert
    assert config.solver_options == {}
    assert config.resolve_solver_options == {}
