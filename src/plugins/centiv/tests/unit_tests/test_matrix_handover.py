import gurobipy
import pytest
from pyomo.environ import (
    Binary, ConcreteModel, Constraint, NonNegativeReals, Objective, RangeSet, Reals, Suffix, Var, inequality, value,
)
from pyomo.opt import SolverFactory
from pyomo.solvers.plugins.solvers.gurobi_direct import GurobiDirect

from src.plugins.centiv.cgep import matrix_handover

BARRIER_OPTIONS = {"Method": 2, "Crossover": 0, "BarConvTol": 1e-8, "Threads": 1}


def storage_model() -> ConcreteModel:
    """One storage unit and one line over six hours, with every kind of row CentIv writes."""
    model = ConcreteModel()
    model.dual = Suffix(direction=Suffix.IMPORT)
    model.Hours = RangeSet(0, 5)
    model.Generation = Var(model.Hours, within=NonNegativeReals)
    model.Level = Var(model.Hours, within=NonNegativeReals, bounds=(0, 40))
    model.Import = Var(model.Hours, within=Reals)
    model.NotUsed = Var(model.Hours, within=NonNegativeReals)
    model.GenerationLimit = Constraint(model.Hours, rule=lambda m, t: m.Generation[t] <= 12)
    model.LineLimit = Constraint(model.Hours, rule=lambda m, t: inequality(-3, m.Import[t], 4))
    model.LevelBalance = Constraint(
        model.Hours, rule=lambda m, t: m.Level[t] - 2 == m.Level[(t - 1) % 6] - m.Generation[t] + 6 + t % 2)
    model.Demand = Constraint(model.Hours, rule=lambda m, t: m.Generation[t] + m.Import[t] >= 5 + t)
    model.Cost = Objective(expr=sum((1 + t) * m for t, m in model.Generation.items())
                           + sum(3 * m for m in model.Import.values()) + 11)
    return model


class TestMatrixHandover:
    def test_build_gives_the_model_pyomo_gives(self) -> None:
        # Arrange
        pyomo_handover = GurobiDirect()
        pyomo_handover._set_instance(storage_model(), {"symbolic_solver_labels": True})

        # Act
        handover = matrix_handover.build(storage_model())

        # Assert: the fingerprint covers every coefficient, bound, sense and the row and column order
        assert handover.gurobi_model.Fingerprint == pyomo_handover._solver_model.Fingerprint

    def test_solve_loads_the_values_and_duals_pyomo_loads(self) -> None:
        # Arrange
        by_pyomo, by_matrix = storage_model(), storage_model()
        optimizer = SolverFactory("gurobi_direct")
        optimizer.options.update(BARRIER_OPTIONS)
        by_pyomo.solutions.load_from(optimizer.solve(by_pyomo, symbolic_solver_labels=True))

        # Act
        matrix_handover.solve(by_matrix, BARRIER_OPTIONS)

        # Assert
        assert value(by_matrix.Cost) == value(by_pyomo.Cost)
        for name in ("GenerationLimit", "LineLimit", "LevelBalance", "Demand"):
            for hour in by_matrix.Hours:
                by_matrix_dual = by_matrix.dual[getattr(by_matrix, name)[hour]]
                assert by_matrix_dual == by_pyomo.dual[getattr(by_pyomo, name)[hour]]

    def test_solve_leaves_a_variable_without_coefficients_empty(self) -> None:
        # Arrange
        model = storage_model()

        # Act
        matrix_handover.solve(model, BARRIER_OPTIONS)

        # Assert
        assert model.NotUsed[0].value is None

    def test_solve_infeasible_model_raises(self) -> None:
        # Arrange
        model = storage_model()
        model.TooMuch = Constraint(expr=model.Generation[0] >= 13)

        # Act / Assert
        with pytest.raises(matrix_handover.SolveNotOptimalError):
            matrix_handover.solve(model, BARRIER_OPTIONS)

    def test_build_with_fixed_variables_gives_the_model_pyomo_gives(self) -> None:
        # Arrange: hour 0 leaves a limit without variables, hour 2 a two-sided one
        by_pyomo, by_matrix = storage_model(), storage_model()
        for model in (by_pyomo, by_matrix):
            model.Generation[0].fix(3)
            model.Import[2].fix(1.5)
        pyomo_handover = GurobiDirect()
        pyomo_handover._set_instance(by_pyomo, {"symbolic_solver_labels": True})

        # Act
        handover = matrix_handover.build(by_matrix)

        # Assert
        assert handover.gurobi_model.Fingerprint == pyomo_handover._solver_model.Fingerprint

    def test_solve_keeps_the_value_of_a_fixed_variable(self) -> None:
        # Arrange
        model = storage_model()
        model.Generation[0].fix(3)

        # Act
        matrix_handover.solve(model, BARRIER_OPTIONS)

        # Assert
        assert model.Generation[0].value == 3

    def test_build_integer_variable_raises(self) -> None:
        # Arrange
        model = storage_model()
        model.IsBuilt = Var(within=Binary)

        # Act / Assert
        with pytest.raises(matrix_handover.HandoverError, match="IsBuilt"):
            matrix_handover.build(model)

    def test_export_writes_the_same_model(self, tmp_path) -> None:
        # Arrange
        handover = matrix_handover.build(storage_model())

        # Act
        matrix_handover.export(handover, tmp_path / "model")

        # Assert
        exported = gurobipy.read(str(tmp_path / "model" / "model.mps"))
        assert exported.Fingerprint == handover.gurobi_model.Fingerprint
