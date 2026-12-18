import gurobipy
import numpy as np
import pytest
import scipy.sparse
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


def kilowatt_model() -> ConcreteModel:
    """storage_model with the demand rows in kW and the costs a thousand times larger, so rescaling changes it."""
    model = storage_model()
    model.del_component(model.Demand)
    model.del_component(model.Cost)
    model.Demand = Constraint(
        model.Hours, rule=lambda m, t: 1000 * (m.Generation[t] + m.Import[t]) >= 1000 * (5 + t))
    model.Cost = Objective(expr=1000 * (sum((1 + t) * m for t, m in model.Generation.items())
                                        + sum(3 * m for m in model.Import.values()) + 11))
    return model


def largest_row_violation(model: ConcreteModel) -> float:
    """Return how far the loaded values break the worst row of `model`."""
    violations = [0.0]
    for row in model.component_data_objects(ctype=Constraint, active=True):
        if row.has_lb():
            violations.append(value(row.lower) - value(row.body))
        if row.has_ub():
            violations.append(value(row.body) - value(row.upper))
    return max(violations)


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

    def test_rescaled_solve_loads_the_duals_and_cost_of_the_unscaled_solve(self) -> None:
        # Arrange: the duals of this model are unique, its values are not
        unscaled, rescaled = kilowatt_model(), kilowatt_model()
        matrix_handover.solve(unscaled, BARRIER_OPTIONS)

        # Act
        matrix_handover.solve(rescaled, BARRIER_OPTIONS, rescale=True)

        # Assert
        assert value(rescaled.Cost) == pytest.approx(value(unscaled.Cost), rel=1e-9)
        for unscaled_row, rescaled_row in zip(unscaled.component_data_objects(ctype=Constraint),
                                              rescaled.component_data_objects(ctype=Constraint)):
            assert rescaled.dual[rescaled_row] == pytest.approx(unscaled.dual[unscaled_row], abs=1e-6)

    def test_rescaled_solve_loads_values_that_meet_every_row(self) -> None:
        # Arrange
        model = kilowatt_model()

        # Act
        matrix_handover.solve(model, BARRIER_OPTIONS, rescale=True)

        # Assert
        assert largest_row_violation(model) < 1e-6

    def test_rescaled_gurobi_objective_is_the_cost_times_the_cost_factor(self) -> None:
        # Arrange
        handover = matrix_handover.build(kilowatt_model(), rescale=True)
        for name, setting in BARRIER_OPTIONS.items():
            handover.gurobi_model.setParam(name, setting)

        # Act
        handover.gurobi_model.optimize()

        # Assert: 162,000 is the cost of kilowatt_model
        assert handover.gurobi_model.ObjVal / handover.scaling.objective == pytest.approx(162_000, rel=1e-9)

    def test_build_without_rescaling_keeps_the_model_unchanged(self) -> None:
        # Arrange
        plain = matrix_handover.build(kilowatt_model())

        # Act
        rescaled = matrix_handover.build(kilowatt_model(), rescale=True)

        # Assert
        assert plain.scaling is None
        assert rescaled.gurobi_model.Fingerprint != plain.gurobi_model.Fingerprint


class TestFindScaling:
    def test_gives_powers_of_two_that_even_out_the_coefficients(self) -> None:
        # Arrange: one row in kW and one in GW
        matrix = scipy.sparse.csr_matrix(np.array([[1000.0, 3000.0], [0.002, 0.001]]))

        # Act
        scaling = matrix_handover.find_scaling(matrix, np.array([500.0, 0.5]), np.array([1.0, 2.0]))

        # Assert
        factors = np.concatenate([scaling.rows, scaling.columns, [scaling.objective]])
        assert np.array_equal(np.log2(factors), np.round(np.log2(factors)))
        scaled = np.abs((scipy.sparse.diags(scaling.rows) @ matrix @ scipy.sparse.diags(scaling.columns)).data)
        assert scaled.max() / scaled.min() < 8

    def test_centres_the_right_hand_sides_and_the_costs_on_one(self) -> None:
        # Arrange
        matrix = scipy.sparse.csr_matrix(np.array([[1.0, 2.0], [1.0, 0.0], [0.0, 1.0]]))
        right_hand_sides, costs = np.array([4e5, 1e6, 2e6]), np.array([3e-4, 1e-3])

        # Act
        scaling = matrix_handover.find_scaling(matrix, right_hand_sides, costs)

        # Assert: the median sits within a factor of 2^0.5 of one
        assert abs(np.median(np.log2(right_hand_sides * scaling.rows))) <= 0.5
        assert abs(np.median(np.log2(costs * scaling.columns * scaling.objective))) <= 0.5

    def test_leaves_out_a_stored_zero(self) -> None:
        # Arrange: the same matrix with and without a stored zero in the first row
        without_zero = scipy.sparse.csr_matrix(np.array([[4.0, 0.0], [0.5, 2.0]]))
        with_zero = scipy.sparse.csr_matrix(
            (np.array([4.0, 0.0, 0.5, 2.0]), np.array([0, 1, 0, 1]), np.array([0, 2, 4])), shape=(2, 2))
        right_hand_sides, costs = np.array([1.0, 2.0]), np.array([1.0, 1.0])

        # Act
        scaling = matrix_handover.find_scaling(with_zero, right_hand_sides, costs)

        # Assert
        expected = matrix_handover.find_scaling(without_zero, right_hand_sides, costs)
        assert np.array_equal(scaling.rows, expected.rows)
        assert np.array_equal(scaling.columns, expected.columns)
