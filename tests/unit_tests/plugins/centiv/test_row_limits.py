from pyomo.environ import ConcreteModel, Var

from plugins.centiv.cgep.row_limits import between


class TestBetween:
    def test_equal_limits_give_an_equality_row(self) -> None:
        # Arrange
        model = ConcreteModel()
        model.Level = Var()

        # Act
        row = between(5.0, model.Level, 5.0)

        # Assert: Pyomo reads a pair (value, body) as body == value
        assert row == (5.0, model.Level)

    def test_different_limits_give_a_two_sided_row(self) -> None:
        # Arrange
        model = ConcreteModel()
        model.Level = Var()

        # Act
        row = between(-1.0, model.Level, 4.0)

        # Assert: Pyomo reads a triple (lower, body, upper) as lower <= body <= upper
        assert row == (-1.0, model.Level, 4.0)
