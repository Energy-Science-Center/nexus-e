from pyomo.core.expr.numvalue import NumericValue


def between(
    lower: float, body: NumericValue, upper: float,
) -> tuple[float, NumericValue] | tuple[float, NumericValue, float]:
    """Return the Pyomo row lower <= body <= upper, or body == lower when both limits are equal.

    A chained inequality gives the same row, but Pyomo 5.6.1 then reads the call stack for every row."""
    return (lower, body) if lower == upper else (lower, body, upper)
