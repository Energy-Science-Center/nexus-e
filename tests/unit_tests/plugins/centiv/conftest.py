"""Skip the CentIv tests marked requires_gurobi when gurobipy cannot start, e.g. without a licence."""

import gurobipy
import pytest


def _gurobi_starts() -> bool:
    """Return whether gurobipy can start an environment, which needs a usable licence."""
    try:
        gurobipy.Env().dispose()
    except gurobipy.GurobiError:
        return False
    return True


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Mark every requires_gurobi test as skipped when Gurobi cannot start."""
    if not any(item.get_closest_marker("requires_gurobi") for item in items) or _gurobi_starts():
        return
    skip_without_gurobi = pytest.mark.skip(reason="needs a Gurobi licence")
    for item in items:
        if item.get_closest_marker("requires_gurobi"):
            item.add_marker(skip_without_gurobi)
