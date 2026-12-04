"""Energy targets that stay valid when every unit in them is fixed.

A target sums the potential of the units it covers. When none of them can be
built, the sum is a plain number and Pyomo refuses the comparison as a
"trivial Boolean", whether the target is met or not.
"""

import logging

from pyomo.core.expr.numvalue import NumericValue, is_constant, value
from pyomo.environ import Constraint

MWH_PER_TWH = 1e6


class TargetError(ValueError):
    """Base for errors raised while building CentIv's energy targets."""


class TargetUnreachable(TargetError):
    """No unit in the target can be built and the fixed potential falls short."""


def target_inequality(
    potential: NumericValue | float, target: float, target_name: str, base_mva: float
) -> NumericValue | tuple[int]:
    """Return `potential >= target` as a constraint body, or Constraint.Feasible.

    Both sides are in per unit of base_mva times hours. When `potential` holds no
    decision variable, it returns Pyomo's Constraint.Feasible marker (logged) if
    it meets the target, and raises TargetUnreachable otherwise.
    """
    if not is_constant(potential):
        return potential >= target
    fixed_potential = value(potential)
    target_twh = target * base_mva / MWH_PER_TWH
    fixed_potential_twh = fixed_potential * base_mva / MWH_PER_TWH
    if fixed_potential < target:
        raise TargetUnreachable(
            f"{target_name} of {target_twh:.3f} TWh is above the fixed potential "
            f"of {fixed_potential_twh:.3f} TWh, and no unit in it can be built."
        )
    logging.info(
        f"{target_name} of {target_twh:.3f} TWh is met by the fixed potential of "
        f"{fixed_potential_twh:.3f} TWh; no unit in it can be built, so the "
        f"constraint is skipped."
    )
    return Constraint.Feasible
