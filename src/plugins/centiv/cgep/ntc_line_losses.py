"""Losses on NTC lines, behind Config.force_line_losses_ntc (off by default).

Each NTC line with a loss factor above zero carries a forward and a backward flow, each
non-negative and within its own limit (rateA forward, rateA2 backward); their difference
is the line's ActivePower. The bus a flow is delivered to receives (1 - loss factor) of it.
"""

import logging
from collections import defaultdict
from dataclasses import dataclass

import numpy as np
from pyomo.core.expr.numvalue import NumericValue
from pyomo.environ import ConcreteModel, Constraint, NonNegativeReals, Param, Set, Var, value


class NtcLineLossError(ValueError):
    """Base of every force_line_losses_ntc failure: a bad value in the line data or in the run setup."""


class LossesWithCandidateLines(NtcLineLossError):
    """Transmission expansion planning builds its own line model, which has no NTC losses."""


class LossesWithSingleElectricNode(NtcLineLossError):
    """The single-node CH balance sums the border lines itself, without NTC losses."""


class InvalidLossFactor(NtcLineLossError):
    """An NTC line's loss factor is missing or outside [0, 1)."""


class WinterImportAfterLossesWithoutLosses(NtcLineLossError):
    """winter_net_import_after_line_losses is on but force_line_losses_ntc is off."""


class BorderLineNotFromSwissSide(NtcLineLossError):
    """A line the winter import limit counts does not start at a bus that a Swiss line reaches."""


@dataclass(frozen=True)
class LossyLinesByBus:
    """Lossy NTC lines grouped by the bus their flow is delivered to."""

    forward_into: dict[int, list[int]]
    """bus -> lines ending there; their forward flow is delivered to it."""
    backward_into: dict[int, list[int]]
    """bus -> lines starting there; their backward flow is delivered to it."""

    def lost_into(self, model: ConcreteModel, bus: int, hour: int) -> NumericValue | int:
        """Return the power (per unit) lost on the lossy lines delivering into the bus; 0 where none do."""
        return (sum(model.NTCLossFactor[line] * model.NTCFlowForward[line, hour]
                    for line in self.forward_into.get(bus, []))
                + sum(model.NTCLossFactor[line] * model.NTCFlowBackward[line, hour]
                      for line in self.backward_into.get(bus, [])))


def loss_factor_by_lossy_line(lines: list[dict[str, object]], ntc_line_ids: list[int],
                              candidate_line_ids: list[int]) -> dict[int, float]:
    """Return the loss factor of each NTC line whose `loss_factor` is above zero, by line id.

    Raises LossesWithCandidateLines when the network has candidate lines, and InvalidLossFactor
    for a factor that is missing or outside [0, 1): a factor of 1 or more delivers nothing."""
    if candidate_line_ids:
        raise LossesWithCandidateLines(
            f"force_line_losses_ntc = True, but the network has the candidate lines {candidate_line_ids}: "
            f"transmission expansion planning does not model NTC line losses.")
    loss_factor = {}
    lossless_line_names = []
    for line_id in ntc_line_ids:
        line = lines[line_id]
        factor = line['loss_factor']
        if factor is None or not 0 <= factor < 1:  # NaN, an empty cell, fails the range too
            raise InvalidLossFactor(
                f"NTC line {line['LineName']} has loss_factor {factor}; force_line_losses_ntc "
                f"needs a value in [0, 1) on every NTC line.")
        if factor > 0:
            loss_factor[line_id] = float(factor)
        else:
            lossless_line_names.append(line['LineName'])
    logging.info(f"force_line_losses_ntc: {len(loss_factor)} NTC lines lose energy; "
                 f"{len(lossless_line_names)} are lossless: {lossless_line_names}")
    return loss_factor


def add_directional_flows(model: ConcreteModel, loss_factor: dict[int, float], line_start: list[int],
                          line_end: list[int]) -> LossyLinesByBus:
    """Split each lossy line's ActivePower into a forward and a backward flow, each within its own limit.

    Needs the line limits that DC_PowerFlow_TrafoFlex.set_line adds; adds nothing without lossy lines.
    Returns the lines grouped by the bus each direction delivers to, for the nodal balance."""
    if not loss_factor:
        return LossyLinesByBus(forward_into={}, backward_into={})
    lossy_lines = sorted(loss_factor)
    model.LossyNTCLines = Set(initialize=lossy_lines, within=model.Lines)
    model.NTCLossFactor = Param(model.LossyNTCLines, initialize=loss_factor)
    model.NTCFlowForward = Var(model.LossyNTCLines, model.TimePeriods, within=NonNegativeReals)
    model.NTCFlowBackward = Var(model.LossyNTCLines, model.TimePeriods, within=NonNegativeReals)
    model.NTCFlowForwardLimitCon = Constraint(
        model.LossyNTCLines, model.TimePeriods,
        rule=lambda _, line, hour: model.NTCFlowForward[line, hour] <= model.line_power_limit_forward_direction[line])
    model.NTCFlowBackwardLimitCon = Constraint(
        model.LossyNTCLines, model.TimePeriods,
        rule=lambda _, line, hour: model.NTCFlowBackward[line, hour] <= model.line_power_limit_backward_direction[line])
    model.NTCNetFlowCon = Constraint(
        model.LossyNTCLines, model.TimePeriods,
        rule=lambda _, line, hour: (model.ActivePower[line, hour]
                                    == model.NTCFlowForward[line, hour] - model.NTCFlowBackward[line, hour]))

    forward_into: defaultdict[int, list[int]] = defaultdict(list)
    backward_into: defaultdict[int, list[int]] = defaultdict(list)
    for line in lossy_lines:
        forward_into[line_end[line]].append(line)
        backward_into[line_start[line]].append(line)
    return LossyLinesByBus(forward_into=dict(forward_into), backward_into=dict(backward_into))


def require_border_lines_start_on_swiss_side(lines: list[dict[str, object]], border_line_ids: list[int]) -> None:
    """Raise BorderLineNotFromSwissSide unless every counted border line starts at a bus that a line from a Swiss
    bus reaches: net_export_at_line_start measures at the start bus, so that bus must be the Swiss side."""
    buses_reached_from_switzerland = (
        {line['ToBusName'] for line in lines if line['FromCountry'] == 'CH' and line['ToCountry'] != 'CH'}
        | {line['FromBusName'] for line in lines if line['ToCountry'] == 'CH' and line['FromCountry'] != 'CH'})
    lines_not_from_swiss_side = [lines[line_id]['LineName'] for line_id in border_line_ids
                                 if lines[line_id]['FromBusName'] not in buses_reached_from_switzerland]
    if lines_not_from_swiss_side:
        raise BorderLineNotFromSwissSide(
            f"winter_net_import_after_line_losses = True counts imports at the start bus of each border line, but "
            f"these border lines do not start at a bus reached from Switzerland: {lines_not_from_swiss_side}")


def net_export_at_line_start(model: ConcreteModel, loss_factor: dict[int, float], line: int,
                             hour: int) -> NumericValue:
    """Return the power (per unit) leaving the line's start bus minus the power the line delivers to it.

    A lossy NTC line takes its forward flow from its start bus in full and delivers (1 - loss factor) of its
    backward flow to it; a line without a loss factor counts its ActivePower."""
    if line in loss_factor:
        return model.NTCFlowForward[line, hour] - (1 - loss_factor[line]) * model.NTCFlowBackward[line, hour]
    return model.ActivePower[line, hour]


def hourly_losses_per_unit(model: ConcreteModel, line: int) -> np.ndarray:
    """Return the power (per unit) lost on a lossy NTC line in each modelled hour, both directions."""
    return np.array([value(model.NTCLossFactor[line]
                           * (model.NTCFlowForward[line, hour] + model.NTCFlowBackward[line, hour]))
                     for hour in model.TimePeriods])
