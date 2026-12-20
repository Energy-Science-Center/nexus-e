"""Tests for ntc_line_losses: NTC lines that deliver (1 - loss factor) of their flow, in either direction.

Most tests read the rows Pyomo builds. TestSolvedTwoBusMarket solves CentIv's own two-bus model through
the matrix hand-over to Gurobi, with rescaling off and on, as a run does."""

import math
import re

import pytest
from pyomo.core.expr.numvalue import NumericValue
from pyomo.environ import ConcreteModel, Constraint, Param, RangeSet, Set, Var, value
from pyomo.repn import generate_standard_repn

from plugins.centiv.cgep import matrix_handover, ntc_line_losses
from plugins.centiv.cgep.dc_pf_trafo_flex import DC_PowerFlow_TrafoFlex
from plugins.centiv.cgep.ntc_line_losses import (
    BorderLineNotFromSwissSide, InvalidLossFactor, LossesWithCandidateLines, LossyLinesByBus,
)
from plugins.centiv.cgep.system_state import SystemState

# Three lines on three buses: 0 -> 1 and 2 -> 0 lose energy, 1 -> 2 does not.
LINE_START = [0, 1, 2]
LINE_END = [1, 2, 0]
LOSS_FACTOR = {0: 0.1, 2: 0.2}
FORWARD_LIMIT = {0: 5.0, 1: 6.0, 2: 7.0}
BACKWARD_LIMIT = {0: 3.0, 1: 4.0, 2: 2.0}
HOURS = 2

# Two buses joined by NTC line 0 from bus 0 to bus 1; powers in per unit, costs per unit of power.
TWO_BUS_LOSS_FACTOR = 0.1
FORWARD_LIMIT_PU = 2.0
BACKWARD_LIMIT_PU = 1.0
GENERATOR_LIMIT_PU = 5.0
CHEAP_COST = 10.0
DEAR_COST = 50.0
LOST_LOAD_COST = 1000.0
BASE_MVA = 100.0


def three_line_model() -> ConcreteModel:
    """Return the parts of DC_PowerFlow_TrafoFlex that add_directional_flows reads, as set_line leaves them."""
    model = ConcreteModel()
    model.Lines = Set(initialize=[0, 1, 2])
    model.TimePeriods = RangeSet(0, HOURS - 1)
    model.ActivePower = Var(model.Lines, model.TimePeriods)
    model.line_power_limit_forward_direction = Param(model.Lines, initialize=FORWARD_LIMIT)
    model.line_power_limit_backward_direction = Param(model.Lines, initialize=BACKWARD_LIMIT)
    return model


def coefficient_by_variable_name(expression: NumericValue) -> dict[str, float]:
    """Return {variable name: coefficient} of a linear expression; constants are left out."""
    linear_form = generate_standard_repn(expression)
    return {variable.name: coefficient
            for variable, coefficient in zip(linear_form.linear_vars, linear_form.linear_coefs)}


def ntc_line(name: str, loss_factor: float | None) -> dict[str, object]:
    """Return a line row as DataImport reads it from the database, with only the fields the losses read."""
    return {'LineName': name, 'loss_factor': loss_factor}


def line_between_buses(name: str, from_bus: str, to_bus: str, from_country: str, to_country: str) -> dict[str, object]:
    """Return a line row as DataImport reads it from the database, with only the fields the border check reads."""
    return {'LineName': name, 'FromBusName': from_bus, 'ToBusName': to_bus,
            'FromCountry': from_country, 'ToCountry': to_country}


def two_bus_market(demand_pu: dict[int, float], cost_per_unit: dict[int, float],
                   ntc_loss_factor: dict[int, float]) -> ConcreteModel:
    """Return CentIv's market on buses 0 and 1, joined by NTC line 0 from bus 0 to bus 1; generator g is at bus g."""
    state = SystemState(num_generators=2, num_snaphots=1)
    power_flow = DC_PowerFlow_TrafoFlex(state, num_nodes=2, lines=[0], no_load_shift_buses=[0, 1],
                                        ntc_loss_factor=ntc_loss_factor, count_winter_imports_after_line_losses=False)
    power_flow.set_dc_bus(bus_demand={bus: [demand_pu[bus] * BASE_MVA] for bus in (0, 1)}, slack_bus=0,
                          baseMVA=BASE_MVA)
    # An NTC line has no reactance; set_line takes one for every line
    power_flow.set_line(reactance={0: 1.0}, tap_ratio={0: 1.0},
                        line_power_limit_forward_direction={0: FORWARD_LIMIT_PU},
                        line_power_limit_backward_direction={0: BACKWARD_LIMIT_PU}, type={0: 'NTC'})
    power_flow.connect_buses(line_start=[0], line_end=[1], type=['NTC'], gen_nodes=[0, 1], loss_factor=[0.0])
    model = state.model
    model.GeneratorLimit = Constraint(
        model.Generators, model.TimePeriods,
        rule=lambda _, generator, hour: model.PowerGenerated[generator, hour] <= GENERATOR_LIMIT_PU)
    model.NoConsumption = Constraint(
        model.Generators, model.TimePeriods,
        rule=lambda _, generator, hour: model.PowerConsumed[generator, hour] == 0)
    state.set_objective_function(
        sum(cost_per_unit[generator] * model.PowerGenerated[generator, 0] for generator in (0, 1))
        + LOST_LOAD_COST * sum(model.LostLoad[bus, 0] for bus in (0, 1)))
    return model


def price(model: ConcreteModel, bus: int) -> float:
    """Return the bus's price per unit of power: the dual of its nodal balance in the only hour."""
    return model.dual[model.NodalConstraint[bus, 0]]


class TestLossFactorByLossyLine:
    def test_keeps_only_lines_with_a_factor_above_zero(self) -> None:
        # Arrange
        lines = [ntc_line('any_lossy_line', 0.1), ntc_line('any_lossless_line', 0.0), ntc_line('any_other', 0.25)]

        # Act
        loss_factor = ntc_line_losses.loss_factor_by_lossy_line(lines, ntc_line_ids=[0, 1, 2], candidate_line_ids=[])

        # Assert
        assert loss_factor == {0: 0.1, 2: 0.25}

    def test_reads_only_the_lines_named_as_ntc(self) -> None:
        # Arrange: line 1 is not in the NTC list, so its factor of 0.5 is not read
        lines = [ntc_line('any_ntc_line', 0.1), ntc_line('any_ac_line', 0.5)]

        # Act
        loss_factor = ntc_line_losses.loss_factor_by_lossy_line(lines, ntc_line_ids=[0], candidate_line_ids=[])

        # Assert
        assert loss_factor == {0: 0.1}

    def test_candidate_lines_raise(self) -> None:
        # Arrange
        expected_message = ("force_line_losses_ntc = True, but the network has the candidate lines [7]: "
                            "transmission expansion planning does not model NTC line losses.")

        # Act & Assert
        with pytest.raises(LossesWithCandidateLines, match=re.escape(expected_message)):
            ntc_line_losses.loss_factor_by_lossy_line([ntc_line('any_line', 0.1)], ntc_line_ids=[0],
                                                      candidate_line_ids=[7])

    @pytest.mark.parametrize("factor", [None, math.nan, -0.01, 1.0, 1.5])
    def test_a_factor_missing_or_outside_zero_to_one_raises_naming_the_line(self, factor: float | None) -> None:
        # Arrange: NaN is how pandas hands over an empty database cell; a factor of 1.0 would deliver nothing
        lines = [ntc_line('any_line_with_a_bad_factor', factor)]
        expected_message = (f"NTC line any_line_with_a_bad_factor has loss_factor {factor}; force_line_losses_ntc "
                            f"needs a value in [0, 1) on every NTC line.")

        # Act & Assert
        with pytest.raises(InvalidLossFactor, match=re.escape(expected_message)):
            ntc_line_losses.loss_factor_by_lossy_line(lines, ntc_line_ids=[0], candidate_line_ids=[])


class TestAddDirectionalFlows:
    def test_each_direction_is_capped_by_its_own_limit(self) -> None:
        # Arrange
        model = three_line_model()

        # Act
        ntc_line_losses.add_directional_flows(model, LOSS_FACTOR, LINE_START, LINE_END)

        # Assert
        for line in LOSS_FACTOR:
            for hour in range(HOURS):
                forward_limit_row = model.NTCFlowForwardLimitCon[line, hour]
                backward_limit_row = model.NTCFlowBackwardLimitCon[line, hour]
                assert coefficient_by_variable_name(forward_limit_row.body) == {f'NTCFlowForward[{line},{hour}]': 1}
                assert value(forward_limit_row.upper) == FORWARD_LIMIT[line]
                assert coefficient_by_variable_name(backward_limit_row.body) == {f'NTCFlowBackward[{line},{hour}]': 1}
                assert value(backward_limit_row.upper) == BACKWARD_LIMIT[line]

    def test_net_flow_is_forward_minus_backward(self) -> None:
        # Arrange
        model = three_line_model()

        # Act
        ntc_line_losses.add_directional_flows(model, LOSS_FACTOR, LINE_START, LINE_END)

        # Assert: ActivePower - forward + backward == 0, up to the sign Pyomo puts on the row
        for line in LOSS_FACTOR:
            for hour in range(HOURS):
                net_flow_row = model.NTCNetFlowCon[line, hour]
                row_coefficients = coefficient_by_variable_name(net_flow_row.body)
                row_sign = row_coefficients[f'ActivePower[{line},{hour}]']
                assert {name: coefficient * row_sign for name, coefficient in row_coefficients.items()} == {
                    f'ActivePower[{line},{hour}]': 1, f'NTCFlowForward[{line},{hour}]': -1,
                    f'NTCFlowBackward[{line},{hour}]': 1}
                assert value(net_flow_row.lower) == value(net_flow_row.upper) == 0

    def test_only_lossy_lines_get_directional_flows(self) -> None:
        # Arrange
        model = three_line_model()

        # Act
        ntc_line_losses.add_directional_flows(model, LOSS_FACTOR, LINE_START, LINE_END)

        # Assert
        assert sorted(model.LossyNTCLines) == sorted(LOSS_FACTOR)

    def test_groups_lines_by_the_bus_each_direction_delivers_to(self) -> None:
        # Arrange
        model = three_line_model()

        # Act
        lossy_lines_by_bus = ntc_line_losses.add_directional_flows(model, LOSS_FACTOR, LINE_START, LINE_END)

        # Assert: forward flow ends at the line's end bus, backward flow at its start bus
        assert lossy_lines_by_bus == LossyLinesByBus(forward_into={1: [0], 0: [2]}, backward_into={0: [0], 2: [2]})

    def test_without_lossy_lines_adds_nothing_to_the_model(self) -> None:
        # Arrange
        model = three_line_model()
        component_names_before = [component.name for component in model.component_objects()]

        # Act
        lossy_lines_by_bus = ntc_line_losses.add_directional_flows(model, {}, LINE_START, LINE_END)

        # Assert
        assert [component.name for component in model.component_objects()] == component_names_before
        assert lossy_lines_by_bus == LossyLinesByBus(forward_into={}, backward_into={})


class TestLossyLinesByBus:
    def test_each_bus_loses_the_factor_of_every_flow_delivered_to_it(self) -> None:
        # Arrange
        model = three_line_model()
        lossy_lines_by_bus = ntc_line_losses.add_directional_flows(model, LOSS_FACTOR, LINE_START, LINE_END)

        # Act
        lost_power_by_bus = {bus: coefficient_by_variable_name(lossy_lines_by_bus.lost_into(model, bus, 1))
                             for bus in (0, 1, 2)}

        # Assert: bus 0 gets line 2's forward flow and line 0's backward flow
        assert lost_power_by_bus == {0: {'NTCFlowForward[2,1]': 0.2, 'NTCFlowBackward[0,1]': 0.1},
                                     1: {'NTCFlowForward[0,1]': 0.1},
                                     2: {'NTCFlowBackward[2,1]': 0.2}}

    def test_a_bus_no_lossy_line_delivers_to_loses_nothing(self) -> None:
        # Arrange
        model = three_line_model()
        lossy_lines_by_bus = LossyLinesByBus(forward_into={}, backward_into={})

        # Act
        lost_power = lossy_lines_by_bus.lost_into(model, 0, 0)

        # Assert
        assert lost_power == 0


class TestNetExportAtLineStart:
    @pytest.mark.parametrize("line", sorted(LOSS_FACTOR))
    def test_lossy_line_takes_forward_flow_in_full_and_delivers_backward_flow_after_its_loss(self, line: int) -> None:
        # Arrange
        model = three_line_model()
        ntc_line_losses.add_directional_flows(model, LOSS_FACTOR, LINE_START, LINE_END)

        # Act
        net_export = ntc_line_losses.net_export_at_line_start(model, LOSS_FACTOR, line, 0)

        # Assert
        assert coefficient_by_variable_name(net_export) == pytest.approx(
            {f'NTCFlowForward[{line},0]': 1.0, f'NTCFlowBackward[{line},0]': -(1 - LOSS_FACTOR[line])})

    def test_line_without_a_loss_factor_counts_its_net_flow(self) -> None:
        # Arrange: line 1 has no loss factor
        model = three_line_model()
        ntc_line_losses.add_directional_flows(model, LOSS_FACTOR, LINE_START, LINE_END)

        # Act
        net_export = ntc_line_losses.net_export_at_line_start(model, LOSS_FACTOR, 1, 0)

        # Assert
        assert coefficient_by_variable_name(net_export) == {'ActivePower[1,0]': 1}


class TestRequireBorderLinesStartOnSwissSide:
    def test_line_starting_at_a_bus_a_swiss_line_reaches_passes(self) -> None:
        # Arrange: CH_any_bus -> FR_X_any (a Swiss line), then FR_X_any -> FR_any (the counted border line)
        lines = [line_between_buses('any_swiss_line', 'CH_any_bus', 'FR_X_any', 'CH', 'FR'),
                 line_between_buses('any_border_line', 'FR_X_any', 'FR_any', 'FR', 'FR')]

        # Act
        ntc_line_losses.require_border_lines_start_on_swiss_side(lines, border_line_ids=[1])

        # Assert: no exception was raised

    def test_line_starting_abroad_raises_naming_it(self) -> None:
        # Arrange: the counted line runs from the neighbour's bus to the bus Switzerland reaches
        lines = [line_between_buses('any_swiss_line', 'CH_any_bus', 'FR_X_any', 'CH', 'FR'),
                 line_between_buses('any_reversed_border_line', 'FR_any', 'FR_X_any', 'FR', 'FR')]
        expected_message = ("winter_net_import_after_line_losses = True counts imports at the start bus of each "
                            "border line, but these border lines do not start at a bus reached from Switzerland: "
                            "['any_reversed_border_line']")

        # Act & Assert
        with pytest.raises(BorderLineNotFromSwissSide, match=re.escape(expected_message)):
            ntc_line_losses.require_border_lines_start_on_swiss_side(lines, border_line_ids=[1])


class TestHourlyLossesPerUnit:
    def test_adds_both_directions_times_the_factor(self) -> None:
        # Arrange
        model = three_line_model()
        ntc_line_losses.add_directional_flows(model, LOSS_FACTOR, LINE_START, LINE_END)
        for hour, (forward_flow, backward_flow) in enumerate([(4.0, 0.0), (1.0, 2.0)]):
            model.NTCFlowForward[2, hour].value = forward_flow
            model.NTCFlowBackward[2, hour].value = backward_flow

        # Act
        hourly_losses = ntc_line_losses.hourly_losses_per_unit(model, 2)

        # Assert
        assert hourly_losses == pytest.approx([LOSS_FACTOR[2] * 4.0, LOSS_FACTOR[2] * (1.0 + 2.0)])


@pytest.mark.requires_gurobi
@pytest.mark.parametrize("rescale", [False, True])
class TestSolvedTwoBusMarket:
    def test_sending_bus_makes_up_the_losses(self, rescale: bool) -> None:
        # Arrange: the cheap generator at bus 0 serves the demand at bus 1
        demand_at_bus_1 = 1.0
        model = two_bus_market(demand_pu={0: 0.0, 1: demand_at_bus_1}, cost_per_unit={0: CHEAP_COST, 1: DEAR_COST},
                               ntc_loss_factor={0: TWO_BUS_LOSS_FACTOR})

        # Act
        matrix_handover.solve(model, solver_options={}, rescale=rescale)

        # Assert
        assert value(model.PowerGenerated[0, 0]) == pytest.approx(demand_at_bus_1 / (1 - TWO_BUS_LOSS_FACTOR))
        assert value(model.ActivePower[0, 0]) == pytest.approx(value(model.NTCFlowForward[0, 0]))

    def test_receiving_price_is_the_sending_price_over_one_minus_the_factor(self, rescale: bool) -> None:
        # Arrange
        model = two_bus_market(demand_pu={0: 0.0, 1: 1.0}, cost_per_unit={0: CHEAP_COST, 1: DEAR_COST},
                               ntc_loss_factor={0: TWO_BUS_LOSS_FACTOR})

        # Act
        matrix_handover.solve(model, solver_options={}, rescale=rescale)

        # Assert
        assert price(model, 0) == pytest.approx(CHEAP_COST)
        assert price(model, 1) == pytest.approx(CHEAP_COST / (1 - TWO_BUS_LOSS_FACTOR))

    def test_a_full_line_delivers_its_limit_less_the_losses(self, rescale: bool) -> None:
        # Arrange: the demand at bus 1 is more than the line can bring
        demand_at_bus_1 = 3.0
        model = two_bus_market(demand_pu={0: 0.0, 1: demand_at_bus_1}, cost_per_unit={0: CHEAP_COST, 1: DEAR_COST},
                               ntc_loss_factor={0: TWO_BUS_LOSS_FACTOR})

        # Act
        matrix_handover.solve(model, solver_options={}, rescale=rescale)

        # Assert: the dear generator covers the rest and sets the receiving price
        assert value(model.NTCFlowForward[0, 0]) == pytest.approx(FORWARD_LIMIT_PU)
        assert value(model.PowerGenerated[1, 0]) == pytest.approx(
            demand_at_bus_1 - FORWARD_LIMIT_PU * (1 - TWO_BUS_LOSS_FACTOR))
        assert price(model, 1) == pytest.approx(DEAR_COST)

    def test_backward_flow_loses_the_same_factor(self, rescale: bool) -> None:
        # Arrange: the cheap generator at bus 1 serves the demand at bus 0, below the backward limit
        demand_at_bus_0 = 0.5
        model = two_bus_market(demand_pu={0: demand_at_bus_0, 1: 0.0}, cost_per_unit={0: DEAR_COST, 1: CHEAP_COST},
                               ntc_loss_factor={0: TWO_BUS_LOSS_FACTOR})

        # Act
        matrix_handover.solve(model, solver_options={}, rescale=rescale)

        # Assert
        assert value(model.NTCFlowBackward[0, 0]) == pytest.approx(demand_at_bus_0 / (1 - TWO_BUS_LOSS_FACTOR))
        assert value(model.NTCFlowForward[0, 0]) == pytest.approx(0.0)
        assert price(model, 0) == pytest.approx(CHEAP_COST / (1 - TWO_BUS_LOSS_FACTOR))

    def test_backward_flow_stops_at_the_backward_limit(self, rescale: bool) -> None:
        # Arrange: the demand at bus 0 is more than the backward limit can bring
        demand_at_bus_0 = 2.0
        model = two_bus_market(demand_pu={0: demand_at_bus_0, 1: 0.0}, cost_per_unit={0: DEAR_COST, 1: CHEAP_COST},
                               ntc_loss_factor={0: TWO_BUS_LOSS_FACTOR})

        # Act
        matrix_handover.solve(model, solver_options={}, rescale=rescale)

        # Assert
        assert value(model.NTCFlowBackward[0, 0]) == pytest.approx(BACKWARD_LIMIT_PU)
        assert value(model.PowerGenerated[0, 0]) == pytest.approx(
            demand_at_bus_0 - BACKWARD_LIMIT_PU * (1 - TWO_BUS_LOSS_FACTOR))

    def test_without_lossy_lines_both_buses_share_one_price(self, rescale: bool) -> None:
        # Arrange
        demand_at_bus_1 = 1.0
        model = two_bus_market(demand_pu={0: 0.0, 1: demand_at_bus_1}, cost_per_unit={0: CHEAP_COST, 1: DEAR_COST},
                               ntc_loss_factor={})

        # Act
        matrix_handover.solve(model, solver_options={}, rescale=rescale)

        # Assert: the cheap generator sends exactly the demand
        assert value(model.PowerGenerated[0, 0]) == pytest.approx(demand_at_bus_1)
        assert price(model, 0) == pytest.approx(CHEAP_COST)
        assert price(model, 1) == pytest.approx(CHEAP_COST)
