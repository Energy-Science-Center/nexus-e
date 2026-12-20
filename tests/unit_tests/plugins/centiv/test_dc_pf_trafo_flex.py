import pytest
from pyomo.core.expr.numvalue import NumericValue
from pyomo.environ import value
from pyomo.repn import generate_standard_repn

from plugins.centiv.cgep.dc_pf_trafo_flex import DC_PowerFlow_TrafoFlex, per_unit_by_hour
from plugins.centiv.cgep.model_year import FULL_YEAR_HOURS, HOURS_PER_DAY
from plugins.centiv.cgep.system_state import SystemState

AC_AND_NTC_LINE_START = [0, 1]
AC_AND_NTC_LINE_END = [1, 2]
AC_AND_NTC_LINE_TYPE = ['AC', 'NTC']

NTC_LOSS_FACTOR = 0.1
"""Loss factor of the NTC line from bus 0 to bus 1 in two_buses_joined_by_one_ntc_line."""

WINTER_HOURS = [*range(0, 90 * HOURS_PER_DAY), *range(FULL_YEAR_HOURS - 92 * HOURS_PER_DAY, FULL_YEAR_HOURS)]
"""Hours of January to March (90 days) and October to December (92 days) in a full year at hourly resolution."""
WINTER_NET_IMPORT_LIMIT_TWH = 5.0
BASE_MVA = 100.0


def coefficient_by_variable_name(expression: NumericValue) -> dict[str, float]:
    """Return {variable name: coefficient} of a linear expression; constants are left out."""
    linear_form = generate_standard_repn(expression)
    return {variable.name: coefficient
            for variable, coefficient in zip(linear_form.linear_vars, linear_form.linear_coefs)}


def three_buses_with_one_ac_and_one_ntc_line() -> DC_PowerFlow_TrafoFlex:
    """Return buses 0 and 1 joined by AC line 0 (reactance 0.5), buses 1 and 2 by NTC line 1; bus 2 injects
    (negative demand). Lines are set; the nodal balance is not built yet."""
    state = SystemState(num_generators=1, num_snaphots=1)
    power_flow = DC_PowerFlow_TrafoFlex(state, num_nodes=3, lines=[0, 1], no_load_shift_buses=[0, 1, 2],
                                        ntc_loss_factor={}, count_winter_imports_after_line_losses=False)
    power_flow.set_dc_bus_distIv_injection(bus_demand={0: [0.0], 1: [50.0], 2: [-20.0]}, slack_bus=0,
                                           baseMVA=100.0)
    power_flow.set_line(reactance={0: 0.5, 1: 1.0}, tap_ratio={0: 1.0, 1: 1.0},
                        line_power_limit_forward_direction={0: 2.0, 1: 2.0},
                        line_power_limit_backward_direction={0: 2.0, 1: 2.0},
                        type=dict(enumerate(AC_AND_NTC_LINE_TYPE)))
    return power_flow


def two_buses_joined_by_one_ntc_line(with_distiv_injection: bool,
                                     ntc_loss_factor: dict[int, float]) -> DC_PowerFlow_TrafoFlex:
    """Return buses 0 and 1 joined by NTC line 0 from bus 0 to bus 1, with the demand set as the balance of
    connect_buses_distIv_injection (True) or of connect_buses (False) needs it; the balance is not built yet."""
    state = SystemState(num_generators=1, num_snaphots=1)
    power_flow = DC_PowerFlow_TrafoFlex(state, num_nodes=2, lines=[0], no_load_shift_buses=[0, 1],
                                        ntc_loss_factor=ntc_loss_factor, count_winter_imports_after_line_losses=False)
    demand = {0: [0.0], 1: [50.0]}
    if with_distiv_injection:
        power_flow.set_dc_bus_distIv_injection(bus_demand=demand, slack_bus=0, baseMVA=100.0)
    else:
        power_flow.set_dc_bus(bus_demand=demand, slack_bus=0, baseMVA=100.0)
    power_flow.set_line(reactance={0: 1.0}, tap_ratio={0: 1.0}, line_power_limit_forward_direction={0: 2.0},
                        line_power_limit_backward_direction={0: 1.0}, type={0: 'NTC'})
    return power_flow


def one_lossy_ntc_line_over_a_year(count_winter_imports_after_line_losses: bool) -> DC_PowerFlow_TrafoFlex:
    """Return bus 0 (the Swiss side) and bus 1 joined by NTC line 0 with NTC_LOSS_FACTOR, over a full year at hourly
    resolution, with its nodal balance built as CentIv builds it before the winter import limit."""
    state = SystemState(num_generators=1, num_snaphots=FULL_YEAR_HOURS)
    power_flow = DC_PowerFlow_TrafoFlex(state, num_nodes=2, lines=[0], no_load_shift_buses=[0, 1],
                                        ntc_loss_factor={0: NTC_LOSS_FACTOR},
                                        count_winter_imports_after_line_losses=count_winter_imports_after_line_losses)
    power_flow.set_dc_bus(bus_demand={bus: [0.0] * FULL_YEAR_HOURS for bus in (0, 1)}, slack_bus=0, baseMVA=BASE_MVA)
    power_flow.set_line(reactance={0: 1.0}, tap_ratio={0: 1.0}, line_power_limit_forward_direction={0: 2.0},
                        line_power_limit_backward_direction={0: 1.0}, type={0: 'NTC'})
    power_flow.connect_buses(line_start=[0], line_end=[1], type=['NTC'], gen_nodes=[0], loss_factor=[0.0])
    return power_flow


class TestPerUnitByHour:
    def test_divides_each_hour_by_base_mva_and_gives_a_bus_without_profile_zeros(self) -> None:
        # Arrange
        power_MW = {7: {0: 50.0, 1: 150.0}}

        # Act
        per_unit = per_unit_by_hour(power_MW, bus_ids=[7, 8], n_hours=2, baseMVA=100.0)

        # Assert
        assert per_unit == {7: {0: 0.5, 1: 1.5}, 8: {0: 0.0, 1: 0.0}}


class TestConnectBuses:
    def test_each_bus_loses_the_factor_of_the_flow_delivered_to_it(self) -> None:
        # Arrange
        power_flow = two_buses_joined_by_one_ntc_line(with_distiv_injection=False, ntc_loss_factor={0: NTC_LOSS_FACTOR})

        # Act
        power_flow.connect_buses(line_start=[0], line_end=[1], type=['NTC'], gen_nodes=[0], loss_factor=[0.0])

        # Assert: forward flow is delivered to bus 1, backward flow to bus 0
        balance = power_flow.model.NodalConstraint
        assert coefficient_by_variable_name(balance[1, 0].body)['NTCFlowForward[0,0]'] == -NTC_LOSS_FACTOR
        assert coefficient_by_variable_name(balance[0, 0].body)['NTCFlowBackward[0,0]'] == -NTC_LOSS_FACTOR

    def test_without_lossy_lines_only_the_net_flow_enters_the_balance(self) -> None:
        # Arrange
        power_flow = two_buses_joined_by_one_ntc_line(with_distiv_injection=False, ntc_loss_factor={})

        # Act
        power_flow.connect_buses(line_start=[0], line_end=[1], type=['NTC'], gen_nodes=[0], loss_factor=[0.0])

        # Assert: the net flow leaves bus 0 (-1) and reaches bus 1 (+1) whole
        sending_coefficients = coefficient_by_variable_name(power_flow.model.NodalConstraint[0, 0].body)
        receiving_coefficients = coefficient_by_variable_name(power_flow.model.NodalConstraint[1, 0].body)
        assert not any(name.startswith('NTCFlow') for name in {**sending_coefficients, **receiving_coefficients})
        assert (sending_coefficients['ActivePower[0,0]'], receiving_coefficients['ActivePower[0,0]']) == (-1, 1)


class TestConnectBusesDistIvInjection:
    def test_builds_the_power_flow_rows_of_ac_lines_only(self) -> None:
        # Arrange: an NTC line has no susceptance, so its flow is not tied to voltage angles
        power_flow = three_buses_with_one_ac_and_one_ntc_line()

        # Act
        power_flow.connect_buses_distIv_injection(line_start=AC_AND_NTC_LINE_START, line_end=AC_AND_NTC_LINE_END,
                                                  type=AC_AND_NTC_LINE_TYPE, gen_nodes=[0], loss_factor=[0.0, 0.0])

        # Assert
        assert sorted({line for line, _ in power_flow.model.PowerFlowCon_AClines}) == [0]

    def test_ties_the_ac_flow_to_the_angle_difference(self) -> None:
        # Arrange
        power_flow = three_buses_with_one_ac_and_one_ntc_line()
        model = power_flow.model
        model.V_angle[0, 0].fix(0.3)
        model.V_angle[1, 0].fix(0.1)
        model.ActivePower[0, 0].fix(0.4)

        # Act
        power_flow.connect_buses_distIv_injection(line_start=AC_AND_NTC_LINE_START, line_end=AC_AND_NTC_LINE_END,
                                                  type=AC_AND_NTC_LINE_TYPE, gen_nodes=[0], loss_factor=[0.0, 0.0])

        # Assert: susceptance 1 / 0.5 = 2 times the angle difference 0.2 is the flow 0.4
        assert abs(model.PowerFlowCon_AClines[0, 0].body()) < 1e-12

    def test_each_bus_loses_the_factor_of_the_flow_delivered_to_it(self) -> None:
        # Arrange
        power_flow = two_buses_joined_by_one_ntc_line(with_distiv_injection=True, ntc_loss_factor={0: NTC_LOSS_FACTOR})

        # Act
        power_flow.connect_buses_distIv_injection(line_start=[0], line_end=[1], type=['NTC'], gen_nodes=[0], loss_factor=[0.0])

        # Assert: forward flow is delivered to bus 1, backward flow to bus 0
        balance = power_flow.model.NodalConstraint
        assert coefficient_by_variable_name(balance[1, 0].body)['NTCFlowForward[0,0]'] == -NTC_LOSS_FACTOR
        assert coefficient_by_variable_name(balance[0, 0].body)['NTCFlowBackward[0,0]'] == -NTC_LOSS_FACTOR

    def test_without_lossy_lines_only_the_net_flow_enters_the_balance(self) -> None:
        # Arrange
        power_flow = two_buses_joined_by_one_ntc_line(with_distiv_injection=True, ntc_loss_factor={})

        # Act
        power_flow.connect_buses_distIv_injection(line_start=[0], line_end=[1], type=['NTC'], gen_nodes=[0], loss_factor=[0.0])

        # Assert: the net flow leaves bus 0 (-1) and reaches bus 1 (+1) whole
        sending_coefficients = coefficient_by_variable_name(power_flow.model.NodalConstraint[0, 0].body)
        receiving_coefficients = coefficient_by_variable_name(power_flow.model.NodalConstraint[1, 0].body)
        assert not any(name.startswith('NTCFlow') for name in {**sending_coefficients, **receiving_coefficients})
        assert (sending_coefficients['ActivePower[0,0]'], receiving_coefficients['ActivePower[0,0]']) == (-1, 1)


class TestSetNetWinterImportLimit:
    def test_after_losses_counts_imports_as_delivered_in_every_winter_hour(self) -> None:
        # Arrange
        power_flow = one_lossy_ntc_line_over_a_year(count_winter_imports_after_line_losses=True)

        # Act
        power_flow.set_net_winter_import_limit([0], 1, WINTER_NET_IMPORT_LIMIT_TWH, BASE_MVA)

        # Assert: exports count as sent, imports times (1 - loss factor), winter hours only
        expected_coefficients = {}
        for hour in WINTER_HOURS:
            expected_coefficients[f'NTCFlowForward[0,{hour}]'] = 1.0
            expected_coefficients[f'NTCFlowBackward[0,{hour}]'] = -(1 - NTC_LOSS_FACTOR)
        limit_row = power_flow.model.EqualWinterExportImportCon
        assert coefficient_by_variable_name(limit_row.body) == pytest.approx(expected_coefficients)

    def test_as_sent_counts_the_net_flow_of_every_winter_hour(self) -> None:
        # Arrange: the line loses energy, but the limit counts imports as they are sent
        power_flow = one_lossy_ntc_line_over_a_year(count_winter_imports_after_line_losses=False)

        # Act
        power_flow.set_net_winter_import_limit([0], 1, WINTER_NET_IMPORT_LIMIT_TWH, BASE_MVA)

        # Assert
        expected_coefficients = {f'ActivePower[0,{hour}]': 1.0 for hour in WINTER_HOURS}
        limit_row = power_flow.model.EqualWinterExportImportCon
        assert coefficient_by_variable_name(limit_row.body) == pytest.approx(expected_coefficients)

    @pytest.mark.parametrize("count_winter_imports_after_line_losses", [False, True])
    def test_the_limit_is_the_net_import_in_per_unit_energy(self, count_winter_imports_after_line_losses: bool) -> None:
        # Arrange
        power_flow = one_lossy_ntc_line_over_a_year(count_winter_imports_after_line_losses)

        # Act
        power_flow.set_net_winter_import_limit([0], 1, WINTER_NET_IMPORT_LIMIT_TWH, BASE_MVA)

        # Assert: net export >= -limit, the limit converted from TWh to MWh per base MVA
        expected_lower_bound = -WINTER_NET_IMPORT_LIMIT_TWH * 1e6 / BASE_MVA
        assert value(power_flow.model.EqualWinterExportImportCon.lower) == pytest.approx(expected_lower_bound)
