"""
Tests of target_inequality, which keeps an energy target valid when every term
of its sum is fixed (no unit in the target can be built).

Quantities are in per unit of baseMVA times hours, as in the targets of
dc_pf_trafo_flex.py: with baseMVA = 100, 1e4 per unit is 1 TWh.
"""

import logging
import re

import pytest
from pyomo.environ import ConcreteModel, Constraint, NonNegativeReals, Param, Set, Var

from plugins.centiv.cgep.dc_pf_trafo_flex import DC_PowerFlow_TrafoFlex
from plugins.centiv.cgep.dc_pf_trafo_flex_expansion import (
    DC_PowerFlow_TrafoFlex_Expansion,
)
from plugins.centiv.cgep.target_constraint import (
    TargetUnreachable,
    target_inequality,
)

BASE_MVA = 100.0
TARGET_NAME = "any target"


def build_model_with_fixed_potential(potential_per_period: float) -> ConcreteModel:
    """Two periods of one existing unit: its potential is a Param, so the
    sum over it is a plain number, as for fully fixed PV and wind."""
    model = ConcreteModel()
    model.Periods = Set(initialize=[0, 1])
    model.FixedPotential = Param(
        model.Periods, initialize=lambda m, t: potential_per_period
    )
    return model


class TestTargetInequality:
    def test_returns_inequality_when_potential_holds_a_variable(self) -> None:
        # Arrange
        model = build_model_with_fixed_potential(potential_per_period=1.0)
        model.BuiltCapacity = Var(within=NonNegativeReals)
        potential = model.BuiltCapacity + sum(
            model.FixedPotential[t] for t in model.Periods
        )

        # Act
        model.TargetCon = Constraint(
            rule=lambda m: target_inequality(potential, 5.0, TARGET_NAME, BASE_MVA)
        )

        # Assert
        assert len(model.TargetCon) == 1
        assert model.TargetCon.lower() == pytest.approx(5.0)
        model.BuiltCapacity.value = 4.0
        assert model.TargetCon.body() == pytest.approx(6.0)

    def test_skips_constraint_when_fixed_potential_meets_target(self, caplog: pytest.LogCaptureFixture) -> None:
        # Arrange: fixed potential 2 x 1e4 = 2 TWh against a 1.5 TWh target.
        model = build_model_with_fixed_potential(potential_per_period=1e4)
        potential = sum(model.FixedPotential[t] for t in model.Periods)
        caplog.set_level(logging.INFO)

        # Act
        model.TargetCon = Constraint(
            rule=lambda m: target_inequality(potential, 1.5e4, TARGET_NAME, BASE_MVA)
        )

        # Assert
        assert len(model.TargetCon) == 0
        assert caplog.messages == [
            "any target of 1.500 TWh is met by the fixed potential of "
            "2.000 TWh; no unit in it can be built, so the constraint is skipped."
        ]

    def test_skips_constraint_when_fixed_potential_equals_target(self) -> None:
        # Arrange
        model = build_model_with_fixed_potential(potential_per_period=1e4)
        potential = sum(model.FixedPotential[t] for t in model.Periods)

        # Act
        model.TargetCon = Constraint(
            rule=lambda m: target_inequality(potential, 2e4, TARGET_NAME, BASE_MVA)
        )

        # Assert
        assert len(model.TargetCon) == 0

    def test_raises_when_fixed_potential_is_below_target(self) -> None:
        # Arrange: fixed potential 2 TWh against a 3 TWh target.
        model = build_model_with_fixed_potential(potential_per_period=1e4)
        potential = sum(model.FixedPotential[t] for t in model.Periods)
        expected_message = (
            "any target of 3.000 TWh is above the fixed potential of 2.000 TWh, "
            "and no unit in it can be built."
        )

        # Act & Assert
        with pytest.raises(TargetUnreachable, match=re.escape(expected_message)):
            target_inequality(potential, 3e4, TARGET_NAME, BASE_MVA)

    def test_raises_when_target_sums_over_no_unit(self) -> None:
        # Arrange: an empty sum, as for a target whose unit lists are empty.
        potential = sum([])
        expected_message = (
            "any target of 1.000 TWh is above the fixed potential of 0.000 TWh, "
            "and no unit in it can be built."
        )

        # Act & Assert
        with pytest.raises(TargetUnreachable, match=re.escape(expected_message)):
            target_inequality(potential, 1e4, TARGET_NAME, BASE_MVA)


TARGET_MODULES = [DC_PowerFlow_TrafoFlex, DC_PowerFlow_TrafoFlex_Expansion]


def build_power_flow_with_fixed_pv(
    power_flow_class: type[DC_PowerFlow_TrafoFlex] | type[DC_PowerFlow_TrafoFlex_Expansion],
    pv_potential_per_period: float,
) -> DC_PowerFlow_TrafoFlex | DC_PowerFlow_TrafoFlex_Expansion:
    """A power-flow object whose model holds one existing PV unit (id 0) over two
    periods and nothing that can be built, as after fixing all PV and wind.

    The constructor builds the whole network, so it is bypassed: the target
    methods only read self.model.
    """
    power_flow = object.__new__(power_flow_class)
    power_flow.model = ConcreteModel()
    power_flow.model.TimePeriods = Set(initialize=[0, 1])
    power_flow.model.PowerProductionPV = Param(
        [0], power_flow.model.TimePeriods, initialize=lambda m, g, t: pv_potential_per_period
    )
    return power_flow


class TestRESTargetWithFixedUnits:
    @pytest.mark.parametrize("power_flow_class", TARGET_MODULES)
    def test_skips_met_target(self, power_flow_class: type) -> None:
        # Arrange: fixed PV potential 2 TWh (2 x 1e4 per unit) against 1.5 TWh.
        power_flow = build_power_flow_with_fixed_pv(power_flow_class, 1e4)

        # Act
        power_flow.set_RES_target(
            GENS_biomass_and_geothermal=[], GENS_candidates=[],
            GENS_PV_existing=[0], GENS_wind_existing=[],
            res_target=1.5e6, tpResolution=1, baseMVA=BASE_MVA,
        )

        # Assert
        assert len(power_flow.model.RESCon) == 0

    @pytest.mark.parametrize("power_flow_class", TARGET_MODULES)
    def test_raises_on_unmet_target(self, power_flow_class: type) -> None:
        # Arrange: fixed PV potential 2 TWh against 3 TWh.
        power_flow = build_power_flow_with_fixed_pv(power_flow_class, 1e4)
        expected_message = (
            "RES target of 3.000 TWh is above the fixed potential of 2.000 TWh, "
            "and no unit in it can be built."
        )

        # Act & Assert
        with pytest.raises(TargetUnreachable, match=re.escape(expected_message)):
            power_flow.set_RES_target(
                GENS_biomass_and_geothermal=[], GENS_candidates=[],
                GENS_PV_existing=[0], GENS_wind_existing=[],
                res_target=3e6, tpResolution=1, baseMVA=BASE_MVA,
            )

    @pytest.mark.parametrize("power_flow_class", TARGET_MODULES)
    def test_distiv_target_raises_on_unmet_target(self, power_flow_class: type) -> None:
        # Arrange: fixed PV potential 2 TWh against 3 TWh; DistIv must be set up first.
        power_flow = build_power_flow_with_fixed_pv(power_flow_class, 1e4)
        power_flow.model.CurtaildistIvInj = Var()
        expected_message = (
            "RES target of 3.000 TWh is above the fixed potential of 2.000 TWh, "
            "and no unit in it can be built."
        )

        # Act & Assert
        with pytest.raises(TargetUnreachable, match=re.escape(expected_message)):
            power_flow.set_RES_target_DistIv(
                GENS_biomass_and_geothermal=[], GENS_candidates=[],
                GENS_PV_existing=[0], GENS_wind_existing=[],
                res_target=3e6, tpResolution=1, baseMVA=BASE_MVA,
            )

    def test_production_target_raises_on_unmet_target(self) -> None:
        # Arrange: only the non-expansion module has the production target.
        power_flow = build_power_flow_with_fixed_pv(DC_PowerFlow_TrafoFlex, 1e4)
        expected_message = (
            "RES target of 3.000 TWh is above the fixed potential of 2.000 TWh, "
            "and no unit in it can be built."
        )

        # Act & Assert
        with pytest.raises(TargetUnreachable, match=re.escape(expected_message)):
            power_flow.set_PROD_target(
                GENS_biomass_and_geothermal=[], GENS_candidates=[],
                GENS_nuclear_candidates=[], GENS_PV_existing=[0], GENS_wind_existing=[],
                res_target=3e6, tpResolution=1, baseMVA=BASE_MVA,
            )


class TestRooftopPVTargetWithFixedUnits:
    @pytest.mark.parametrize("power_flow_class", TARGET_MODULES)
    def test_generation_target_without_units_raises(self, power_flow_class: type) -> None:
        # Arrange: no rooftop PV unit at all, so the target sums to 0 TWh.
        power_flow = build_power_flow_with_fixed_pv(power_flow_class, 1e4)
        expected_message = (
            "Rooftop PV target of 1.000 TWh is above the fixed potential of "
            "0.000 TWh, and no unit in it can be built."
        )

        # Act & Assert
        with pytest.raises(TargetUnreachable, match=re.escape(expected_message)):
            power_flow.set_rooftop_PV_target(
                GENS=[], pv_target=1e6, tpResolution=1, baseMVA=BASE_MVA,
            )

    @pytest.mark.parametrize("power_flow_class", TARGET_MODULES)
    def test_skips_met_target(self, power_flow_class: type) -> None:
        # Arrange: fixed rooftop PV potential 2 TWh against 1.5 TWh x 1.009.
        power_flow = build_power_flow_with_fixed_pv(power_flow_class, 1e4)

        # Act
        power_flow.set_rooftop_PV_target_potential(
            GENS_PV_exist=[0], GENS_PV_cand=[], pv_target=1.5e6,
            tpResolution=1, baseMVA=BASE_MVA, oversize_factor=1.009,
        )

        # Assert
        assert len(power_flow.model.rooftop_PV_target_constraint) == 0

    @pytest.mark.parametrize("power_flow_class", TARGET_MODULES)
    def test_raises_on_unmet_target(self, power_flow_class: type) -> None:
        # Arrange: 2 TWh fixed against 2 TWh x 1.5; the oversize factor counts.
        power_flow = build_power_flow_with_fixed_pv(power_flow_class, 1e4)
        expected_message = (
            "Rooftop PV target of 3.000 TWh is above the fixed potential of "
            "2.000 TWh, and no unit in it can be built."
        )

        # Act & Assert
        with pytest.raises(TargetUnreachable, match=re.escape(expected_message)):
            power_flow.set_rooftop_PV_target_potential(
                GENS_PV_exist=[0], GENS_PV_cand=[], pv_target=2e6,
                tpResolution=1, baseMVA=BASE_MVA, oversize_factor=1.5,
            )
