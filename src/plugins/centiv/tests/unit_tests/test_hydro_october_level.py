"""Tests for the October hydro level and the storage cycle (hydro_october_level.py, GitHub issue #34).

The toy models are built with the real `SystemState`, `HydroGenerators` and `Reserves`, so
the constraints are the ones CentIv builds. Storage is in per unit of BASE_MVA, as in
`create_scenario_fast.py`.
"""

import math
import re

import pytest
from pyomo.core.expr.current import identify_variables
from pyomo.environ import ConcreteModel, Objective, SolverFactory, maximize, value

from change_timeperiod_resolution import ChangeResolution
from gen_hydro import HydroGenerators
from hydro_october_level import (
    InvalidOctoberLevelFraction,
    OctoberNotSimulated,
    check_october_level_fraction,
    find_first_october_period,
)
from reserves import Reserves
from system_state import SystemState

BASE_MVA = 100.0
HOURS_IN_MODEL_YEAR = 8760

# One unit of each class: a dam and a seasonal pump take part in the cycle, a daily pump does not.
DAM = 0
SEASONAL_PUMP = 1
DAILY_PUMP = 2
EMAX_MWH = {DAM: 20_000.0, SEASONAL_PUMP: 30_000.0, DAILY_PUMP: 15_000.0}
EMAX_PU = {g: emax / BASE_MVA for g, emax in EMAX_MWH.items()}
START_SHARE = 0.5

# Four periods with October opening at period 2, so the pin sits on period 1 and the
# cycle closes from period 3 back to period 0.
NUM_PERIODS = 4
LAST_PERIOD = NUM_PERIODS - 1
FIRST_OCTOBER_PERIOD = 2

GUROBI_AVAILABLE = SolverFactory("gurobi").available(exception_flag=False)


def build_hydro_model(
    first_october_period: int | None, dam_inflow: dict[int, float]
) -> ConcreteModel:
    """Return the three-unit model with reserves; every seasonal unit starts at START_SHARE x Emax."""
    state = SystemState(num_generators=len(EMAX_MWH), num_snaphots=NUM_PERIODS)
    hydro = HydroGenerators(state, sorted(EMAX_MWH), first_october_period)
    no_inflow = {t: 0.0 for t in range(NUM_PERIODS)}
    hydro.set_hydro_power_dam(
        [DAM],
        {DAM: 0.0},
        {DAM: EMAX_PU[DAM]},
        {DAM: 1.0},
        {DAM: 0.0},
        {DAM: START_SHARE},
        {DAM: dam_inflow},
        {DAM: 1.0},
        1,
    )
    hydro.set_hydro_power_Pumped(
        [SEASONAL_PUMP],
        {SEASONAL_PUMP: 0.0},
        {SEASONAL_PUMP: EMAX_PU[SEASONAL_PUMP]},
        {SEASONAL_PUMP: 1.0},
        {SEASONAL_PUMP: 1.0},
        {SEASONAL_PUMP: START_SHARE},
        {SEASONAL_PUMP: no_inflow},
        {SEASONAL_PUMP: 1.0},
        {SEASONAL_PUMP: 1.0},
        1,
    )
    hydro.set_hydro_power_Pumped_daily(
        [DAILY_PUMP],
        {DAILY_PUMP: 0.0},
        {DAILY_PUMP: EMAX_PU[DAILY_PUMP]},
        {DAILY_PUMP: 1.0},
        {DAILY_PUMP: 1.0},
        {DAILY_PUMP: START_SHARE},
        {DAILY_PUMP: no_inflow},
        {DAILY_PUMP: 1.0},
        {DAILY_PUMP: 1.0},
        1,
    )
    reserves = Reserves(state, sorted(EMAX_MWH))
    hydro.set_hydro_power_dam_reserves(reserves, [DAM], 1)
    hydro.set_hydro_power_Pumped_reserves(reserves, [SEASONAL_PUMP], 1)
    return state.model


def storage_variables_in(constraint) -> set[str]:
    """Return the names of the SoC variables a constraint row refers to."""
    return {
        var.name
        for var in identify_variables(constraint.body)
        if var.name.startswith("SoC")
    }


def constant_part(constraint) -> float:
    """Return the row's body minus its upper bound with every variable at zero, i.e. its constant term."""
    for var in identify_variables(constraint.body):
        var.value = 0.0
    return value(constraint.body) - value(constraint.upper)


class TestCheckOctoberLevelFraction:
    @pytest.mark.parametrize("fraction", [0.95, 1.0])
    def test_accepts_a_share_of_emax(self, fraction: float) -> None:
        # Act & Assert: no error
        check_october_level_fraction(fraction)

    @pytest.mark.parametrize("fraction", [0.0, -0.5, 1.2, math.nan])
    def test_rejects_values_outside_zero_to_one(self, fraction: float) -> None:
        # Arrange
        expected_message = (
            f"hydro_october_level_fraction must be above 0 and at most 1 "
            f"(a share of Emax), got {fraction!r}."
        )

        # Act & Assert
        with pytest.raises(
            InvalidOctoberLevelFraction, match=re.escape(expected_message)
        ):
            check_october_level_fraction(fraction)


class TestFindFirstOctoberPeriod:
    @pytest.mark.parametrize(
        ("resolution_in_days", "expected_period"),
        [
            (1, 6552),  # every hour simulated: 273 days x 24 hours before 1 October
            (7, 936),  # days 0, 7, ..., 266 precede day 273: 39 days x 24 hours
        ],
    )
    def test_returns_the_period_that_opens_october(
        self, resolution_in_days: int, expected_period: int
    ) -> None:
        # Arrange
        period_of_hour = ChangeResolution(
            HOURS_IN_MODEL_YEAR, resolution_in_days
        ).mappingdict

        # Act
        first_october_period = find_first_october_period(period_of_hour)

        # Assert
        assert first_october_period == expected_period

    @pytest.mark.parametrize(
        ("timeperiods", "resolution_in_days", "simulated_hours"),
        [
            (168, 1, 168),  # a one-week test run ends long before October
            (HOURS_IN_MODEL_YEAR, 2, 4392),  # even days 0 to 364 only: day 273 is odd
        ],
    )
    def test_raises_when_october_is_not_simulated(
        self, timeperiods: int, resolution_in_days: int, simulated_hours: int
    ) -> None:
        # Arrange
        period_of_hour = ChangeResolution(timeperiods, resolution_in_days).mappingdict
        expected_message = (
            f"force_hydro_october_level needs hour 6552 of the year (the first hour of 1 October) "
            f"among the {simulated_hours} simulated hours. Switch the flag off for short runs, or "
            f"choose a resolution_in_days that simulates day 273 (counted from 0)."
        )

        # Act & Assert
        with pytest.raises(OctoberNotSimulated, match=re.escape(expected_message)):
            find_first_october_period(period_of_hour)


class TestHydroGeneratorsJanuaryStart:
    """first_october_period None: the model CentIv builds without the flag."""

    @pytest.mark.parametrize(
        ("balance_name", "unit"),
        [("SoCHydroDamCon", DAM), ("SoCHydroCon1", SEASONAL_PUMP)],
    )
    def test_first_period_starts_from_the_start_level(
        self, balance_name: str, unit: int
    ) -> None:
        # Arrange
        model = build_hydro_model(None, {t: 0.0 for t in range(NUM_PERIODS)})

        # Act
        first_balance = getattr(model, balance_name)[unit, 0]

        # Assert
        assert storage_variables_in(first_balance) == {f"SoC[{unit},0]"}
        assert abs(constant_part(first_balance)) == pytest.approx(
            START_SHARE * EMAX_PU[unit]
        )

    def test_end_conditions_are_built_and_october_is_not_pinned(self) -> None:
        # Act
        model = build_hydro_model(None, {t: 0.0 for t in range(NUM_PERIODS)})

        # Assert
        assert hasattr(model, "EqualEnergyDamCon") and hasattr(model, "EqualEnergyCon")
        assert not hasattr(model, "OctoberLevelDamCon") and not hasattr(
            model, "OctoberLevelPumpCon"
        )

    @pytest.mark.parametrize(
        ("reserve_name", "unit"),
        [
            ("reserve_up_constraint_with_SoC_dam_2", DAM),
            ("reserve_down_constraint_with_SoC_dam_2", DAM),
            ("reserve_up_constraint_with_SoC_pump_2", SEASONAL_PUMP),
            ("reserve_down_constraint_with_SoC_pump_2", SEASONAL_PUMP),
        ],
    )
    def test_first_period_reserve_limit_uses_the_start_level(
        self, reserve_name: str, unit: int
    ) -> None:
        # Arrange
        model = build_hydro_model(None, {t: 0.0 for t in range(NUM_PERIODS)})

        # Act
        first_limit = getattr(model, reserve_name)[0, unit]

        # Assert
        assert storage_variables_in(first_limit) == set()


class TestHydroGeneratorsOctoberCycle:
    """first_october_period set: seasonal units run the year as a cycle pinned at 1 October."""

    @pytest.mark.parametrize(
        ("balance_name", "unit"),
        [("SoCHydroDamCon", DAM), ("SoCHydroCon1", SEASONAL_PUMP)],
    )
    def test_first_period_continues_from_the_last_period(
        self, balance_name: str, unit: int
    ) -> None:
        # Arrange
        model = build_hydro_model(
            FIRST_OCTOBER_PERIOD, {t: 0.0 for t in range(NUM_PERIODS)}
        )

        # Act
        first_balance = getattr(model, balance_name)[unit, 0]

        # Assert
        assert storage_variables_in(first_balance) == {
            f"SoC[{unit},0]",
            f"SoC[{unit},{LAST_PERIOD}]",
        }
        assert constant_part(first_balance) == pytest.approx(0.0)

    @pytest.mark.parametrize(
        ("pin_name", "unit"),
        [("OctoberLevelDamCon", DAM), ("OctoberLevelPumpCon", SEASONAL_PUMP)],
    )
    def test_level_entering_october_is_fixed_at_the_share_of_emax(
        self, pin_name: str, unit: int
    ) -> None:
        # Arrange
        model = build_hydro_model(
            FIRST_OCTOBER_PERIOD, {t: 0.0 for t in range(NUM_PERIODS)}
        )

        # Act
        pin = getattr(model, pin_name)[unit]

        # Assert: the period before October equals START_SHARE x Emax
        assert pin.equality
        assert storage_variables_in(pin) == {f"SoC[{unit},{FIRST_OCTOBER_PERIOD - 1}]"}
        assert abs(constant_part(pin)) == pytest.approx(START_SHARE * EMAX_PU[unit])

    def test_end_conditions_are_not_built(self) -> None:
        # Act
        model = build_hydro_model(
            FIRST_OCTOBER_PERIOD, {t: 0.0 for t in range(NUM_PERIODS)}
        )

        # Assert
        assert not hasattr(model, "EqualEnergyDamCon") and not hasattr(
            model, "EqualEnergyCon"
        )

    def test_daily_pump_keeps_its_start_level(self) -> None:
        # Arrange
        model = build_hydro_model(
            FIRST_OCTOBER_PERIOD, {t: 0.0 for t in range(NUM_PERIODS)}
        )

        # Act
        first_balance = model.SoCHydroDayCon1[DAILY_PUMP, 0]

        # Assert
        assert storage_variables_in(first_balance) == {f"SoC[{DAILY_PUMP},0]"}
        assert abs(constant_part(first_balance)) == pytest.approx(
            START_SHARE * EMAX_PU[DAILY_PUMP]
        )

    @pytest.mark.parametrize(
        ("reserve_name", "unit"),
        [
            ("reserve_up_constraint_with_SoC_dam_2", DAM),
            ("reserve_down_constraint_with_SoC_dam_2", DAM),
            ("reserve_up_constraint_with_SoC_pump_2", SEASONAL_PUMP),
            ("reserve_down_constraint_with_SoC_pump_2", SEASONAL_PUMP),
        ],
    )
    def test_first_period_reserve_limit_uses_the_last_period(
        self, reserve_name: str, unit: int
    ) -> None:
        # Arrange
        model = build_hydro_model(
            FIRST_OCTOBER_PERIOD, {t: 0.0 for t in range(NUM_PERIODS)}
        )

        # Act
        first_limit = getattr(model, reserve_name)[0, unit]

        # Assert
        assert storage_variables_in(first_limit) == {f"SoC[{unit},{LAST_PERIOD}]"}


class TestHydroGeneratorsLaterPeriods:
    """After the first period, every seasonal row refers to the previous period in both modes."""

    @pytest.mark.parametrize("first_october_period", [None, FIRST_OCTOBER_PERIOD])
    @pytest.mark.parametrize(
        ("constraint_name", "index", "expected_storage"),
        [
            ("SoCHydroDamCon", (DAM, 2), {"SoC[0,2]", "SoC[0,1]"}),
            ("SoCHydroCon1", (SEASONAL_PUMP, 2), {"SoC[1,2]", "SoC[1,1]"}),
            ("reserve_up_constraint_with_SoC_dam_2", (2, DAM), {"SoC[0,1]"}),
            ("reserve_down_constraint_with_SoC_dam_2", (2, DAM), {"SoC[0,1]"}),
            ("reserve_up_constraint_with_SoC_pump_2", (2, SEASONAL_PUMP), {"SoC[1,1]"}),
            (
                "reserve_down_constraint_with_SoC_pump_2",
                (2, SEASONAL_PUMP),
                {"SoC[1,1]"},
            ),
        ],
    )
    def test_period_two_refers_to_period_one(
        self,
        first_october_period: int | None,
        constraint_name: str,
        index: tuple[int, int],
        expected_storage: set[str],
    ) -> None:
        # Arrange
        model = build_hydro_model(
            first_october_period, {t: 0.0 for t in range(NUM_PERIODS)}
        )

        # Act
        row = getattr(model, constraint_name)[index]

        # Assert
        assert storage_variables_in(row) == expected_storage


@pytest.mark.skipif(not GUROBI_AVAILABLE, reason="needs Gurobi")
class TestOctoberCycleSolve:
    def test_cycle_turns_all_inflow_into_generation_and_holds_the_october_level(
        self,
    ) -> None:
        # Arrange: half the turbine power flows in during period 0; generation is maximised,
        # so over a closed cycle everything that flows in is turbined, none is spilled.
        model = build_hydro_model(
            FIRST_OCTOBER_PERIOD, {0: 0.5, 1: 0.0, 2: 0.0, 3: 0.0}
        )
        model.MaxGeneration = Objective(
            expr=sum(model.PowerGenerated[DAM, t] for t in model.TimePeriods),
            sense=maximize,
        )

        # Act
        SolverFactory("gurobi").solve(model)

        # Assert
        assert value(model.SoC[DAM, FIRST_OCTOBER_PERIOD - 1]) == pytest.approx(
            START_SHARE * EMAX_PU[DAM]
        )
        assert sum(
            value(model.PowerGenerated[DAM, t]) for t in model.TimePeriods
        ) == pytest.approx(0.5)
