"""Tests for the Swiss hydro reserve floor (hydro_reserve.py, GitHub issue #21).

The toy models are built with the real `SystemState` and `HydroGenerators`, so
the floor meets the same Pyomo components as in CentIv. Storage is in per unit
of BASE_MVA, as in `create_scenario_fast.py`.
"""

import logging
import re
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
import pytest
from pyomo.environ import ConcreteModel, Objective, SolverFactory, minimize, value
from pyomo.repn.standard_repn import generate_standard_repn

from plugins.centiv.cgep.change_timeperiod_resolution import ChangeResolution
from plugins.centiv.cgep.gen_hydro import HydroGenerators
from plugins.centiv.cgep.hydro_reserve import (
    BINDING_DUAL_THRESHOLD_CHF_PER_MWH,
    HOURLY_FILE,
    SUMMARY_FILE,
    InitialStorageBelowReserve,
    InvalidReserveSetting,
    MissingReserveDual,
    NoParticipatingUnits,
    ReserveExceedsStorage,
    ReserveFloor,
    add_reserve_constraint,
    collect_reserve_duals,
    hour_label,
    summarise_reserve_duals,
    write_reserve_outputs,
)
from plugins.centiv.cgep.system_state import SystemState

BASE_MVA = 100.0

# Units of the five-unit fleet, with Emax in MWh. Only 0 and 2 may take part
# under a 10 GWh threshold: 1 is too small, 3 is a daily pump although large,
# and 4 is not Swiss.
SWISS_DAM_20_GWH = 0
SWISS_DAM_5_GWH = 1
SWISS_PUMP_30_GWH = 2
SWISS_DAILY_PUMP_15_GWH = 3
FOREIGN_PUMP_40_GWH = 4
SWISS_UNITS = [SWISS_DAM_20_GWH, SWISS_DAM_5_GWH, SWISS_PUMP_30_GWH, SWISS_DAILY_PUMP_15_GWH]
EMAX_MWH = {0: 20_000.0, 1: 5_000.0, 2: 30_000.0, 3: 15_000.0, 4: 40_000.0}
PARTICIPATING_EMAX_MWH = EMAX_MWH[0] + EMAX_MWH[2]


@dataclass
class ReserveConfig:
    """Stands in for CentIv's Config: only the three settings the module reads."""

    force_hydro_reserve: bool
    hydro_reserve_MWh: float | None
    hydro_reserve_min_unit_GWh: float | None


def build_fleet_model(num_periods: int, e_ini: float) -> ConcreteModel:
    """Return the five-unit fleet with no inflow; every unit starts at e_ini x Emax."""
    state = SystemState(num_generators=len(EMAX_MWH), num_snaphots=num_periods)
    hydro = HydroGenerators(state, sorted(EMAX_MWH))
    no_inflow = {t: 0.0 for t in range(num_periods)}

    def for_units(
        units: list[int], value_by_unit: dict[int, float | dict[int, float]],
    ) -> dict[int, float | dict[int, float]]:
        return {g: value_by_unit[g] for g in units}

    emax_pu = {g: emax / BASE_MVA for g, emax in EMAX_MWH.items()}
    ones = {g: 1.0 for g in EMAX_MWH}
    zeros = {g: 0.0 for g in EMAX_MWH}
    start_share = {g: e_ini for g in EMAX_MWH}
    inflow = {g: no_inflow for g in EMAX_MWH}
    dams, pumps, daily = [0, 1], [2, 4], [3]
    hydro.set_hydro_power_dam(
        dams, for_units(dams, zeros), for_units(dams, emax_pu), for_units(dams, ones),
        for_units(dams, zeros), for_units(dams, start_share), for_units(dams, inflow),
        for_units(dams, ones), 1,
    )
    hydro.set_hydro_power_Pumped(
        pumps, for_units(pumps, zeros), for_units(pumps, emax_pu), for_units(pumps, ones),
        for_units(pumps, ones), for_units(pumps, start_share), for_units(pumps, inflow),
        for_units(pumps, ones), for_units(pumps, ones), 1,
    )
    hydro.set_hydro_power_Pumped_daily(
        daily, for_units(daily, zeros), for_units(daily, emax_pu), for_units(daily, ones),
        for_units(daily, ones), for_units(daily, start_share), for_units(daily, inflow),
        for_units(daily, ones), for_units(daily, ones), 1,
    )
    return state.model


def reserve_on(floor_MWh: float | None = 10_000.0, min_unit_GWh: float | None = 10.0) -> ReserveConfig:
    return ReserveConfig(True, floor_MWh, min_unit_GWh)


def fill_fake_solution(model: ConcreteModel, dual_per_period: list[float], soc_pu: float) -> None:
    """Load a dual for every HydroReserveCon row and one storage level for every unit."""
    for t, dual in zip(model.TimePeriods, dual_per_period):
        model.dual[model.HydroReserveCon[t]] = dual
    for index in model.SoC:
        model.SoC[index].value = soc_pu


class TestAddReserveConstraint:
    def test_flag_off_adds_no_constraint_and_logs_it(self, caplog: pytest.LogCaptureFixture) -> None:
        # Arrange
        model = build_fleet_model(num_periods=4, e_ini=0.5)
        settings = ReserveConfig(False, None, None)  # values unread when off

        # Act
        with caplog.at_level(logging.INFO):
            floor = add_reserve_constraint(model, settings, SWISS_UNITS, BASE_MVA)

        # Assert
        assert floor is None
        assert not hasattr(model, "HydroReserveCon")
        assert "hydro reserve off" in caplog.messages

    def test_participants_are_large_swiss_seasonal_units_only(self) -> None:
        # Arrange
        model = build_fleet_model(num_periods=4, e_ini=0.5)

        # Act
        floor = add_reserve_constraint(model, reserve_on(), SWISS_UNITS, BASE_MVA)

        # Assert
        assert floor == ReserveFloor(
            floor_MWh=10_000.0,
            min_unit_GWh=10.0,
            unit_ids=(SWISS_DAM_20_GWH, SWISS_PUMP_30_GWH),
            participating_Emax_MWh=PARTICIPATING_EMAX_MWH,
            initial_stored_MWh=0.5 * PARTICIPATING_EMAX_MWH,
        )

    @pytest.mark.parametrize(
        "min_unit_GWh, expected_units",
        [
            (0.0, (SWISS_DAM_20_GWH, SWISS_DAM_5_GWH, SWISS_PUMP_30_GWH)),  # no size limit
            (20.0, (SWISS_DAM_20_GWH, SWISS_PUMP_30_GWH)),  # a unit exactly at the threshold takes part
        ],
    )
    def test_threshold_boundary(self, min_unit_GWh: float, expected_units: tuple[int, ...]) -> None:
        # Arrange
        model = build_fleet_model(num_periods=2, e_ini=0.5)

        # Act
        floor = add_reserve_constraint(model, reserve_on(min_unit_GWh=min_unit_GWh), SWISS_UNITS, BASE_MVA)

        # Assert
        assert floor.unit_ids == expected_units

    def test_floor_equal_to_full_participating_storage_is_accepted(self) -> None:
        # Arrange: units start full, so initial storage equals Emax equals the floor
        model = build_fleet_model(num_periods=2, e_ini=1.0)

        # Act
        floor = add_reserve_constraint(model, reserve_on(floor_MWh=PARTICIPATING_EMAX_MWH), SWISS_UNITS, BASE_MVA)

        # Assert
        assert floor.initial_stored_MWh == floor.floor_MWh == PARTICIPATING_EMAX_MWH

    def test_one_row_per_period_sums_participants_against_floor_in_per_unit(self) -> None:
        # Arrange
        num_periods = 4
        model = build_fleet_model(num_periods, e_ini=0.5)

        # Act
        add_reserve_constraint(model, reserve_on(floor_MWh=10_000.0), SWISS_UNITS, BASE_MVA)

        # Assert
        assert list(model.HydroReserveCon.keys()) == list(range(num_periods))
        for t in range(num_periods):
            reserve_row = model.HydroReserveCon[t]
            body_repn = generate_standard_repn(reserve_row.body)
            coefficient_by_soc_index = {
                soc.index(): coefficient
                for soc, coefficient in zip(body_repn.linear_vars, body_repn.linear_coefs)
            }
            assert coefficient_by_soc_index == {(SWISS_DAM_20_GWH, t): 1.0, (SWISS_PUMP_30_GWH, t): 1.0}
            assert value(reserve_row.lower) == pytest.approx(10_000.0 / BASE_MVA)
            assert reserve_row.upper is None

    @pytest.mark.parametrize(
        "settings, expected_message",
        [
            (reserve_on(floor_MWh=None), "force_hydro_reserve is on, so hydro_reserve_MWh must be a positive number of MWh, got None."),
            (reserve_on(floor_MWh=0.0), "force_hydro_reserve is on, so hydro_reserve_MWh must be a positive number of MWh, got 0.0."),
            (reserve_on(floor_MWh=-1.0), "force_hydro_reserve is on, so hydro_reserve_MWh must be a positive number of MWh, got -1.0."),
            (reserve_on(min_unit_GWh=None), "force_hydro_reserve is on, so hydro_reserve_min_unit_GWh must be a non-negative number of GWh, got None."),
            (reserve_on(min_unit_GWh=-1.0), "force_hydro_reserve is on, so hydro_reserve_min_unit_GWh must be a non-negative number of GWh, got -1.0."),
        ],
    )
    def test_missing_or_out_of_range_setting_raises(self, settings: ReserveConfig, expected_message: str) -> None:
        # Arrange
        model = build_fleet_model(num_periods=2, e_ini=0.5)

        # Act & Assert
        with pytest.raises(InvalidReserveSetting, match=re.escape(expected_message)):
            add_reserve_constraint(model, settings, SWISS_UNITS, BASE_MVA)

    def test_threshold_above_every_unit_raises(self) -> None:
        # Arrange: the largest Swiss seasonal unit holds 30 GWh
        model = build_fleet_model(num_periods=2, e_ini=0.5)

        # Act & Assert
        with pytest.raises(
            NoParticipatingUnits,
            match=re.escape("No Swiss dam or non-daily pumped unit has Emax >= 31.0 GWh (hydro_reserve_min_unit_GWh)."),
        ):
            add_reserve_constraint(model, reserve_on(min_unit_GWh=31.0), SWISS_UNITS, BASE_MVA)

    def test_floor_above_participating_capacity_raises(self) -> None:
        # Arrange
        model = build_fleet_model(num_periods=2, e_ini=0.5)

        # Act & Assert
        with pytest.raises(
            ReserveExceedsStorage,
            match=re.escape("hydro_reserve_MWh = 50001.0 MWh exceeds the summed Emax 50000.0 MWh of the 2 participating units."),
        ):
            add_reserve_constraint(model, reserve_on(floor_MWh=50_001.0), SWISS_UNITS, BASE_MVA)

    def test_initial_storage_below_floor_raises(self) -> None:
        # Arrange: 10 % of 50 GWh participating storage is 5 GWh at the start
        model = build_fleet_model(num_periods=2, e_ini=0.1)

        # Act & Assert
        with pytest.raises(
            InitialStorageBelowReserve,
            match=re.escape(
                "The participating units start with 5000.0 MWh (E_ini x Emax), below "
                "hydro_reserve_MWh = 5001.0 MWh; the floor would be infeasible in the first period."
            ),
        ):
            add_reserve_constraint(model, reserve_on(floor_MWh=5_001.0), SWISS_UNITS, BASE_MVA)


class TestCollectReserveDuals:
    def test_hourly_duals_in_chf_per_mwh_on_hours_of_year_with_day_sampling(self) -> None:
        # Arrange: 4 days at resolution 2 keep days 1 and 3, i.e. 48 model periods
        resolution = ChangeResolution(numperiods=96, tpResolution=2)
        model = build_fleet_model(num_periods=48, e_ini=0.5)
        floor = add_reserve_constraint(model, reserve_on(), SWISS_UNITS, BASE_MVA)
        fill_fake_solution(model, dual_per_period=[BASE_MVA * t for t in range(48)], soc_pu=150.0)

        # Act
        hourly_duals = collect_reserve_duals(model, floor, BASE_MVA, resolution.revmapping)

        # Assert
        assert list(hourly_duals["period"]) == list(range(48))
        assert list(hourly_duals["hour_of_year"]) == list(range(0, 24)) + list(range(48, 72))
        assert list(hourly_duals["dual_CHF_per_MWh"]) == pytest.approx([float(t) for t in range(48)])
        # two participating units at 150 p.u. each; the daily pump is not counted
        assert list(hourly_duals["reserve_stored_MWh"]) == pytest.approx([2 * 150.0 * BASE_MVA] * 48)
        assert list(hourly_duals["floor_MWh"]) == [10_000.0] * 48

    def test_without_duals_raises(self) -> None:
        # Arrange: built but never solved, so the model holds no dual
        model = build_fleet_model(num_periods=2, e_ini=0.5)
        floor = add_reserve_constraint(model, reserve_on(), SWISS_UNITS, BASE_MVA)

        # Act & Assert
        with pytest.raises(
            MissingReserveDual,
            match=re.escape(
                "The solve returned no dual for HydroReserveCon[0]. Duals exist only for a "
                "linear program, e.g. with continvest_required = True."
            ),
        ):
            collect_reserve_duals(model, floor, BASE_MVA, {0: 0, 1: 1})


class TestSummariseReserveDuals:
    def test_counts_only_duals_above_threshold(self) -> None:
        # Arrange: hours 5 and 9 bind; hour 1 sits exactly on the threshold
        floor = ReserveFloor(10_000.0, 10.0, (0, 2), 50_000.0, 25_000.0)
        just_above = BINDING_DUAL_THRESHOLD_CHF_PER_MWH * 1.5
        hourly_duals = pd.DataFrame(
            {
                "hour_of_year": [0, 1, 5, 9, 12],
                "dual_CHF_per_MWh": [0.0, BINDING_DUAL_THRESHOLD_CHF_PER_MWH, 3.0, just_above, 0.0],
            }
        )

        # Act
        reserve_summary = summarise_reserve_duals(hourly_duals, floor).iloc[0]

        # Assert
        assert reserve_summary["floor_MWh"] == 10_000.0
        assert reserve_summary["min_unit_GWh"] == 10.0
        assert reserve_summary["n_units"] == 2
        assert reserve_summary["participating_Emax_MWh"] == 50_000.0
        assert reserve_summary["initial_stored_MWh"] == 25_000.0
        assert reserve_summary["sum_dual_CHF_per_MWh"] == pytest.approx(BINDING_DUAL_THRESHOLD_CHF_PER_MWH + 3.0 + just_above)
        assert reserve_summary["n_binding_periods"] == 2
        assert reserve_summary["first_binding_hour_of_year"] == 5
        assert reserve_summary["first_binding_label"] == "01-01 05:00"
        assert reserve_summary["last_binding_hour_of_year"] == 9
        assert reserve_summary["last_binding_label"] == "01-01 09:00"
        assert reserve_summary["binding_dual_threshold_CHF_per_MWh"] == BINDING_DUAL_THRESHOLD_CHF_PER_MWH

    def test_without_binding_period_has_no_dates(self) -> None:
        # Arrange
        floor = ReserveFloor(10_000.0, 10.0, (0, 2), 50_000.0, 25_000.0)
        hourly_duals = pd.DataFrame({"hour_of_year": [0, 1], "dual_CHF_per_MWh": [0.0, 0.0]})

        # Act
        reserve_summary = summarise_reserve_duals(hourly_duals, floor).iloc[0]

        # Assert
        assert reserve_summary["n_binding_periods"] == 0
        assert reserve_summary["first_binding_hour_of_year"] is None
        assert reserve_summary["last_binding_label"] is None


class TestHourLabel:
    @pytest.mark.parametrize(
        "hour_of_year, expected_label",
        [
            (0, "01-01 00:00"),
            (59 * 24, "03-01 00:00"),  # day 60 is 1 March: the calendar has no 29 February
            (8759, "12-31 23:00"),
        ],
    )
    def test_uses_365_day_calendar(self, hour_of_year: int, expected_label: str) -> None:
        # Act
        label = hour_label(hour_of_year)

        # Assert
        assert label == expected_label


class TestWriteReserveOutputs:
    def test_writes_both_files(self, tmp_path: Path) -> None:
        # Arrange
        model = build_fleet_model(num_periods=2, e_ini=0.5)
        floor = add_reserve_constraint(model, reserve_on(), SWISS_UNITS, BASE_MVA)
        fill_fake_solution(model, dual_per_period=[0.0, 2 * BASE_MVA], soc_pu=50.0)
        results_folder = tmp_path / "InvestmentRun_2050"

        # Act
        write_reserve_outputs(model, floor, BASE_MVA, {0: 0, 1: 1}, str(results_folder))

        # Assert
        hourly_duals = pd.read_csv(results_folder / HOURLY_FILE)
        reserve_summary = pd.read_csv(results_folder / SUMMARY_FILE)
        assert list(hourly_duals["dual_CHF_per_MWh"]) == [0.0, 2.0]
        assert reserve_summary.loc[0, "last_binding_hour_of_year"] == 1


@pytest.mark.requires_gurobi
class TestBindingFloorWithGurobi:
    def test_dual_prices_only_the_storage_minimum(self) -> None:
        """One 10 GWh dam starting at 5 GWh sells at 10 CHF/MWh in period 0 only;
        inflow in periods 4 and 5 refills it, and it must end at its start level.
        Without the floor it would empty 3 GWh; a 3 GWh floor allows only 2 GWh."""
        # Arrange
        periods = 6
        state = SystemState(num_generators=1, num_snaphots=periods)
        hydro = HydroGenerators(state, [0])
        inflow_cf = {0: {0: 0.0, 1: 0.0, 2: 0.0, 3: 0.0, 4: 0.5, 5: 0.5}}
        hydro.set_hydro_power_dam([0], {0: 0.0}, {0: 100.0}, {0: 30.0}, {0: 0.0}, {0: 0.5}, inflow_cf, {0: 1.0}, 1)
        hydro.set_hydro_power_Pumped([], {}, {}, {}, {}, {}, {}, {}, {}, 1)
        model = state.model
        price_CHF_per_MWh = {0: 10.0, 1: 0.0, 2: 0.0, 3: 0.0, 4: 0.0, 5: 0.0}
        model.obj = Objective(
            expr=-sum(price_CHF_per_MWh[t] * BASE_MVA * model.PowerGenerated[0, t] for t in range(periods)),
            sense=minimize,
        )
        floor = add_reserve_constraint(model, reserve_on(floor_MWh=3_000.0, min_unit_GWh=10.0), [0], BASE_MVA)

        # Act
        SolverFactory("gurobi_direct").solve(model)
        hourly_duals = collect_reserve_duals(model, floor, BASE_MVA, {t: t for t in range(periods)})
        reserve_summary = summarise_reserve_duals(hourly_duals, floor).iloc[0]

        # Assert: one MWh more held back is one MWh less sold at 10 CHF/MWh
        assert reserve_summary["sum_dual_CHF_per_MWh"] == pytest.approx(10.0, rel=1e-6)
        # the refill periods sit above the floor, so their dual is zero
        assert list(hourly_duals["reserve_stored_MWh"][:4]) == pytest.approx([3_000.0] * 4)
        assert list(hourly_duals["dual_CHF_per_MWh"][4:]) == pytest.approx([0.0, 0.0], abs=1e-9)
        assert reserve_summary["last_binding_hour_of_year"] <= 3
