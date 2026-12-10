from types import SimpleNamespace

import pytest
from pyomo.environ import value

from plugins.centiv.cgep.check_cascade_loops import check_cascade_loops
from plugins.centiv.cgep.create_scenario_fast import Config
from plugins.centiv.cgep.hydro_cascade_setup import HydroCascadeSettings, build_hydro_cascade, fill_swiss_ror_cascade_flags
from plugins.centiv.cgep.reserves import Reserves
from plugins.centiv.cgep.system_state import SystemState


def test_conventional_hydro_is_the_default():
    config = Config()
    assert (config.hydro_aggregation_level, config.resolution_in_days, config.disable_reserves) == (-1, 1, False)


def test_ror_flags_preserve_explicit_exclusions():
    swiss_ror = {"Country": "CH", "Technology": "RoR", "HydroCHAgg": 0, "HydroCHCasc": float("nan")}
    foreign_ror = {"Country": "FR", "Technology": "RoR"}
    fill_swiss_ror_cascade_flags([swiss_ror, foreign_ror])
    assert (swiss_ror["HydroCHAgg"], swiss_ror["HydroCHCasc"]) == (0, 1)
    assert "HydroCHCasc" not in foreign_ror


@pytest.mark.parametrize("level", range(8))
def test_construct_cascade_and_reserve_constraints_for_each_level(level, tmp_path):
    state = SystemState(2, 3)
    generators = [
        {"GenName": "Dam", "Technology": "Dam", "idResUp": "Upper", "idResLow": "Middle",
         "Pmax": 40.0, "Pmin": 0.0, "QT": 16.0, "QP": 0.0, "StartYr": 2020, "EndYr": 2090},
        {"GenName": "Pumped", "Technology": "Pump-Open", "idResUp": "Middle", "idResLow": "Lower",
         "Pmax": 20.0, "Pmin": -25.0, "QT": 20.0, "QP": 17.0, "StartYr": 2020, "EndYr": 2090},
    ]
    reservoirs = [{"resname": name, "stor_max": 1000.0} for name in ("Upper", "Middle", "Lower")]
    groups = tmp_path / "groups.json"
    groups.write_text('{"Upper": "Group A", "Middle": "Group A", "Lower": "Group B"}')
    cascade, params = build_hydro_cascade(
        state, generators, reservoirs, [0, 1], {"Upper": {0: 100.0}},
        HydroCascadeSettings(level, str(groups), 2050, 100.0, 1.0, tmp_path),
    )
    reserves = Reserves(state, [0, 1])
    cascade.add_reserve_constraints(
        reserves, {"reserve_energy_duration_frr_h": 0.25, "reserve_energy_duration_rr_h": 1.0}, [0, 1],
    )
    for hour in range(3):
        assert set(reserves.up_FRR_reserves_at[hour]) == {0, 1}
    reserve_constraint = (
        "ReservoirUpReserveCon", "GroupUpReserveCon", "PrivUpReserveCon",
        "OmegaUpReserveCon", "OmegaUpReserveCon", "PrivUpReserveCon",
        "OmegaUpReserveCon", "OmegaHydroUpReserveCon",
    )[level]
    assert state.model.ReservoirBalanceCon.active
    assert state.model.component(reserve_constraint).active
    assert cascade.get_slack_penalty_expression() is not None
    assert params["max_volume"]["Upper"] == 1_000_000.0

    if level == 7:
        model = state.model
        final_dam_storage = model.SoC_MWh['Omega_hydro', model.TimePeriods.last()]
        assert not model.FinalSoCCon.equality
        assert model.FinalSoCCon.body is final_dam_storage
        assert value(model.FinalSoCCon.lower) == pytest.approx(cascade._L7_split['SoC_init_H'])
        assert model.FinalSoCCon.upper is None


def test_loop_checker_uses_best_parallel_unit_and_physical_flow_scale(caplog):
    model = SimpleNamespace(
        Reservoirs=[0, 1], MaxPgenCas={1: 0.4, 2: 0.6}, MaxPpumpCas={3: 0.5},
        QmaxTurbCas={1: 0.01, 2: 0.01}, QmaxPumpCas={3: 0.01},
    )
    cascade = SimpleNamespace(
        model=model, res_idx_to_name={0: "Upper", 1: "Lower"},
        gen_details={
            1: {"from_res": "Upper", "to_res": "Lower", "can_turbine": True},
            2: {"from_res": "Upper", "to_res": "Lower", "can_turbine": True},
            3: {"from_res": "Upper", "to_res": "Lower", "can_pump": True},
        },
        _get_internal_flow_scale=lambda: 1_000_000.0,
    )
    loops = check_cascade_loops(cascade, baseMVA=100.0)
    assert len(loops) == 1
    assert loops[0]["net_MWh_per_m3"] == pytest.approx(0.001)
    assert {edge[2] for edge in loops[0]["edges"]} == {2, 3}
    assert "Energy-creating cascade loop" in caplog.text
    for stop_at_first in (False, True):
        witness, = check_cascade_loops(cascade, baseMVA=100.0, stop_at_first=stop_at_first)
        assert witness["net_MWh_per_m3"] == pytest.approx(0.001)
        assert check_cascade_loops(cascade, baseMVA=100.0, tol=0.002, stop_at_first=stop_at_first) == []
    model.MaxPgenCas[2] = 0.45
    assert check_cascade_loops(cascade, baseMVA=100.0, stop_at_first=True) == []
