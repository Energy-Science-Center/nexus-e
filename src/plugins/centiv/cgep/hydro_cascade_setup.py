"""Prepare the measured inputs and build the Swiss hydro cascade model."""

import json
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pandas as pd
from pyomo.environ import value

from .cascade_factors import compute_cascade_factors
from .check_cascade_loops import check_cascade_loops
from .gen_hydrocasc import HydroDetailCascade
from .gen_hydrocasc_agg import HydroAggCascade
from .hydro_aggregation.strategy import ReservoirParameters

if TYPE_CHECKING:
    from .system_state import SystemState

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class HydroCascadeSettings:
    level: int
    groups_file: str
    scenario_year: int
    base_mva: float
    time_step_hours: float
    results_folder: Path


def fill_swiss_ror_cascade_flags(generators: Sequence[dict[str, Any]]) -> None:
    """Fill missing cascade flags for Swiss run-of-river units, preserving explicit values."""
    filled = 0
    for generator in generators:
        if generator.get("Country") != "CH" or generator.get("Technology") != "RoR":
            continue
        for key in ("HydroCHAgg", "HydroCHCasc"):
            current = generator.get(key)
            if pd.isna(current) or current == "":
                generator[key] = 1
                filled += 1
    logger.debug("Filled %d missing Swiss run-of-river cascade flags", filled)


def read_reservoir_inflows(
    reservoirs: Sequence[dict[str, Any]], hours: int,
) -> dict[str, dict[int, float]]:
    inflows: dict[str, dict[int, float]] = {}
    total_volume = 0.0
    for reservoir in reservoirs:
        name = reservoir["resname"]
        if name in inflows:
            continue
        raw = reservoir.get("timeSeries")
        if raw:
            values = json.loads(raw) if isinstance(raw, (str, bytes, bytearray)) else raw
            inflows[name] = {hour: round(values[hour], 5) for hour in range(hours)}
        else:
            logger.warning("No inflow time series for reservoir %s. Using zero inflow.", name)
            inflows[name] = dict.fromkeys(range(hours), 0.0)
        volume = sum(inflows[name].values())
        total_volume += volume
        logger.debug("Reservoir %s receives %.0f m³ over %d hours", name, volume, hours)
    if inflows:
        logger.info("Natural reservoir inflow over %d hours: %.0f m³", hours, total_volume)
    return inflows


def build_hydro_cascade(
    state: "SystemState", generators: list[dict[str, Any]],
    reservoirs: Sequence[dict[str, Any]], connected_generator_ids: Sequence[int],
    inflows: dict[str, dict[int, float]], settings: HydroCascadeSettings,
) -> tuple[HydroDetailCascade, ReservoirParameters]:
    """Add cascade power, flow and storage constraints to the existing system model."""
    for generator in generators:
        generator["from_res"] = generator.get("idResUp")
        generator["to_res"] = generator.get("idResLow")
    connected = {
        generators[generator_id][direction]
        for generator_id in connected_generator_ids
        for direction in ("from_res", "to_res")
    }
    modeled_reservoirs = [reservoir for reservoir in reservoirs if reservoir["resname"] in connected]
    names = [reservoir["resname"] for reservoir in modeled_reservoirs]
    orphaned = {reservoir["resname"] for reservoir in reservoirs if reservoir["resname"]} - connected
    if orphaned:
        logger.info("Reservoirs without an active cascade generator: %s", sorted(orphaned))

    level = settings.level
    if level == 0:
        cascade = HydroDetailCascade(state, names, generators, connected_generator_ids, settings.base_mva)
    else:
        groups = None
        if level == 1 and settings.groups_file:
            with open(settings.groups_file) as stream:
                groups = json.load(stream)
            logger.info("Loaded %d hydro reservoir group mappings", len(groups))
        cascade = HydroAggCascade(state, names, generators, connected_generator_ids, settings.base_mva,
                                  reservoir_groups=groups, aggregation_level=level)

    cascade.power_gen_rule_casc()
    if level != 6:
        cascade.add_downstream_energy_values(use="weighted_avg", verbose=True)
    _limit_reversible_unit_roundtrip_efficiency(cascade)
    cascade.pump_power_rule_casc()
    if level not in (6, 7):
        _log_reversible_unit_energy_ratios(cascade, settings.base_mva)
    if level == 0:
        violations = check_cascade_loops(cascade, settings.base_mva, stop_at_first=True)
        if violations:
            raise RuntimeError(
                "Detected an energy-creating hydro loop. "
                "Fix QP/QT/Pmax/Pmin or topology before solving."
            )
    cascade.set_flowlimits(ror_spill_factor=5)

    max_volume = {reservoir["resname"]: reservoir["stor_max"] * 1000 for reservoir in modeled_reservoirs}
    parameters: ReservoirParameters = {
        "max_volume": max_volume,
        "min_volume": dict.fromkeys(names, 0.0),
        "natural_inflow_rate": {(name, hour): flow for name, series in inflows.items()
                                for hour, flow in series.items()},
        "initial_volume": {name: volume * 0.5 for name, volume in max_volume.items()},
        "final_volume_target_fraction": dict.fromkeys(names, 1.0),
        "time_step_duration_hours": settings.time_step_hours,
        "tpResolution": settings.time_step_hours,
    }
    if level in (6, 7):
        parameters["cascade_factors"] = compute_cascade_factors(
            pd.DataFrame(generators), settings.scenario_year,
            pd.DataFrame(modeled_reservoirs, columns=("resname", "stor_max")).set_index("resname"),
        )
    else:
        ledger = settings.results_folder / "hydro_ledger"
        ledger.mkdir(parents=True, exist_ok=True)
        cascade.diagnose_natural_inflow_energy(
            parameters, label=f"L{level} gross natural inflow",
            out_csv=ledger / f"L{level}_natural_inflow_energy_by_reservoir.csv",
            input_units="m3_per_h",
        )
    cascade.add_reservoir_dynamics_constraints(parameters)
    return cascade, parameters


def _limit_reversible_unit_roundtrip_efficiency(cascade: HydroDetailCascade, target: float = 0.8) -> None:
    """Reduce maximum pumping flow before the pumping constraint fixes its value."""
    for generator_id in cascade.pump_storage_units:
        pgen = cascade.pmax_turbine_map.get(generator_id, 0)
        ppump = cascade.pmax_pump_map.get(generator_id, 0)
        qturb = cascade.qmax_turbine_map.get(generator_id, 0)
        qpump = cascade.qmax_pump_map.get(generator_id, 0)
        if not (pgen > 0 and ppump > 0 and qturb > 0 and qpump > 0):
            continue
        limit = target * qturb * ppump / pgen
        if qpump > limit:
            cascade.qmax_pump_map[generator_id] = limit
            logger.debug("Capped unit %s at %.2f round-trip efficiency; pump flow %.3f → %.3f m³/s",
                         generator_id, target, qpump, limit)


def _log_reversible_unit_energy_ratios(cascade: HydroDetailCascade, base_mva: float) -> None:
    model = cascade.model
    for generator_id in cascade.pump_storage_units:
        parameters = (model.MaxPgenCas, model.MaxPpumpCas, model.QmaxTurbCas, model.QmaxPumpCas)
        if not all(generator_id in parameter for parameter in parameters):
            logger.debug("Unit %s is missing a reversible power or flow parameter", generator_id)
            continue
        pgen, ppump, qturb, qpump = (value(parameter[generator_id]) for parameter in parameters)
        if not (pgen > 0 and ppump > 0 and qturb > 0 and qpump > 0):
            continue
        flow_scale = cascade._get_internal_flow_scale()
        turbine_yield = pgen * base_mva / (qturb * flow_scale)
        pump_yield = ppump * base_mva / (qpump * flow_scale)
        ratio = turbine_yield / pump_yield
        level = logging.WARNING if ratio >= 0.9 else logging.DEBUG
        logger.log(level, "Unit %s turbine yield %.6g MWh/m³, pump cost %.6g MWh/m³, ratio %.4f",
                   generator_id, turbine_yield, pump_yield, ratio)


def log_cascade_reserve_diagnostics(cascade: HydroDetailCascade) -> None:
    for include_skipped in (True, False):
        cascade.diagnose_reserve_volume_delta_ratios(
            top_n=100, threshold=0.02, include_skipped_reservoirs=include_skipped,
        )
