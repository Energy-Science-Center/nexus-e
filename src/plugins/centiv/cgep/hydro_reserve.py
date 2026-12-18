"""Swiss hydro reserve ("Wasserkraftreserve"): a floor on stored hydro energy.

A storage-energy floor, not a balancing reserve: the FCR/FRR/RR reserve power of hydro units
is set elsewhere (`HydroGenerators.set_hydro_power_dam_reserves`).

    sum over participating units g of SoC[g, t]  >=  R / baseMVA     for every t

Participating units: Swiss dam and non-daily pumped units with Emax >= threshold.
The floor stays active in the market re-solve. Design: GitHub issue #21.
"""

import logging
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Protocol

import pandas as pd
from pyomo.environ import ConcreteModel, Constraint, value

MWH_PER_GWH = 1000.0

BINDING_DUAL_THRESHOLD_CHF_PER_MWH = 0.01
"""A period binds when its dual exceeds this (1 Rappen per MWh). The solves use
barrier without crossover, so duals carry noise of the order of the solver
tolerance; the threshold separates that noise from a price signal."""

_NON_LEAP_YEAR = 2001
"""Any non-leap year: the model year has 8760 hours, so labels use 365 days."""

HOURLY_FILE = "HydroReserveDual.csv"
SUMMARY_FILE = "HydroReserveSummary.csv"


class HydroReserveError(ValueError):
    """Base for every hydro reserve failure."""


class InvalidReserveSetting(HydroReserveError):
    """A required hydro_reserve_* setting is missing or out of range."""


class ReserveNeedsConventionalHydro(HydroReserveError):
    """The flag is on with a hydro cascade model; it supports only hydro_aggregation_level = -1."""


class NoParticipatingUnits(HydroReserveError):
    """No Swiss seasonal storage unit reaches the Emax threshold."""


class ReserveExceedsStorage(HydroReserveError):
    """R is larger than the reservoir capacity of all participating units."""


class InitialStorageBelowReserve(HydroReserveError):
    """The participating units start below R, so the first period is infeasible."""


class MissingReserveDual(HydroReserveError):
    """The solve returned no dual for HydroReserveCon."""


class ReserveSettings(Protocol):
    """The Config attributes this module reads."""

    force_hydro_reserve: bool
    hydro_reserve_MWh: float | None
    hydro_reserve_min_unit_GWh: float | None


@dataclass(frozen=True)
class ReserveFloor:
    """The floor as built: settings plus the units that hold it."""

    floor_MWh: float
    min_unit_GWh: float
    unit_ids: tuple[int, ...]
    participating_Emax_MWh: float
    initial_stored_MWh: float

    @classmethod
    def from_settings(
        cls,
        model: ConcreteModel,
        settings: ReserveSettings,
        swiss_unit_ids: Collection[int],
        baseMVA: float,
    ) -> "ReserveFloor":  # quoted: the class is not defined yet
        """Check the settings and return the floor with its participating units, in MWh.

        Daily pumped units are never read: their storage is in `MaxEnergyCapacityHydroDay`.
        """
        floor_MWh = settings.hydro_reserve_MWh
        min_unit_GWh = settings.hydro_reserve_min_unit_GWh
        if floor_MWh is None or floor_MWh <= 0:
            raise InvalidReserveSetting(
                f"force_hydro_reserve is on, so hydro_reserve_MWh must be a "
                f"positive number of MWh, got {floor_MWh!r}."
            )
        if min_unit_GWh is None or min_unit_GWh < 0:
            raise InvalidReserveSetting(
                f"force_hydro_reserve is on, so hydro_reserve_min_unit_GWh must be "
                f"a non-negative number of GWh, got {min_unit_GWh!r}."
            )

        storage_by_unit = _seasonal_storage_MWh(model, swiss_unit_ids, baseMVA)
        unit_ids = tuple(
            sorted(
                g for g, storage in storage_by_unit.items()
                if storage.emax_MWh >= min_unit_GWh * MWH_PER_GWH
            )
        )
        if not unit_ids:
            raise NoParticipatingUnits(
                f"No Swiss dam or non-daily pumped unit has Emax >= "
                f"{min_unit_GWh} GWh (hydro_reserve_min_unit_GWh)."
            )
        participating_Emax_MWh = sum(storage_by_unit[g].emax_MWh for g in unit_ids)
        if floor_MWh > participating_Emax_MWh:
            raise ReserveExceedsStorage(
                f"hydro_reserve_MWh = {floor_MWh} MWh exceeds the summed Emax "
                f"{participating_Emax_MWh} MWh of the {len(unit_ids)} participating units."
            )
        initial_stored_MWh = sum(storage_by_unit[g].initial_MWh for g in unit_ids)
        if initial_stored_MWh < floor_MWh:
            raise InitialStorageBelowReserve(
                f"The participating units start with {initial_stored_MWh} MWh "
                f"(E_ini x Emax), below hydro_reserve_MWh = {floor_MWh} MWh; the "
                f"floor would be infeasible in the first period."
            )
        return cls(
            floor_MWh=floor_MWh,
            min_unit_GWh=min_unit_GWh,
            unit_ids=unit_ids,
            participating_Emax_MWh=participating_Emax_MWh,
            initial_stored_MWh=initial_stored_MWh,
        )


def add_reserve_constraint(
    model: ConcreteModel,
    settings: ReserveSettings,
    swiss_unit_ids: Collection[int],
    baseMVA: float,
) -> ReserveFloor | None:
    """Add HydroReserveCon to the model and return the floor; return None when the flag is off.

    Call after the hydro formulations of `gen_hydro.py` are set up. Raises a
    HydroReserveError when a setting or the unit data cannot hold the floor.
    """
    if not settings.force_hydro_reserve:
        logging.info("hydro reserve off")
        return None
    floor = ReserveFloor.from_settings(model, settings, swiss_unit_ids, baseMVA)
    model.HydroReserveCon = Constraint(
        model.TimePeriods,
        rule=lambda m, t: sum(m.SoC[g, t] for g in floor.unit_ids)
        >= floor.floor_MWh / baseMVA,
    )
    logging.info(
        "hydro reserve on: floor %.1f MWh, threshold %.3f GWh, %d units, "
        "Emax %.1f MWh, initial storage %.1f MWh",
        floor.floor_MWh,
        floor.min_unit_GWh,
        len(floor.unit_ids),
        floor.participating_Emax_MWh,
        floor.initial_stored_MWh,
    )
    return floor


@dataclass(frozen=True)
class SeasonalStorage:
    """Reservoir capacity and initial storage of one unit, in MWh."""

    emax_MWh: float
    initial_MWh: float


def _seasonal_storage_MWh(
    model: ConcreteModel, swiss_unit_ids: Collection[int], baseMVA: float
) -> dict[int, SeasonalStorage]:
    """Return the storage of each Swiss dam and non-daily pumped unit, by unit id."""
    storage_by_unit: dict[int, SeasonalStorage] = {}
    for emax_param, initial_param in (
        (model.MaxEnergyCapacityHydroDam, model.CapacityT0HydroDam),
        (model.MaxEnergyCapacityHydro, model.CapacityT0Hydro),
    ):
        for g in emax_param:
            if g in swiss_unit_ids:
                storage_by_unit[g] = SeasonalStorage(
                    emax_MWh=value(emax_param[g]) * baseMVA,
                    initial_MWh=value(initial_param[g]) * baseMVA,
                )
    return storage_by_unit


def collect_reserve_duals(
    model: ConcreteModel,
    floor: ReserveFloor,
    baseMVA: float,
    hour_of_year: Mapping[int, int],
) -> pd.DataFrame:
    """Return one row per model period with the dual in CHF/MWh and the stored energy in MWh.

    hour_of_year maps a model period to its hour of the year
    (`ChangeResolution.revmapping`).
    """
    period_records = []
    for t in model.TimePeriods:
        reserve_row = model.HydroReserveCon[t]
        if reserve_row not in model.dual:
            raise MissingReserveDual(
                f"The solve returned no dual for HydroReserveCon[{t}]. Duals "
                f"exist only for a linear program, e.g. with "
                f"continvest_required = True."
            )
        period_records.append(
            {
                "period": t,
                "hour_of_year": hour_of_year[t],
                "dual_CHF_per_MWh": model.dual[reserve_row] / baseMVA,
                "reserve_stored_MWh": sum(value(model.SoC[g, t]) for g in floor.unit_ids)
                * baseMVA,
                "floor_MWh": floor.floor_MWh,
            }
        )
    return pd.DataFrame(period_records)


def summarise_reserve_duals(hourly_duals: pd.DataFrame, floor: ReserveFloor) -> pd.DataFrame:
    """Return one row with the floor, its units, the summed dual and the binding window.

    sum_dual_CHF_per_MWh is the marginal system cost of raising R by 1 MWh.
    """
    binding = hourly_duals[hourly_duals["dual_CHF_per_MWh"] > BINDING_DUAL_THRESHOLD_CHF_PER_MWH]
    first_hour = int(binding["hour_of_year"].min()) if len(binding) else None
    last_hour = int(binding["hour_of_year"].max()) if len(binding) else None
    reserve_summary = {
        "floor_MWh": floor.floor_MWh,
        "min_unit_GWh": floor.min_unit_GWh,
        "n_units": len(floor.unit_ids),
        "participating_Emax_MWh": floor.participating_Emax_MWh,
        "initial_stored_MWh": floor.initial_stored_MWh,
        "sum_dual_CHF_per_MWh": hourly_duals["dual_CHF_per_MWh"].sum(),
        "n_binding_periods": len(binding),
        "first_binding_hour_of_year": first_hour,
        "first_binding_label": hour_label(first_hour),
        "last_binding_hour_of_year": last_hour,
        "last_binding_label": hour_label(last_hour),
        "binding_dual_threshold_CHF_per_MWh": BINDING_DUAL_THRESHOLD_CHF_PER_MWH,
    }
    return pd.DataFrame([reserve_summary])


def hour_label(hour_of_year: int | None) -> str | None:
    """Return 'MM-DD HH:00' on a 365-day calendar, or None when no period binds."""
    if hour_of_year is None:
        return None
    hour_start = datetime(_NON_LEAP_YEAR, 1, 1) + timedelta(hours=hour_of_year)
    return hour_start.strftime("%m-%d %H:00")


def write_reserve_outputs(
    model: ConcreteModel,
    floor: ReserveFloor,
    baseMVA: float,
    hour_of_year: Mapping[int, int],
    results_folder: str,
) -> None:
    """Write HydroReserveDual.csv and HydroReserveSummary.csv to results_folder and log the summary.

    The one call after each solve; the values come from collect_reserve_duals and
    summarise_reserve_duals.
    """
    hourly_duals = collect_reserve_duals(model, floor, baseMVA, hour_of_year)
    reserve_summary = summarise_reserve_duals(hourly_duals, floor)
    folder = Path(results_folder)
    folder.mkdir(parents=True, exist_ok=True)
    hourly_duals.to_csv(folder / HOURLY_FILE, index=False)
    reserve_summary.to_csv(folder / SUMMARY_FILE, index=False)
    logging.info("hydro reserve summary (%s): %s", folder.name, reserve_summary.iloc[0].to_dict())
