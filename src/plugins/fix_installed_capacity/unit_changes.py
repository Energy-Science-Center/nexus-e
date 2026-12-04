"""Compute each unit's new values from the capacity requests, without I/O.

A request's capacity is spread pro rata over the current Pmax of the units it
selects, candidates included: every unit is scaled by f = capacity / total Pmax.
"""

from collections.abc import Iterable
from dataclasses import dataclass

from .capacity_requests import CapacityRequest, UnitByName, UnitsByTechnology
from .errors import CapacityDataError
from .technology_rules import (
    PUMPED_HYDRO_TECHNOLOGIES,
    RULE_BY_TECHNOLOGY,
    STORAGE_RULES,
    CapacityRule,
    is_daily_pump,
)


@dataclass(frozen=True)
class GeneratorUnit:
    """One genconfiguration row, with its technology and country."""

    gen_config_id: int
    bus_id: int
    gen_id: int
    gen_name: str
    technology: str | None
    country: str | None
    candidate_unit: int
    pmax_mw: float
    pmin_mw: float | None
    emax_mwh: float | None
    emin_mwh: float | None
    profile_id: int | None

    @property
    def is_daily_pump(self) -> bool:
        return is_daily_pump(self.country, self.technology, self.emax_mwh, self.pmax_mw)


@dataclass(frozen=True)
class UnitChange:
    """New values of one unit; the unit becomes existing (CandidateUnit = 0)."""

    request: CapacityRequest
    unit: GeneratorUnit
    pmax_mw: float
    pmin_mw: float | None
    emax_mwh: float | None
    emin_mwh: float | None
    profile_factor: float | None
    """Factor for the unit's scaled profile; None keeps the profile as it is."""


def select_units(
    request: CapacityRequest, units: Iterable[GeneratorUnit]
) -> list[GeneratorUnit]:
    """Return the units of the request's year that its selection names."""
    match request.selection:
        case UnitByName(gen_name=gen_name):
            selected_units = [unit for unit in units if unit.gen_name == gen_name]
        case UnitsByTechnology(country=country, technology=technology):
            selected_units = [
                unit for unit in units
                if unit.country == country and unit.technology == technology
            ]
    if not selected_units:
        raise CapacityDataError(f"{request.label} matches no unit.")
    return selected_units


def check_no_unit_selected_twice(
    selections: Iterable[tuple[CapacityRequest, list[GeneratorUnit]]],
) -> None:
    """Raise if two requests select the same unit, as their factors would clash."""
    request_by_unit: dict[tuple[int, int, int], CapacityRequest] = {}
    for request, units in selections:
        for unit in units:
            unit_key = (unit.gen_config_id, unit.bus_id, unit.gen_id)
            if unit_key in request_by_unit:
                raise CapacityDataError(
                    f"Unit '{unit.gen_name}' is selected by both "
                    f"{request_by_unit[unit_key].label} and {request.label}."
                )
            request_by_unit[unit_key] = request


def compute_unit_changes(
    request: CapacityRequest, units: list[GeneratorUnit]
) -> list[UnitChange]:
    """Return the new values of every selected unit, raising where the request
    cannot be applied without changing what CentIv models."""
    rule = _shared_rule(request, units)
    power_factor = _power_factor(request, units, rule)
    energy_factor_by_unit = _energy_factors(request, units, rule, power_factor)
    profile_factor = _profile_factor(request, units, rule, power_factor)
    unit_changes = []
    for unit in units:
        energy_factor = energy_factor_by_unit.get(unit.gen_name)
        unit_change = UnitChange(
            request=request,
            unit=unit,
            pmax_mw=unit.pmax_mw * power_factor,
            pmin_mw=_scaled(unit.pmin_mw, power_factor),
            emax_mwh=_scaled(unit.emax_mwh, energy_factor),
            emin_mwh=_scaled(unit.emin_mwh, energy_factor),
            profile_factor=None if unit.profile_id is None else profile_factor,
        )
        _check_daily_class_kept(unit, unit_change)
        unit_changes.append(unit_change)
    return unit_changes


def _shared_rule(request: CapacityRequest, units: list[GeneratorUnit]) -> CapacityRule:
    """Return the one rule of the selected units, raising if it is unknown or unsupported."""
    technologies = sorted({unit.technology for unit in units})
    unknown_technologies = [
        technology for technology in technologies if technology not in RULE_BY_TECHNOLOGY
    ]
    if unknown_technologies:
        raise CapacityDataError(
            f"{request.label}: technology {unknown_technologies} is not one "
            f"fix_installed_capacity knows how to scale."
        )
    rules = {RULE_BY_TECHNOLOGY[technology] for technology in technologies}
    if len(rules) != 1:
        raise CapacityDataError(
            f"{request.label}: technologies {technologies} follow different rules."
        )
    rule = rules.pop()
    if rule is CapacityRule.UNSUPPORTED:
        raise CapacityDataError(
            f"{request.label}: {technologies} units are not supported ({rule.value})."
        )
    return rule


def _power_factor(
    request: CapacityRequest, units: list[GeneratorUnit], rule: CapacityRule
) -> float:
    """Return f = requested capacity / current total Pmax of the selection."""
    current_total_mw = sum(unit.pmax_mw for unit in units)
    if current_total_mw <= 0:
        raise CapacityDataError(
            f"{request.label}: the selected units hold {current_total_mw} MW in "
            f"total, so the capacity cannot be spread over them."
        )
    if rule is CapacityRule.HYDRO_STORAGE and request.capacity_mw == 0:
        raise CapacityDataError(
            f"{request.label}: a dam or pump cannot be set to 0 MW, as its inflow "
            f"would have no turbine to leave through."
        )
    return request.capacity_mw / current_total_mw


def _energy_factors(
    request: CapacityRequest,
    units: list[GeneratorUnit],
    rule: CapacityRule,
    power_factor: float,
) -> dict[str, float]:
    """Return each storage unit's Emax factor, by GenName; empty for other rules.

    Daily pumps keep their storage hours (factor f). The rest of Emax_MWh is
    spread pro rata over the current Emax of the other storage units.
    """
    if rule not in STORAGE_RULES:
        if request.emax_mwh is not None:
            raise CapacityDataError(
                f"{request.label}: Emax_MWh must be empty for units that hold no energy."
            )
        return {}
    _check_storage_units(request, units)
    daily_pumps = [unit for unit in units if unit.is_daily_pump]
    other_storage = [unit for unit in units if not unit.is_daily_pump]
    energy_factor_by_unit = {unit.gen_name: power_factor for unit in daily_pumps}
    if not other_storage:
        if request.emax_mwh is not None:
            raise CapacityDataError(
                f"{request.label}: Emax_MWh must be empty, as every selected unit "
                f"is a daily pump and keeps its storage hours."
            )
        return energy_factor_by_unit
    if request.emax_mwh is None:
        raise CapacityDataError(f"{request.label}: Emax_MWh is required for storage units.")
    daily_pump_emax_mwh = sum(unit.emax_mwh * power_factor for unit in daily_pumps)
    remaining_emax_mwh = request.emax_mwh - daily_pump_emax_mwh
    if remaining_emax_mwh < 0:
        raise CapacityDataError(
            f"{request.label}: Emax_MWh {request.emax_mwh} is below the "
            f"{daily_pump_emax_mwh} MWh the daily pumps keep."
        )
    current_other_emax_mwh = sum(unit.emax_mwh for unit in other_storage)
    if current_other_emax_mwh <= 0:
        raise CapacityDataError(
            f"{request.label}: the storage units other than daily pumps hold "
            f"{current_other_emax_mwh} MWh, so Emax_MWh cannot be spread over them."
        )
    energy_factor = remaining_emax_mwh / current_other_emax_mwh
    energy_factor_by_unit.update({unit.gen_name: energy_factor for unit in other_storage})
    return energy_factor_by_unit


def _check_storage_units(request: CapacityRequest, units: list[GeneratorUnit]) -> None:
    """Raise if a storage unit has no Emax, or a pump has no positive Pmax."""
    for unit in units:
        if unit.emax_mwh is None:
            raise CapacityDataError(
                f"{request.label}: storage unit '{unit.gen_name}' has no Emax."
            )
        if unit.technology in PUMPED_HYDRO_TECHNOLOGIES and unit.pmax_mw <= 0:
            raise CapacityDataError(
                f"{request.label}: pump '{unit.gen_name}' has Pmax {unit.pmax_mw} MW, "
                f"so its storage hours are undefined."
            )


def _profile_factor(
    request: CapacityRequest,
    units: list[GeneratorUnit],
    rule: CapacityRule,
    power_factor: float,
) -> float | None:
    """Return the factor for the profile copies, or None if profiles stay as they are.

    PV and wind profiles are MWh at Pmax, so they scale by f. Hydro inflow is
    Pmax x capacity factor, so the capacity factor scales by 1/f and the water stays.
    """
    if rule is CapacityRule.MWH_PROFILE:
        units_without_profile = [unit.gen_name for unit in units if unit.profile_id is None]
        if units_without_profile:
            raise CapacityDataError(
                f"{request.label}: units {units_without_profile} have no profile, "
                f"so their production cannot be scaled."
            )
        return power_factor
    if rule is CapacityRule.HYDRO_STORAGE:
        return 1 / power_factor
    return None


def _check_daily_class_kept(unit: GeneratorUnit, unit_change: UnitChange) -> None:
    """Raise if the change moves a pump into or out of CentIv's daily class."""
    if unit.technology not in PUMPED_HYDRO_TECHNOLOGIES:
        return
    is_daily_after = is_daily_pump(
        unit.country, unit.technology, unit_change.emax_mwh, unit_change.pmax_mw
    )
    if is_daily_after != unit.is_daily_pump:
        hours_before = unit.emax_mwh / unit.pmax_mw
        hours_after = unit_change.emax_mwh / unit_change.pmax_mw
        raise CapacityDataError(
            f"{unit_change.request.label}: pump '{unit.gen_name}' would change "
            f"CentIv's daily pump class, from {hours_before:.1f} h to "
            f"{hours_after:.1f} h of storage."
        )


def _scaled(quantity: float | None, factor: float | None) -> float | None:
    """Return quantity x factor; a NULL quantity, or no factor, keeps the quantity."""
    if quantity is None or factor is None:
        return quantity
    return quantity * factor
