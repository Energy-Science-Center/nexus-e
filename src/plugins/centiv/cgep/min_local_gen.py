"""Minimum local generation and storage potential over a season.

`MinLocalGenerationPotentialCon` requires that a country's own generation
*potential* plus its storage capacity over a chosen season reaches a target in
MWh. It is a floor on what the country could supply from its own plant, not on
what the dispatch actually produces:

    generation terms (summed over the season's time periods)
      conventional        max_power_conv[g] * GenBuild[g] * len(T) * tpResolution
      nuclear             max_power_nuclear[g] * Availability[g,t] * tpResolution
      CHP                 CapacityFactorCHP[g,t] * PmaxCHP[g] * tpResolution
      candidate non-disp  PowerProductionRES[g,t] * CandCapacityNonDisp[g] * tpResolution
      existing PV         PowerProductionPV[g,t] * tpResolution
      existing wind       PowerProductionWind[g,t] * tpResolution
      run-of-river        CapacityFactorHydro[g,t] * PmaxHydro[g] * tpResolution

    storage terms (counted once, not per time step)
      hydro dam           MaxEnergyCapacityHydroDam + seasonal natural inflow
      pumped non-daily    MaxEnergyCapacityHydro   + seasonal natural inflow
      pumped daily        MaxEnergyCapacityHydroDay + seasonal natural inflow
      existing battery    MaxEnergyCapacityBatt
      candidate battery   MaxEnergyCapacityCandBatt[g] * BattInv[g]

Candidates enter through whichever investment variable governs them, so the
floor is a statement about the fleet the model chooses to build, not only about
the plant that already exists.

Unlike a fleet capacity ceiling, this is an *annual energy* target: it is only
meaningful over a full year, so the floor is declined when the horizon is
shorter and the run says so.
"""

import logging
import numbers
from collections.abc import Iterable
from dataclasses import dataclass
from enum import Enum
from typing import Protocol

from pyomo.core.expr.numvalue import NumericValue
from pyomo.environ import ConcreteModel, Constraint, value

from .model_year import FULL_YEAR_HOURS


class MinLocalGenError(ValueError):
    """Base for every min_local_gen failure. Subclasses ValueError because each
    one is a bad value, in a playlist or in the unit data."""


class MalformedSeason(MinLocalGenError):
    """min_local_gen_months holds something that is not a calendar month."""


class UnknownCountry(MinLocalGenError):
    """min_local_gen_country names a country holding no units."""


class UnmatchedTechnologies(MinLocalGenError):
    """min_local_gen_technologies matches no unit in the country."""


class FloorAlreadyUnreachable(MinLocalGenError):
    """Only fixed plant is in scope and it falls short of the floor, so no
    investment decision can reach it."""


# Day-of-year at which each month starts and ends, for a non-leap year.
_MONTH_START_DAY = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334]
_MONTH_END_DAY = [31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334, 365]

ALL_TECHNOLOGIES = "all"
"""The min_local_gen_technologies value that means: do not filter by technology."""


class SeasonSettings(Protocol):
    """The config attributes this module reads. Declared here so the signature
    says what a caller has to supply, without importing Config."""

    force_min_local_gen: bool
    timeperiods: int
    resolution_in_days: int
    min_local_gen_country: str
    min_local_gen_technologies: list[str] | str
    min_local_gen_months: list[int]
    min_local_gen_target_MWh: float


class HourMapping(Protocol):
    """The ChangeResolution attribute this module reads: original hour of the
    year to the model period that kept it."""

    mappingdict: dict[int, int]


class PotentialSource(Enum):
    """The model expression a unit's seasonal potential comes from.

    The value names the Pyomo component, so a reader can find the term."""

    CONVENTIONAL = "GenBuild"
    NUCLEAR = "Availability"
    CHP = "CapacityFactorCHP"
    CANDIDATE_NONDISP = "CandCapacityNonDisp"
    EXISTING_PV = "PowerProductionPV"
    EXISTING_WIND = "PowerProductionWind"
    RUN_OF_RIVER = "CapacityFactorHydro"
    HYDRO_DAM = "MaxEnergyCapacityHydroDam"
    PUMPED_NOT_DAILY = "MaxEnergyCapacityHydro"
    PUMPED_DAILY = "MaxEnergyCapacityHydroDay"
    EXISTING_BATTERY = "MaxEnergyCapacityBatt"
    CANDIDATE_BATTERY = "MaxEnergyCapacityCandBatt"


@dataclass(frozen=True)
class Unit:
    """One generator as the winter floor sees it."""

    unit_id: int
    technology: str
    country: str
    pmax_MW: float | None
    """None where the unit data carries no Pmax; only the sources that use a
    capacity coefficient read it."""
    supplies: PotentialSource


@dataclass(frozen=True)
class SeasonalTarget:
    """The floor as a playlist states it, before it meets any unit."""

    country: str
    technologies: tuple[str, ...] | str
    """A tuple of technology names, or ALL_TECHNOLOGIES."""
    months: tuple[int, ...]
    target_MWh: float

    @classmethod
    def from_config(cls, config: SeasonSettings) -> "SeasonalTarget":
        """Read the five min_local_gen settings. Raises on a month that is not
        a calendar month, which would otherwise select no hours in silence."""
        for month in config.min_local_gen_months:
            if not 1 <= month <= 12:
                raise MalformedSeason(
                    f"min_local_gen_months contains {month!r}, which is not a "
                    f"calendar month number. Use 1 (January) through 12 "
                    f"(December)."
                )
        technologies = config.min_local_gen_technologies
        return cls(
            country=config.min_local_gen_country,
            technologies=(ALL_TECHNOLOGIES if technologies == ALL_TECHNOLOGIES
                          else tuple(technologies)),
            months=tuple(config.min_local_gen_months),
            target_MWh=float(config.min_local_gen_target_MWh))

    @property
    def covers_every_technology(self) -> bool:
        return self.technologies == ALL_TECHNOLOGIES

    def covers(self, technology: str, country: str) -> bool:
        """Whether a unit of this technology in this country counts towards the
        floor. Matching is exact against gendata.Technology."""
        return country == self.country and (self.covers_every_technology
                                            or technology in self.technologies)


@dataclass(frozen=True)
class MinGenerationFloor:
    """The target and the units that can meet it, ready to become a constraint."""

    target: SeasonalTarget
    units: tuple[Unit, ...]
    time_periods: tuple[int, ...]
    tpResolution: float
    baseMVA: float

    @property
    def target_pu(self) -> float:
        return self.target.target_MWh / self.baseMVA

    def units_supplying(self, source: PotentialSource) -> list[Unit]:
        return [unit for unit in self.units if unit.supplies is source]

    def unit_ids_supplying(self, source: PotentialSource) -> list[int]:
        return [unit.unit_id for unit in self.units_supplying(source)]

    def pmax_pu(self, unit: Unit) -> float:
        """The capacity coefficient the conventional and nuclear terms carry."""
        return unit.pmax_MW / self.baseMVA


def season_time_periods(months: tuple[int, ...],
                        res_change: HourMapping) -> tuple[int, ...]:
    """Model period indices covering the given calendar months.

    Original hours are mapped through ChangeResolution.mappingdict, so a
    day-sampled run keeps only the season hours that survived the sampling."""
    included_hours = set()
    for month in months:
        first = _MONTH_START_DAY[month - 1] * 24
        last = _MONTH_END_DAY[month - 1] * 24
        included_hours.update(range(first, last))

    periods = {res_change.mappingdict[hour] for hour in included_hours
               if hour in res_change.mappingdict}

    logging.debug(
        "min_local_gen: %d season hours out of %d in the resolution mapping "
        "resolve to %d model time periods.",
        len(included_hours), len(res_change.mappingdict), len(periods))
    return tuple(sorted(periods))


def _potential_source(unit_id: int,
                      by_source: dict[PotentialSource, set[int]]
                      ) -> PotentialSource | None:
    """Which model expression gives this unit its potential, None if nothing.

    Candidates are tested before existing PV and wind: a candidate appears in
    those lists too, and scales with the capacity invested in rather than with
    a fixed profile."""
    for source in PotentialSource:
        if unit_id in by_source[source]:
            return source
    return None


def load_units(target: SeasonalTarget, generators: dict[int, dict],
               units_technology: dict[int, str],
               by_source: dict[PotentialSource, set[int]]
               ) -> tuple[Unit, ...]:
    """One Unit per in-scope generator that contributes to the floor, each
    tagged with the model expression its potential comes from."""
    units = []
    for unit_id in sorted(set().union(*by_source.values())):
        technology = units_technology.get(unit_id)
        if technology is None:
            continue
        if not target.covers(technology, generators[unit_id]['Country']):
            continue
        source = _potential_source(unit_id, by_source)
        if source is None:
            continue
        pmax_MW = generators[unit_id]['Pmax']
        units.append(Unit(
            unit_id=unit_id,
            technology=technology,
            country=generators[unit_id]['Country'],
            pmax_MW=None if pmax_MW is None else float(pmax_MW),
            supplies=source))
    return tuple(units)


def _reject_empty_scope(target: SeasonalTarget, generators: dict[int, dict],
                        units_technology: dict[int, str]) -> None:
    """Refuse a country or a technology filter that selects nothing, which would
    otherwise surface as an unexplained infeasibility after a full solve."""
    in_country = [unit_id for unit_id in units_technology
                  if generators[unit_id]['Country'] == target.country]
    if not in_country:
        countries = sorted({generators[unit_id]['Country']
                            for unit_id in units_technology})
        raise UnknownCountry(
            f"min_local_gen_country is {target.country!r}, which holds no "
            f"units. Countries present in the dataset are {countries}."
        )
    if target.covers_every_technology:
        return
    if not any(units_technology[unit_id] in target.technologies
               for unit_id in in_country):
        available = sorted({units_technology[unit_id] for unit_id in in_country})
        raise UnmatchedTechnologies(
            f"min_local_gen_technologies {list(target.technologies)} matches no "
            f"units in {target.country}. Technologies present in "
            f"{target.country} are {available}. Matching is exact against "
            f"gendata.Technology."
        )


def _log_scope(floor: MinGenerationFloor) -> None:
    """Say what the floor covers, so a run's log shows which plant can meet it."""
    counts = ", ".join(
        f"{len(floor.units_supplying(source))} {source.name.lower()}"
        for source in PotentialSource if floor.units_supplying(source))
    logging.info(
        "min_local_gen: %.0f MWh floor over months %s in %s across %d time "
        "periods; units in scope: %s.",
        floor.target.target_MWh, list(floor.target.months), floor.target.country,
        len(floor.time_periods), counts or "none")


def _by_source(conv_units: Iterable[int], nuclear_units: Iterable[int],
               chp_units: Iterable[int], candidates_nondisp: Iterable[int],
               pv_units: Iterable[int], wind_units: Iterable[int],
               ror_units: Iterable[int], hydro_dam: Iterable[int],
               hydro_pumped_notdaily: Iterable[int],
               hydro_pumped_daily: Iterable[int],
               existing_batteries: Iterable[int],
               candidates_batteries: Iterable[int]
               ) -> dict[PotentialSource, set[int]]:
    """The caller's unit lists, keyed by the source each one feeds."""
    return {
        PotentialSource.CONVENTIONAL: set(conv_units),
        PotentialSource.NUCLEAR: set(nuclear_units),
        PotentialSource.CHP: set(chp_units),
        PotentialSource.CANDIDATE_NONDISP: set(candidates_nondisp),
        PotentialSource.EXISTING_PV: set(pv_units),
        PotentialSource.EXISTING_WIND: set(wind_units),
        PotentialSource.RUN_OF_RIVER: set(ror_units),
        PotentialSource.HYDRO_DAM: set(hydro_dam),
        PotentialSource.PUMPED_NOT_DAILY: set(hydro_pumped_notdaily),
        PotentialSource.PUMPED_DAILY: set(hydro_pumped_daily),
        PotentialSource.EXISTING_BATTERY: set(existing_batteries),
        PotentialSource.CANDIDATE_BATTERY: set(candidates_batteries),
    }


def _horizon_suits_an_annual_target(config: SeasonSettings) -> bool:
    """Whether the run is long enough for an annual energy target to mean
    anything. A target over a partial year is not the target that was asked
    for, so it is declined aloud rather than enforced as a fraction."""
    if config.timeperiods == FULL_YEAR_HOURS:
        return True
    logging.warning(
        "force_min_local_gen is active but timeperiods is %d, not %d; "
        "MinLocalGenerationPotentialCon skipped. The target is an annual "
        "energy figure and has no meaning over a partial year.",
        config.timeperiods, FULL_YEAR_HOURS)
    return False


def resolve(config: SeasonSettings, generators: dict[int, dict],
            units_technology: dict[int, str], baseMVA: float,
            res_change: HourMapping,
            conv_units: Iterable[int] = (), nuclear_units: Iterable[int] = (),
            ror_units: Iterable[int] = (),
            candidates_nondisp: Iterable[int] = (),
            pv_units: Iterable[int] = (), wind_units: Iterable[int] = (),
            hydro_dam: Iterable[int] = (),
            hydro_pumped_notdaily: Iterable[int] = (),
            hydro_pumped_daily: Iterable[int] = (),
            existing_batteries: Iterable[int] = (),
            candidates_batteries: Iterable[int] = (),
            chp_units: Iterable[int] = ()) -> MinGenerationFloor | None:
    """Match the min_local_gen configuration to the loaded units.

    None when no floor should be built: the toggle is off, the horizon is not a
    full year, the target is zero, or the months select no model period. Raises
    on a malformed season, an unknown country, or a filter matching nothing."""
    if not config.force_min_local_gen:
        return None
    if not _horizon_suits_an_annual_target(config):
        return None

    # The season is read before the zero-target check, so a malformed month is
    # still reported on a run that would decline the floor anyway.
    target = SeasonalTarget.from_config(config)
    if target.target_MWh == 0:
        logging.warning(
            "force_min_local_gen is active but min_local_gen_target_MWh is 0; "
            "MinLocalGenerationPotentialCon skipped.")
        return None

    _reject_empty_scope(target, generators, units_technology)

    time_periods = season_time_periods(target.months, res_change)
    if not time_periods:
        logging.warning(
            "min_local_gen: months %s resolve to no model time periods at "
            "resolution_in_days %s; MinLocalGenerationPotentialCon skipped.",
            list(target.months), config.resolution_in_days)
        return None

    floor = MinGenerationFloor(
        target=target,
        units=load_units(target, generators, units_technology, _by_source(
            conv_units, nuclear_units, chp_units, candidates_nondisp, pv_units,
            wind_units, ror_units, hydro_dam, hydro_pumped_notdaily,
            hydro_pumped_daily, existing_batteries, candidates_batteries)),
        time_periods=time_periods,
        tpResolution=config.resolution_in_days,
        baseMVA=baseMVA)
    _log_scope(floor)
    return floor


def _generation_potential(model: ConcreteModel,
                          floor: MinGenerationFloor) -> NumericValue:
    """The season's generation potential, in per-unit energy."""
    T = floor.time_periods
    tpRes = floor.tpResolution
    source = PotentialSource
    return (
        sum(floor.pmax_pu(u) * model.GenBuild[u.unit_id] * len(T) * tpRes
            for u in floor.units_supplying(source.CONVENTIONAL))
        + sum(floor.pmax_pu(u) * model.Availability[u.unit_id, t] * tpRes
              for u in floor.units_supplying(source.NUCLEAR) for t in T)
        + sum(model.CapacityFactorCHP[u.unit_id, t] * model.PmaxCHP[u.unit_id] * tpRes
              for u in floor.units_supplying(source.CHP) for t in T)
        + sum(model.PowerProductionRES[u.unit_id, t]
              * model.CandCapacityNonDisp[u.unit_id] * tpRes
              for u in floor.units_supplying(source.CANDIDATE_NONDISP) for t in T)
        + sum(model.PowerProductionPV[u.unit_id, t] * tpRes
              for u in floor.units_supplying(source.EXISTING_PV) for t in T)
        + sum(model.PowerProductionWind[u.unit_id, t] * tpRes
              for u in floor.units_supplying(source.EXISTING_WIND) for t in T)
        + sum(model.CapacityFactorHydro[u.unit_id, t] * model.PmaxHydro[u.unit_id] * tpRes
              for u in floor.units_supplying(source.RUN_OF_RIVER) for t in T)
    )


def _storage_potential(model: ConcreteModel,
                       floor: MinGenerationFloor) -> NumericValue:
    """The season's storage contribution, in per-unit energy. Counted once each,
    not per time step, plus the natural inflow arriving over the season."""
    T = floor.time_periods
    tpRes = floor.tpResolution
    source = PotentialSource
    return (
        sum(model.MaxEnergyCapacityHydroDam[u.unit_id]
            + sum(model.MaxPowerTurbineHydroDam[u.unit_id]
                  * model.HourlyInflowsDam[u.unit_id, t] * tpRes for t in T)
            for u in floor.units_supplying(source.HYDRO_DAM))
        + sum(model.MaxEnergyCapacityHydro[u.unit_id]
              + sum(model.MaxPowerTurbineHydro[u.unit_id]
                    * model.HourlyInflows[u.unit_id, t] * tpRes for t in T)
              for u in floor.units_supplying(source.PUMPED_NOT_DAILY))
        + sum(model.MaxEnergyCapacityHydroDay[u.unit_id]
              + sum(tpRes * model.MaxPowerTurbineHydroDay[u.unit_id]
                    * model.HourlyInflowsDay[u.unit_id, t] for t in T)
              for u in floor.units_supplying(source.PUMPED_DAILY))
        + sum(model.MaxEnergyCapacityBatt[u.unit_id]
              for u in floor.units_supplying(source.EXISTING_BATTERY))
        + sum(model.MaxEnergyCapacityCandBatt[u.unit_id] * model.BattInv[u.unit_id]
              for u in floor.units_supplying(source.CANDIDATE_BATTERY))
    )


def add_constraint(model: ConcreteModel, floor: MinGenerationFloor | None) -> None:
    """Add MinLocalGenerationPotentialCon: seasonal potential >= target.

    Investment stage only. The market re-solve reuses this model with the
    investment variables fixed, so call deactivate() before it."""
    if floor is None:
        return

    def _rule(m):
        total = _generation_potential(m, floor) + _storage_potential(m, floor)

        # Nothing in scope carries an investment or dispatch variable, so the
        # floor is settled by the input data alone and Pyomo cannot hold it as
        # a constraint. Say which way it went rather than letting Pyomo raise
        # on a bare Python bool.
        if isinstance(total, numbers.Real):
            if total >= floor.target_pu:
                logging.warning(
                    "min_local_gen: every unit in scope is fixed plant, whose "
                    "%.0f MWh of seasonal potential already meets the %.0f MWh "
                    "floor. No decision can violate it, so no constraint is added.",
                    total * floor.baseMVA, floor.target.target_MWh)
                return Constraint.Skip
            raise FloorAlreadyUnreachable(
                f"min_local_gen is infeasible before any investment decision: "
                f"every unit in scope is fixed plant totalling "
                f"{total * floor.baseMVA:.0f} MWh of seasonal potential, below "
                f"the floor of {floor.target.target_MWh:.0f} MWh. No investment "
                f"can raise it. Lower the target, widen "
                f"min_local_gen_technologies, or change the input data."
            )

        return total >= floor.target_pu

    model.MinLocalGenerationPotentialCon = Constraint(rule=_rule)


def _potential_by_source(model: ConcreteModel,
                         floor: MinGenerationFloor) -> dict[PotentialSource, float]:
    """Realised seasonal potential per source, in MWh.

    Evaluated after a solve, so investment variables carry their chosen values:
    this is the potential of the fleet the model actually built, not the upper
    bound if everything were built."""
    one_source_only = {}
    for source in PotentialSource:
        units = floor.units_supplying(source)
        if not units:
            one_source_only[source] = 0.0
            continue
        single = MinGenerationFloor(
            target=floor.target, units=tuple(units),
            time_periods=floor.time_periods, tpResolution=floor.tpResolution,
            baseMVA=floor.baseMVA)
        total = (_generation_potential(model, single)
                 + _storage_potential(model, single))
        one_source_only[source] = value(total) * floor.baseMVA
    return one_source_only


def deactivate(model: ConcreteModel, floor: MinGenerationFloor | None) -> None:
    """Take the floor off the model before the market re-solve.

    That stage fixes the investment variables and rounds small capacities down
    to zero, so a floor that was met by a hair can land just under its target
    and make the dispatch infeasible. The investment it governs is already
    decided, so re-imposing it can only reject a solution stage one accepted."""
    if floor is None or not hasattr(model, "MinLocalGenerationPotentialCon"):
        return
    model.MinLocalGenerationPotentialCon.deactivate()
    logging.info(
        "min_local_gen: floor deactivated for the market re-solve; the "
        "investment it governs is already fixed.")


@dataclass(frozen=True)
class FloorOutcome:
    """One exported row: what the floor asked for, what the built fleet could
    supply, and what one more required MWh was worth."""

    target: SeasonalTarget
    time_periods: int
    potential_by_source: dict[PotentialSource, float]
    dual_CHF_per_MWh: float | None
    """None means no dual was available, which is not the same as zero."""

    @property
    def achieved_MWh(self) -> float:
        return sum(self.potential_by_source.values())

    @property
    def headroom_MWh(self) -> float:
        return self.achieved_MWh - self.target.target_MWh

    def as_row(self) -> dict[str, str | float | int | None]:
        """The exported columns, in order, with the per-source split appended."""
        row = {
            "country": self.target.country,
            "technologies": (ALL_TECHNOLOGIES
                             if self.target.covers_every_technology
                             else "+".join(self.target.technologies)),
            "months": "+".join(str(month) for month in self.target.months),
            "time_periods": self.time_periods,
            "target_MWh": self.target.target_MWh,
            "achieved_MWh": self.achieved_MWh,
            "headroom_MWh": self.headroom_MWh,
            "dual_CHF_per_MWh": self.dual_CHF_per_MWh,
        }
        row.update({f"{source.name.lower()}_MWh": MWh
                    for source, MWh in self.potential_by_source.items()})
        return row


def collect_duals(model: ConcreteModel, floor: MinGenerationFloor | None,
                  baseMVA: float) -> list[FloorOutcome]:
    """One row: the target, the potential that met it, headroom, and the dual.

    The dual is what one more required MWh costs, in CHF/MWh, positive while the
    floor binds because raising a floor can only add cost. Empty when the floor
    was never built."""
    if floor is None or not hasattr(model, "MinLocalGenerationPotentialCon"):
        return []

    constraint = model.MinLocalGenerationPotentialCon
    dual = None
    # The solver's own value, not negated: the raw dual is d(cost)/d(bound)
    # for a floor as for a ceiling, so a floor's is already positive.
    try:
        dual = model.dual[constraint] / baseMVA
    except KeyError:
        logging.warning(
            "min_local_gen: the solver returned no dual for the floor. The "
            "exported cell is empty, which is not zero.")

    return [FloorOutcome(
        target=floor.target,
        time_periods=len(floor.time_periods),
        potential_by_source=_potential_by_source(model, floor),
        dual_CHF_per_MWh=dual)]
