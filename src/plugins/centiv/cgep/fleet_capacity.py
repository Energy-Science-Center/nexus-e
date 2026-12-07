"""Ceilings on total installed capacity -- EXISTING PLUS NEW BUILD -- per fleet of
technologies and country."""

import logging
from collections.abc import Iterable
from dataclasses import dataclass
from enum import Enum

from pyomo.core.expr.numvalue import NumericValue
from pyomo.environ import ConcreteModel, Constraint, Set, value


class FleetCapacityError(ValueError):
    """Base for every max_fleet_capacities failure. Subclasses ValueError because
    each one is a bad value, in a playlist or in the unit data."""


class MalformedFleetEntry(FleetCapacityError):
    """An entry is missing a key, or holds a value of the wrong type or sign."""


class OverlappingFleets(FleetCapacityError):
    """Two entries name the same (technology, country) pair."""


class UnmatchedFleet(FleetCapacityError):
    """No loaded unit carries the entry's technology in the entry's country."""


class UnsupportedCandidate(FleetCapacityError):
    """A candidate whose investment variable this constraint cannot sum."""


class MissingUnitCapacity(FleetCapacityError):
    """A matched unit has no Pmax, so its capacity cannot enter the ceiling."""


class FleetAlreadyAboveCeiling(FleetCapacityError):
    """Capacity the model cannot avoid already exceeds the ceiling."""


CAPACITY_TOLERANCE_MW = 1e-6
"""Slack so a ceiling set exactly at existing capacity is not rejected by float
summation error."""


class InvestmentVariable(Enum):
    """The model variable that decides whether a unit's capacity is built.

    NONE means no variable governs the unit: it stands, and the model can neither
    build nor remove it."""

    NON_DISPATCHABLE = "CandCapacityNonDisp"
    GENBUILD = "GenBuild"
    BATTERY = "BattInv"
    NONE = "existing"


@dataclass(frozen=True)
class Unit:
    """One generator as a capacity ceiling sees it."""

    unit_id: int
    technology: str
    country: str
    pmax_MW: float | None
    """None where the unit data carries no Pmax; a ceiling covering it raises."""
    governed_by: InvestmentVariable | None
    """None where the unit is a candidate whose variable cannot be summed."""
    is_candidate: bool

    @property
    def is_forced(self) -> bool:
        """Whether the model must carry this capacity whatever it decides: either
        no investment variable governs the unit, or it sits in GenBuild as
        existing plant, whose GenBuild is fixed to 1."""
        return (self.governed_by is InvestmentVariable.NONE
                or (self.governed_by is InvestmentVariable.GENBUILD
                    and not self.is_candidate))


@dataclass(frozen=True)
class FleetCapacity:
    """One ceiling as a playlist states it, before it meets any unit."""

    technologies: tuple[str, ...]
    country: str
    max_MW: float
    position: int
    """Index in config.max_fleet_capacities, so an error can name the entry."""

    @classmethod
    def from_entry(cls, entry: dict[str, object], position: int) -> "FleetCapacity":
        """Read one config entry. Raises rather than guessing at a malformed one."""
        try:
            raw_technologies = entry["technologies"]
            country = entry["country"]
            max_MW = float(entry["max_MW"])
        except (KeyError, TypeError, ValueError) as exc:
            raise MalformedFleetEntry(
                f"max_fleet_capacities entry {position} is malformed: {entry!r}. "
                f"Each entry needs 'technologies' (a list), 'country' (a string) "
                f"and 'max_MW' (a number)."
            ) from exc

        # A bare string is the likely TOML slip, and tuple() would split it into
        # one technology per character rather than failing.
        if not isinstance(raw_technologies, (list, tuple)):
            raise MalformedFleetEntry(
                f"max_fleet_capacities entry {position}: 'technologies' must be a "
                f"list, not {type(raw_technologies).__name__} "
                f"({raw_technologies!r}). Write [\"WindOn\"], not \"WindOn\"."
            )

        if max_MW < 0:
            raise MalformedFleetEntry(
                f"max_fleet_capacities entry {position} has a negative ceiling "
                f"({max_MW} MW) for {list(raw_technologies)} in {country}."
            )

        return cls(tuple(raw_technologies), country, max_MW, position)


@dataclass(frozen=True)
class CappedFleet:
    """One ceiling and the units it covers, ready to become a constraint row."""

    capacity: FleetCapacity
    units: tuple[Unit, ...]
    baseMVA: float

    @property
    def label(self) -> str:
        """Names the row a solver log or an infeasibility report points at."""
        return f"{'+'.join(self.capacity.technologies)}@{self.capacity.country}"

    def units_governed_by(self, variable: InvestmentVariable) -> list[Unit]:
        return [unit for unit in self.units if unit.governed_by is variable]

    def unit_ids_governed_by(self, variable: InvestmentVariable) -> list[int]:
        return [unit.unit_id for unit in self.units_governed_by(variable)]

    @property
    def cap_MW(self) -> float:
        return self.capacity.max_MW

    @property
    def cap_pu(self) -> float:
        return self.capacity.max_MW / self.baseMVA

    @property
    def existing_MW(self) -> float:
        """Capacity no investment variable governs. Existing CH conventional is
        NOT counted here: GenBuild carries it, fixed to 1."""
        return sum(unit.pmax_MW
                   for unit in self.units_governed_by(InvestmentVariable.NONE))

    @property
    def existing_pu(self) -> float:
        return self.existing_MW / self.baseMVA

    @property
    def forced_MW(self) -> float:
        """Capacity the model can neither avoid building nor decommission."""
        return sum(unit.pmax_MW for unit in self.units if unit.is_forced)

    @property
    def potential_MW(self) -> float:
        """What the fleet reaches with every candidate in it built."""
        return sum(unit.pmax_MW for unit in self.units)

    def pmax_pu(self, unit: Unit) -> float:
        """GenBuild is a 0/1 decision, so the capacity it builds has to carry
        each unit's own Pmax as its coefficient."""
        return unit.pmax_MW / self.baseMVA


class Fleet:
    """The loaded units, grouped so a ceiling can be applied to any subset."""

    def __init__(self, units: Iterable[Unit]):
        self._units = list(units)

    def matching(self, capacity: FleetCapacity) -> list[Unit]:
        """The units one ceiling covers: exact technology, same country."""
        return [unit for unit in self._units
                if unit.technology in capacity.technologies
                and unit.country == capacity.country]

    def technologies_in(self, country: str) -> list[str]:
        """Every technology present in one country, to name in an error."""
        return sorted({unit.technology for unit in self._units
                       if unit.country == country})

    def cap(self, capacity: FleetCapacity, baseMVA: float) -> CappedFleet:
        """Apply one ceiling to the units it covers. Raises rather than guessing
        on a fleet matching no units, a candidate whose investment variable
        cannot be summed, a missing Pmax, or a ceiling already exceeded."""
        matched = self.matching(capacity)
        if not matched:
            raise UnmatchedFleet(
                f"max_fleet_capacities entry {capacity.position} matches no units: "
                f"{list(capacity.technologies)} in {capacity.country}. "
                f"Technologies present in {capacity.country} are "
                f"{self.technologies_in(capacity.country)}. Matching is exact "
                f"against gendata.Technology."
            )

        # Counting a candidate whose variable cannot be summed as existing plant
        # would silently under-constrain the fleet, so it is refused instead.
        unsupported = [unit for unit in matched if unit.governed_by is None]
        if unsupported:
            unsupported_technologies = sorted({u.technology for u in unsupported})
            raise UnsupportedCandidate(
                f"max_fleet_capacities entry {capacity.position} covers candidate "
                f"unit(s) {sorted(u.unit_id for u in unsupported)} of "
                f"{unsupported_technologies} in {capacity.country} whose investment "
                f"variable is not one this constraint knows how to sum "
                f"(non-dispatchable, CH conventional via GenBuild, or battery). "
                f"Nuclear and non-CH conventional candidates are not supported. "
                f"Counting them as existing would silently under-constrain the ceiling."
            )

        # Pmax 0 is real data (retired plant); None is missing data. Defaulting
        # None to 0 would drop the unit out of the ceiling instead of failing.
        for unit in matched:
            if unit.pmax_MW is None:
                raise MissingUnitCapacity(
                    f"max_fleet_capacities entry {capacity.position}: unit "
                    f"{unit.unit_id} ({unit.technology} in {unit.country}) has no "
                    f"Pmax. Treating it as 0 MW would exempt it from the ceiling."
                )

        capped_fleet = CappedFleet(capacity, tuple(matched), baseMVA)
        if capped_fleet.forced_MW > capacity.max_MW + CAPACITY_TOLERANCE_MW:
            raise FleetAlreadyAboveCeiling(
                f"max_fleet_capacities entry {capacity.position} is infeasible "
                f"before any investment decision: {list(capacity.technologies)} in "
                f"{capacity.country} already has {capped_fleet.forced_MW:.2f} MW "
                f"that the model cannot avoid building or keeping, above the "
                f"ceiling of {capacity.max_MW:.2f} MW. Existing plants cannot be "
                f"decommissioned, so no solution exists. Raise the ceiling or "
                f"change the input data."
            )
        return capped_fleet


def _investment_variable(unit_id: int, generators: dict[int, dict],
                         genbuild_unit_ids: set[int],
                         nondisp_candidate_ids: set[int],
                         battery_candidate_ids: set[int]
                         ) -> InvestmentVariable | None:
    """Which variable governs a unit, or None when it is a candidate whose
    variable this constraint cannot sum.

    GenBuild is tested first because it covers existing CH conventional plant as
    well as candidates, so candidate status cannot decide the answer."""
    if unit_id in genbuild_unit_ids:
        return InvestmentVariable.GENBUILD
    if unit_id in nondisp_candidate_ids:
        return InvestmentVariable.NON_DISPATCHABLE
    if unit_id in battery_candidate_ids:
        return InvestmentVariable.BATTERY
    if generators[unit_id]['CandidateUnit'] == 1:
        return None
    return InvestmentVariable.NONE


def load_fleet(generators: dict[int, dict], units_technology: dict[int, str],
               candidates_nondisp: Iterable[int],
               genbuild_units: Iterable[int] = (),
               candidates_batteries: Iterable[int] = ()) -> Fleet:
    """Build one Unit per loaded generator, tagged with the investment variable
    that governs it."""
    genbuild_unit_ids = set(genbuild_units)
    nondisp_candidate_ids = set(candidates_nondisp)
    battery_candidate_ids = set(candidates_batteries)
    units = []
    for unit_id, technology in units_technology.items():
        pmax_MW = generators[unit_id]['Pmax']
        units.append(Unit(
            unit_id=unit_id,
            technology=technology,
            country=generators[unit_id]['Country'],
            pmax_MW=None if pmax_MW is None else float(pmax_MW),
            governed_by=_investment_variable(
                unit_id, generators, genbuild_unit_ids,
                nondisp_candidate_ids, battery_candidate_ids),
            is_candidate=generators[unit_id]['CandidateUnit'] == 1))
    return Fleet(units)


def _reject_overlap(capacity: FleetCapacity,
                    position_by_pair: dict[tuple[str, str], int]) -> None:
    """Refuse a (technology, country) pair an earlier entry already caps."""
    for technology in capacity.technologies:
        pair = (technology, capacity.country)
        if pair in position_by_pair:
            raise OverlappingFleets(
                f"max_fleet_capacities names {technology} in {capacity.country} "
                f"in both entry {position_by_pair[pair]} and entry "
                f"{capacity.position}. Overlapping fleets are rejected rather "
                f"than guessed at: state one fleet per (technology, country)."
            )
        position_by_pair[pair] = capacity.position


def _log_headroom(capped_fleet: CappedFleet) -> None:
    """Say how much room the ceiling leaves, or that it cannot bind at all."""
    if capped_fleet.potential_MW <= capped_fleet.cap_MW:
        logging.warning(
            "max_fleet_capacities %s: ceiling %.2f MW is at or above the total "
            "available %.2f MW, so the constraint cannot bind.",
            capped_fleet.label, capped_fleet.cap_MW, capped_fleet.potential_MW)
        return
    logging.info(
        "max_fleet_capacities %s: ceiling %.2f MW (existing %.2f MW fixed + at "
        "most %.2f MW new) against %.2f MW available; candidates: %d "
        "non-dispatchable, %d CH conventional, %d battery.",
        capped_fleet.label, capped_fleet.cap_MW, capped_fleet.existing_MW,
        capped_fleet.cap_MW - capped_fleet.existing_MW, capped_fleet.potential_MW,
        len(capped_fleet.units_governed_by(InvestmentVariable.NON_DISPATCHABLE)),
        len(capped_fleet.units_governed_by(InvestmentVariable.GENBUILD)),
        len(capped_fleet.units_governed_by(InvestmentVariable.BATTERY)))


def resolve_fleet_ceilings(max_fleet_capacities: list[dict[str, object]],
                           generators: dict[int, dict],
                           units_technology: dict[int, str],
                           candidates_nondisp: Iterable[int], baseMVA: float,
                           genbuild_units: Iterable[int] = (),
                           candidates_batteries: Iterable[int] = ()
                           ) -> list[CappedFleet]:
    """Match every configured ceiling to the loaded units, one CappedFleet each."""
    if not max_fleet_capacities:
        return []

    fleet = load_fleet(generators, units_technology, candidates_nondisp,
                       genbuild_units, candidates_batteries)
    capped_fleets, position_by_pair = [], {}
    for position, entry in enumerate(max_fleet_capacities):
        capacity = FleetCapacity.from_entry(entry, position)
        _reject_overlap(capacity, position_by_pair)
        capped_fleet = fleet.cap(capacity, baseMVA)
        _log_headroom(capped_fleet)
        capped_fleets.append(capped_fleet)
    return capped_fleets


def _built_capacity_expressions(model: ConcreteModel, capped_fleet: CappedFleet
                                ) -> list[NumericValue]:
    """The capacity each investment variable builds in this fleet, one summable
    expression per variable present. Existing units are not here: they sit in
    the fleet's existing constant.

        non-dispatchable (PV, wind)   CandCapacityNonDisp[g]    candidates only
        CH conventional (GasCC, ...)  GenBuild[g] * Pmax_pu[g]  existing fixed to 1
        battery                       BattInv[g]                candidates only"""
    nondisp = capped_fleet.units_governed_by(InvestmentVariable.NON_DISPATCHABLE)
    genbuild = capped_fleet.units_governed_by(InvestmentVariable.GENBUILD)
    batteries = capped_fleet.units_governed_by(InvestmentVariable.BATTERY)
    expressions = []
    if nondisp:
        expressions.append(sum(model.CandCapacityNonDisp[unit.unit_id]
                               for unit in nondisp))
    if genbuild:
        expressions.append(sum(capped_fleet.pmax_pu(unit)
                               * model.GenBuild[unit.unit_id]
                               for unit in genbuild))
    if batteries:
        expressions.append(sum(model.BattInv[unit.unit_id]
                               for unit in batteries))
    return expressions


def add_constraint(model: ConcreteModel, capped_fleets: list[CappedFleet]) -> None:
    """Add MaxFleetCapacityCon: existing_pu + built <= cap_pu, per fleet.

    Investment stage only: deactivate_constraint() takes it out of the market
    re-solve, whose fixed capacities are rounded up and can exceed the ceiling."""
    if not capped_fleets:
        return

    model.CappedFleets = Set(
        initialize=[capped_fleet.label for capped_fleet in capped_fleets],
        ordered=True)
    by_label = {capped_fleet.label: capped_fleet for capped_fleet in capped_fleets}

    def _rule(m, label):
        capped_fleet = by_label[label]
        built = _built_capacity_expressions(m, capped_fleet)
        if not built:
            # All existing plant; Fleet.cap already checked it fits.
            return Constraint.Skip
        return capped_fleet.existing_pu + sum(built) <= capped_fleet.cap_pu

    model.MaxFleetCapacityCon = Constraint(model.CappedFleets, rule=_rule)


def deactivate_constraint(model: ConcreteModel,
                          capped_fleets: list[CappedFleet]) -> None:
    """Take MaxFleetCapacityCon out of the market re-solve.

    The re-solve fixes each capacity to get_capacity_built(), which rounds every
    unit up to the whole MW, so a ceiling that bound in the investment stage is
    exceeded by up to one MW per unit and would make the re-solve infeasible."""
    if not capped_fleets:
        return
    model.MaxFleetCapacityCon.deactivate()


@dataclass(frozen=True)
class FleetDual:
    """One exported row: what a ceiling allowed, what was built against it, and
    what one more permitted MW was worth."""

    technologies: str
    country: str
    cap_MW: float
    existing_MW: float
    built_MW: float
    dual_CHF_per_MW_yr: float | None
    """None means the solver returned no dual, which is not the same as zero."""

    @property
    def total_MW(self) -> float:
        return self.existing_MW + self.built_MW

    @property
    def headroom_MW(self) -> float:
        return self.cap_MW - self.total_MW

    def as_row(self) -> dict[str, str | float | None]:
        """The exported columns, in order, with the totals filled in."""
        return {"technologies": self.technologies, "country": self.country,
                "cap_MW": self.cap_MW, "existing_MW": self.existing_MW,
                "built_MW": self.built_MW, "total_MW": self.total_MW,
                "headroom_MW": self.headroom_MW,
                "dual_CHF_per_MW_yr": self.dual_CHF_per_MW_yr}


def collect_duals(model: ConcreteModel,
                  capped_fleets: list[CappedFleet]) -> list[FleetDual]:
    """One row per fleet, with the dual in CHF/MW/yr -- the value of one more
    permitted MW, 0 where the ceiling did not bind. Empty when the constraint was
    never built."""
    rows = []
    if not capped_fleets or not hasattr(model, "MaxFleetCapacityCon"):
        return rows

    constraint = model.MaxFleetCapacityCon
    for capped_fleet in capped_fleets:
        built_pu = sum(
            value(model.CandCapacityNonDisp[unit.unit_id]) for unit in
            capped_fleet.units_governed_by(InvestmentVariable.NON_DISPATCHABLE))
        built_pu += sum(
            capped_fleet.pmax_pu(unit) * value(model.GenBuild[unit.unit_id])
            for unit in capped_fleet.units_governed_by(InvestmentVariable.GENBUILD))
        built_pu += sum(
            value(model.BattInv[unit.unit_id]) for unit in
            capped_fleet.units_governed_by(InvestmentVariable.BATTERY))

        dual = None
        if capped_fleet.label in constraint:
            try:
                dual = (model.dual[constraint[capped_fleet.label]]
                        / capped_fleet.baseMVA)
            except KeyError:
                logging.warning(
                    "max_fleet_capacities %s: the solver returned no dual for "
                    "this fleet. The exported cell is empty, which is not zero.",
                    capped_fleet.label)

        rows.append(FleetDual(
            technologies="+".join(capped_fleet.capacity.technologies),
            country=capped_fleet.capacity.country,
            cap_MW=capped_fleet.cap_MW,
            existing_MW=capped_fleet.existing_MW,
            built_MW=built_pu * capped_fleet.baseMVA,
            dual_CHF_per_MW_yr=dual))
    return rows
