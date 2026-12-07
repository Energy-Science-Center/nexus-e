"""Tests for fleet_capacity: ceilings on installed capacity per fleet.

No database we run has existing Swiss wind or PV, so the "existing" half of the
ceiling is unreachable from integration tests and is exercised synthetically here.
The one solver-driven case stays in nexus-e-framework: it needs Gurobi."""

import logging
import re
from dataclasses import dataclass

import pytest
from pyomo.environ import ConcreteModel, NonNegativeReals, Suffix, Var

import src.plugins.centiv.cgep.fleet_capacity as fleet_capacity
from src.plugins.centiv.cgep.fleet_capacity import (FleetAlreadyAboveCeiling, InvestmentVariable,
                            MalformedFleetEntry, MissingUnitCapacity,
                            OverlappingFleets, UnmatchedFleet,
                            UnsupportedCandidate)

BASE_MVA = 100.0

NONDISP = InvestmentVariable.NON_DISPATCHABLE
GENBUILD = InvestmentVariable.GENBUILD
BATTERY = InvestmentVariable.BATTERY
EXISTING = InvestmentVariable.NONE
UNSUMMABLE = None
"""A candidate whose investment variable the constraint cannot sum, such as a
nuclear or a non-CH conventional candidate."""


@dataclass(frozen=True)
class UnitSpec:
    """One generator to place in the test database."""

    technology: str
    country: str
    pmax_MW: float | None
    governed_by: InvestmentVariable | None


class UnitTable:
    """The four structures resolve_fleet_ceilings reads, built from {id: UnitSpec}.

    Arrange only: every test calls resolve_fleet_ceilings itself. The production
    code rediscovers each unit's investment variable from the id lists below;
    governed_by only decides which list a unit goes into."""

    def __init__(self, specs: dict[int, UnitSpec]):
        self.generators = {
            unit_id: {"Country": spec.country, "Pmax": spec.pmax_MW,
                      "CandidateUnit": 0 if spec.governed_by is EXISTING else 1}
            for unit_id, spec in specs.items()}
        self.technology = {unit_id: spec.technology
                           for unit_id, spec in specs.items()}
        self.nondisp = [unit_id for unit_id, spec in specs.items()
                        if spec.governed_by is NONDISP]
        self.genbuild = [unit_id for unit_id, spec in specs.items()
                         if spec.governed_by is GENBUILD]
        self.batteries = [unit_id for unit_id, spec in specs.items()
                          if spec.governed_by is BATTERY]


def pmax_pu_by_id(capped_fleet) -> dict[int, float]:
    """The per-unit coefficient the GenBuild capacity carries, by unit id."""
    return {unit.unit_id: capped_fleet.pmax_pu(unit)
            for unit in capped_fleet.units}


def model_carrying(capped_fleets: list, built_pu: float = 0.0) -> ConcreteModel:
    """A model with the fleet constraint on it and every investment variable set
    to built_pu. The dual Suffix is attached but left empty, as before a solve."""
    unit_ids = sorted({unit.unit_id for fleet in capped_fleets
                       for unit in fleet.units})
    model = ConcreteModel()
    model.CandCapacityNonDisp = Var(unit_ids, domain=NonNegativeReals,
                                    initialize=built_pu)
    model.GenBuild = Var(unit_ids, domain=NonNegativeReals, initialize=built_pu)
    model.BattInv = Var(unit_ids, domain=NonNegativeReals, initialize=built_pu)
    model.dual = Suffix(direction=Suffix.IMPORT)
    fleet_capacity.add_constraint(model, capped_fleets)
    return model


class TestFleetCapacityFromEntry:
    """Reading one playlist entry, before it meets any unit."""

    def test_malformed_entry_raises(self):
        # Arrange
        entry = {"technologies": ["WindOn"], "country": "CH"}   # no max_MW
        expected = (
            "max_fleet_capacities entry 0 is malformed: {'technologies': "
            "['WindOn'], 'country': 'CH'}. Each entry needs 'technologies' (a "
            "list), 'country' (a string) and 'max_MW' (a number).")

        # Act & Assert
        with pytest.raises(MalformedFleetEntry, match=re.escape(expected)):
            fleet_capacity.FleetCapacity.from_entry(entry, 0)

    def test_technologies_as_a_string_raises_instead_of_splitting(self):
        """tuple("WindOn") yields one technology per character, which then fails
        as an overlap between an entry and itself rather than as the TOML slip
        it is."""
        # Arrange
        entry = {"technologies": "WindOn", "country": "CH", "max_MW": 500.0}
        expected = (
            "max_fleet_capacities entry 0: 'technologies' must be a list, not "
            "str ('WindOn'). Write [\"WindOn\"], not \"WindOn\".")

        # Act & Assert
        with pytest.raises(MalformedFleetEntry, match=re.escape(expected)):
            fleet_capacity.FleetCapacity.from_entry(entry, 0)

    def test_negative_ceiling_raises(self):
        # Arrange
        entry = {"technologies": ["WindOn"], "country": "CH", "max_MW": -5.0}
        expected = ("max_fleet_capacities entry 0 has a negative ceiling "
                    "(-5.0 MW) for ['WindOn'] in CH.")

        # Act & Assert
        with pytest.raises(MalformedFleetEntry, match=re.escape(expected)):
            fleet_capacity.FleetCapacity.from_entry(entry, 0)

    def test_a_well_formed_entry_keeps_its_position(self):
        """The position is what every error message uses to name the entry."""
        # Arrange
        entry = {"technologies": ["WindOn", "WindOff"], "country": "CH",
                 "max_MW": 1000.0}

        # Act
        capacity = fleet_capacity.FleetCapacity.from_entry(entry, 3)

        # Assert
        assert capacity.technologies == ("WindOn", "WindOff")
        assert capacity.country == "CH"
        assert capacity.max_MW == 1000.0
        assert capacity.position == 3


class TestResolveFleetCeilings:
    """Matching configured ceilings to the loaded units."""

    def test_existing_capacity_counts_towards_the_ceiling(self):
        """The ceiling is existing + new, so existing capacity eats the headroom."""
        # Arrange
        units = UnitTable({
            1: UnitSpec("WindOn", "CH", 300.0, EXISTING),
            2: UnitSpec("WindOn", "CH", 900.0, NONDISP),
        })
        entries = [{"technologies": ["WindOn"], "country": "CH", "max_MW": 1000.0}]

        # Act
        resolved = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild, candidates_batteries=units.batteries)

        # Assert
        assert len(resolved) == 1
        capped_fleet = resolved[0]
        assert capped_fleet.existing_MW == pytest.approx(300.0)
        assert capped_fleet.existing_pu == pytest.approx(3.0)
        assert capped_fleet.cap_pu == pytest.approx(10.0)
        assert capped_fleet.unit_ids_governed_by(NONDISP) == [2]
        assert capped_fleet.unit_ids_governed_by(EXISTING) == [1]
        # 1000 total minus 300 already standing leaves 700 for new build, even
        # though 900 MW of candidate potential exists.
        assert capped_fleet.cap_MW - capped_fleet.existing_MW == pytest.approx(700.0)

    def test_existing_above_the_ceiling_raises_rather_than_going_infeasible(self):
        """Existing plant cannot be decommissioned, so this has no solution."""
        # Arrange
        units = UnitTable({
            1: UnitSpec("WindOn", "CH", 1200.0, EXISTING),
            2: UnitSpec("WindOn", "CH", 500.0, NONDISP),
        })
        entries = [{"technologies": ["WindOn"], "country": "CH", "max_MW": 1000.0}]
        expected = (
            "max_fleet_capacities entry 0 is infeasible before any investment "
            "decision: ['WindOn'] in CH already has 1200.00 MW that the model "
            "cannot avoid building or keeping, above the ceiling of 1000.00 MW. "
            "Existing plants cannot be decommissioned, so no solution exists. "
            "Raise the ceiling or change the input data.")

        # Act & Assert
        with pytest.raises(FleetAlreadyAboveCeiling, match=re.escape(expected)):
            fleet_capacity.resolve_fleet_ceilings(
                entries, units.generators, units.technology, units.nondisp,
                BASE_MVA, genbuild_units=units.genbuild,
                candidates_batteries=units.batteries)

    def test_fleet_of_only_existing_units_is_accepted_when_it_fits(self):
        # Arrange
        units = UnitTable({1: UnitSpec("WindOn", "CH", 400.0, EXISTING)})
        entries = [{"technologies": ["WindOn"], "country": "CH", "max_MW": 1000.0}]

        # Act
        resolved = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild, candidates_batteries=units.batteries)

        # Assert
        assert resolved[0].unit_ids_governed_by(NONDISP) == []
        assert resolved[0].existing_MW == pytest.approx(400.0)

    def test_several_technologies_in_one_entry_form_a_single_fleet(self):
        """["WindOn","WindOff"] caps their SUM, not each separately."""
        # Arrange
        units = UnitTable({
            1: UnitSpec("WindOn", "CH", 800.0, NONDISP),
            2: UnitSpec("WindOff", "CH", 700.0, NONDISP),
        })
        entries = [{"technologies": ["WindOn", "WindOff"], "country": "CH",
                    "max_MW": 1000.0}]

        # Act
        resolved = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild, candidates_batteries=units.batteries)

        # Assert
        assert len(resolved) == 1
        assert sorted(resolved[0].unit_ids_governed_by(NONDISP)) == [1, 2]
        assert resolved[0].potential_MW == pytest.approx(1500.0)

    def test_matching_is_exact_and_country_scoped(self):
        """A loose or substring match would silently cap a different fleet than
        the one the playlist named."""
        # Arrange
        units = UnitTable({
            1: UnitSpec("WindOn", "CH", 500.0, NONDISP),
            2: UnitSpec("WindOn", "DE", 900.0, NONDISP),   # other country
            3: UnitSpec("WindOff", "CH", 400.0, NONDISP),  # other technology
        })
        entries = [{"technologies": ["WindOn"], "country": "CH", "max_MW": 1000.0}]

        # Act
        resolved = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild, candidates_batteries=units.batteries)

        # Assert
        assert resolved[0].unit_ids_governed_by(NONDISP) == [1]

    def test_unmatched_technology_raises_and_names_what_is_available(self):
        # Arrange
        units = UnitTable({1: UnitSpec("WindOn", "CH", 500.0, NONDISP)})
        entries = [{"technologies": ["any_unknown_technology"], "country": "CH",
                    "max_MW": 1000.0}]
        expected = (
            "max_fleet_capacities entry 0 matches no units: "
            "['any_unknown_technology'] in CH. Technologies present in CH are "
            "['WindOn']. Matching is exact against gendata.Technology.")

        # Act & Assert
        with pytest.raises(UnmatchedFleet, match=re.escape(expected)):
            fleet_capacity.resolve_fleet_ceilings(
                entries, units.generators, units.technology, units.nondisp,
                BASE_MVA, genbuild_units=units.genbuild,
                candidates_batteries=units.batteries)

    def test_missing_pmax_raises_instead_of_counting_as_zero(self):
        """A None Pmax defaulted to 0 gives the unit a zero coefficient, so it
        builds free of the ceiling. Pmax 0 is real data and must still pass."""
        # Arrange
        units = UnitTable({1: UnitSpec("GasCC", "CH", None, GENBUILD)})
        entries = [{"technologies": ["GasCC"], "country": "CH", "max_MW": 500.0}]

        # Act & Assert
        with pytest.raises(MissingUnitCapacity):
            fleet_capacity.resolve_fleet_ceilings(
                entries, units.generators, units.technology, units.nondisp,
                BASE_MVA, genbuild_units=units.genbuild,
                candidates_batteries=units.batteries)

    def test_zero_pmax_is_accepted_as_retired_plant(self):
        """691 rows in the study databases carry Pmax 0 for plant retired that
        year."""
        # Arrange
        units = UnitTable({1: UnitSpec("GasCC", "CH", 0.0, GENBUILD),
                           2: UnitSpec("GasCC", "CH", 400.0, GENBUILD)})
        entries = [{"technologies": ["GasCC"], "country": "CH", "max_MW": 500.0}]

        # Act
        capped_fleet = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild,
            candidates_batteries=units.batteries)[0]

        # Assert
        assert pmax_pu_by_id(capped_fleet)[1] == 0.0
        assert capped_fleet.potential_MW == pytest.approx(400.0)

    def test_ceiling_exactly_at_existing_capacity_survives_float_noise(self):
        """0.1+0.1+0.1 is 0.30000000000000004, so an exact-fit ceiling would
        raise without CAPACITY_TOLERANCE_MW."""
        # Arrange
        units = UnitTable({unit_id: UnitSpec("WindOn", "CH", 0.1, EXISTING)
                           for unit_id in (1, 2, 3)})
        entries = [{"technologies": ["WindOn"], "country": "CH", "max_MW": 0.3}]

        # Act
        capped_fleet = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild,
            candidates_batteries=units.batteries)[0]

        # Assert
        assert capped_fleet.existing_MW > 0.3     # the sum genuinely overshoots
        assert capped_fleet.cap_MW == 0.3

    @pytest.mark.parametrize("cap_mw, headroom", [(1000.0, 1000.0), (500.0, 500.0)])
    def test_study_wind_ceilings(self, cap_mw, headroom):
        """2035 caps CH wind at 1.0 GW and 2030 at 0.5 GW, against 1313.65 MW of
        candidate potential and no existing Swiss wind."""
        # Arrange
        units = UnitTable({1: UnitSpec("WindOn", "CH", 1313.65, NONDISP)})
        entries = [{"technologies": ["WindOn"], "country": "CH", "max_MW": cap_mw}]

        # Act
        capped_fleet = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild,
            candidates_batteries=units.batteries)[0]

        # Assert
        assert capped_fleet.existing_MW == 0.0
        assert capped_fleet.potential_MW == pytest.approx(1313.65)
        assert capped_fleet.cap_MW - capped_fleet.existing_MW == pytest.approx(
            headroom)
        # The ceiling is below the available potential, so it can actually bind.
        # If this ever flips, the cap does nothing and the run is meaningless.
        assert capped_fleet.cap_MW < capped_fleet.potential_MW

    def test_fleet_label_is_stable_and_readable(self):
        """The label indexes the Pyomo Set, so it names the constraint a solver
        log or an infeasibility report points at."""
        # Arrange
        units = UnitTable({
            1: UnitSpec("WindOn", "CH", 500.0, NONDISP),
            2: UnitSpec("WindOff", "CH", 400.0, NONDISP),
        })
        entries = [{"technologies": ["WindOn", "WindOff"], "country": "CH",
                    "max_MW": 800.0}]

        # Act
        resolved = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild, candidates_batteries=units.batteries)

        # Assert
        assert resolved[0].label == "WindOn+WindOff@CH"

    def test_candidate_of_an_unknown_kind_raises_instead_of_being_skipped(self):
        """A candidate whose investment variable we cannot sum must not be
        counted as existing plant, which would under-constrain the ceiling."""
        # Arrange
        units = UnitTable({1: UnitSpec("Mystery", "CH", 400.0, UNSUMMABLE)})
        entries = [{"technologies": ["Mystery"], "country": "CH",
                    "max_MW": 1000.0}]
        expected = (
            "max_fleet_capacities entry 0 covers candidate unit(s) [1] of "
            "['Mystery'] in CH whose investment variable is not one this "
            "constraint knows how to sum (non-dispatchable, CH conventional via "
            "GenBuild, or battery). Nuclear and non-CH conventional candidates "
            "are not supported. Counting them as existing would silently "
            "under-constrain the ceiling.")

        # Act & Assert
        with pytest.raises(UnsupportedCandidate, match=re.escape(expected)):
            fleet_capacity.resolve_fleet_ceilings(
                entries, units.generators, units.technology, units.nondisp,
                BASE_MVA, genbuild_units=units.genbuild,
                candidates_batteries=units.batteries)

    def test_mixed_fleet_with_one_wrong_kind_still_raises(self):
        """One unsummable unit must not be quietly dropped from an otherwise
        valid fleet, which would cap the rest at a ceiling meant to cover all of
        them. The message names unit 2, so this cannot pass on the
        single-bad-unit error instead."""
        # Arrange
        units = UnitTable({
            1: UnitSpec("WindOn", "CH", 500.0, NONDISP),
            2: UnitSpec("Mystery", "CH", 300.0, UNSUMMABLE),
        })
        entries = [{"technologies": ["WindOn", "Mystery"], "country": "CH",
                    "max_MW": 1000.0}]
        expected = (
            "max_fleet_capacities entry 0 covers candidate unit(s) [2] of "
            "['Mystery'] in CH whose investment variable is not one this "
            "constraint knows how to sum (non-dispatchable, CH conventional via "
            "GenBuild, or battery). Nuclear and non-CH conventional candidates "
            "are not supported. Counting them as existing would silently "
            "under-constrain the ceiling.")

        # Act & Assert
        with pytest.raises(UnsupportedCandidate, match=re.escape(expected)):
            fleet_capacity.resolve_fleet_ceilings(
                entries, units.generators, units.technology, units.nondisp,
                BASE_MVA, genbuild_units=units.genbuild,
                candidates_batteries=units.batteries)

    def test_existing_plant_is_not_mistaken_for_a_wrong_kind_candidate(self):
        """CandidateUnit = 0 is genuinely existing and must still be accepted."""
        # Arrange
        units = UnitTable({
            1: UnitSpec("WindOn", "CH", 300.0, EXISTING),
            2: UnitSpec("WindOn", "CH", 900.0, NONDISP),
        })
        entries = [{"technologies": ["WindOn"], "country": "CH", "max_MW": 1000.0}]

        # Act
        resolved = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild, candidates_batteries=units.batteries)

        # Assert
        assert resolved[0].existing_MW == pytest.approx(300.0)

    def test_gascc_fleet_is_classified_as_genbuild(self):
        """GenBuild is a 0/1 decision, so unlike CandCapacityNonDisp each unit
        carries its own capacity as the coefficient."""
        # Arrange
        units = UnitTable({
            1: UnitSpec("GasCC", "CH", 400.0, GENBUILD),
            2: UnitSpec("GasCC", "CH", 300.0, GENBUILD),
        })
        entries = [{"technologies": ["GasCC"], "country": "CH", "max_MW": 500.0}]

        # Act
        capped_fleet = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild,
            candidates_batteries=units.batteries)[0]

        # Assert
        assert sorted(capped_fleet.unit_ids_governed_by(GENBUILD)) == [1, 2]
        assert capped_fleet.unit_ids_governed_by(NONDISP) == []
        assert capped_fleet.unit_ids_governed_by(BATTERY) == []
        assert capped_fleet.potential_MW == pytest.approx(700.0)
        assert pmax_pu_by_id(capped_fleet)[1] == pytest.approx(4.0)
        assert pmax_pu_by_id(capped_fleet)[2] == pytest.approx(3.0)

    def test_battery_fleet_is_classified_as_battery(self):
        """Classification only: no test drives BattInv through a solve, so this
        path is not known to clamp."""
        # Arrange
        units = UnitTable({1: UnitSpec("Battery-TSO", "CH", 800.0, BATTERY)})
        entries = [{"technologies": ["Battery-TSO"], "country": "CH",
                    "max_MW": 500.0}]

        # Act
        capped_fleet = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild,
            candidates_batteries=units.batteries)[0]

        # Assert
        assert capped_fleet.unit_ids_governed_by(BATTERY) == [1]
        assert capped_fleet.unit_ids_governed_by(GENBUILD) == []
        assert capped_fleet.unit_ids_governed_by(NONDISP) == []

    def test_one_fleet_may_mix_kinds(self):
        """A ceiling over wind and gas together sums two different variables."""
        # Arrange
        units = UnitTable({
            1: UnitSpec("WindOn", "CH", 600.0, NONDISP),
            2: UnitSpec("GasCC", "CH", 400.0, GENBUILD),
            3: UnitSpec("WindOn", "CH", 200.0, EXISTING),
        })
        entries = [{"technologies": ["WindOn", "GasCC"], "country": "CH",
                    "max_MW": 900.0}]

        # Act
        capped_fleet = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild,
            candidates_batteries=units.batteries)[0]

        # Assert
        assert capped_fleet.unit_ids_governed_by(NONDISP) == [1]
        assert capped_fleet.unit_ids_governed_by(GENBUILD) == [2]
        assert capped_fleet.existing_MW == pytest.approx(200.0)
        assert capped_fleet.potential_MW == pytest.approx(1200.0)

    def test_existing_ch_conventional_is_not_double_counted(self):
        """GenBuild covers existing CH plant (fixed to 1), so those units belong
        in the capacity GenBuild builds, NOT also in the existing constant --
        otherwise the ceiling would charge them twice."""
        # Arrange
        units = UnitTable({
            1: UnitSpec("GasCC", "CH", 300.0, GENBUILD),  # existing, fixed to 1
            2: UnitSpec("GasCC", "CH", 400.0, GENBUILD),  # candidate
        })
        entries = [{"technologies": ["GasCC"], "country": "CH", "max_MW": 900.0}]

        # Act
        capped_fleet = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild,
            candidates_batteries=units.batteries)[0]

        # Assert
        assert sorted(capped_fleet.unit_ids_governed_by(GENBUILD)) == [1, 2]
        assert capped_fleet.unit_ids_governed_by(EXISTING) == []
        assert capped_fleet.existing_MW == 0.0     # GenBuild carries it instead
        assert capped_fleet.potential_MW == pytest.approx(700.0)

    def test_cap_below_existing_genbuild_capacity_raises(self):
        """Existing CH conventional plant sits in the GenBuild set with GenBuild
        fixed to 1, so its capacity is forced even though it is not in the
        existing constant. Checking existing_MW alone would miss it and the model
        would go infeasible only after a full solve."""
        # Arrange
        units = UnitTable({
            1: UnitSpec("GasCC", "CH", 102.0, GENBUILD),  # existing, fixed to 1
            2: UnitSpec("GasCC", "CH", 900.0, GENBUILD),  # candidate, free
        })
        units.generators[1]["CandidateUnit"] = 0       # mark unit 1 as existing
        entries = [{"technologies": ["GasCC"], "country": "CH", "max_MW": 50.0}]
        expected = (
            "max_fleet_capacities entry 0 is infeasible before any investment "
            "decision: ['GasCC'] in CH already has 102.00 MW that the model "
            "cannot avoid building or keeping, above the ceiling of 50.00 MW. "
            "Existing plants cannot be decommissioned, so no solution exists. "
            "Raise the ceiling or change the input data.")

        # Act & Assert
        with pytest.raises(FleetAlreadyAboveCeiling, match=re.escape(expected)):
            fleet_capacity.resolve_fleet_ceilings(
                entries, units.generators, units.technology, units.nondisp,
                BASE_MVA, genbuild_units=units.genbuild,
                candidates_batteries=units.batteries)

    def test_cap_above_forced_genbuild_capacity_is_accepted(self):
        """The counterpart of test_cap_below_existing_genbuild_capacity_raises:
        forced capacity under the ceiling must resolve normally, or that guard
        would be refusing feasible runs."""
        # Arrange
        units = UnitTable({
            1: UnitSpec("GasCC", "CH", 102.0, GENBUILD),
            2: UnitSpec("GasCC", "CH", 900.0, GENBUILD),
        })
        units.generators[1]["CandidateUnit"] = 0
        entries = [{"technologies": ["GasCC"], "country": "CH", "max_MW": 500.0}]

        # Act
        capped_fleet = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild,
            candidates_batteries=units.batteries)[0]

        # Assert
        assert sorted(capped_fleet.unit_ids_governed_by(GENBUILD)) == [1, 2]
        assert capped_fleet.unit_ids_governed_by(EXISTING) == []

    # --- a whole playlist: several entries against one set of units -------

    def test_no_caps_configured_resolves_to_nothing(self):
        # Arrange
        units = UnitTable({1: UnitSpec("WindOn", "CH", 500.0, NONDISP)})

        # Act
        resolved = fleet_capacity.resolve_fleet_ceilings(
            [], units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild, candidates_batteries=units.batteries)

        # Assert
        assert resolved == []

    def test_overlapping_fleets_are_rejected(self):
        """Two ceilings covering the same unit would make which one binds
        arbitrary, so the pair is refused rather than resolved by precedence."""
        # Arrange
        units = UnitTable({
            1: UnitSpec("WindOn", "CH", 500.0, NONDISP),
            2: UnitSpec("WindOff", "CH", 400.0, NONDISP),
        })
        entries = [
            {"technologies": ["WindOn"], "country": "CH", "max_MW": 600.0},
            {"technologies": ["WindOn", "WindOff"], "country": "CH",
             "max_MW": 900.0},
        ]

        # Act & Assert
        with pytest.raises(OverlappingFleets):
            fleet_capacity.resolve_fleet_ceilings(
                entries, units.generators, units.technology, units.nondisp,
                BASE_MVA, genbuild_units=units.genbuild,
                candidates_batteries=units.batteries)

    def test_same_technology_in_two_countries_is_fine(self):
        # Arrange
        units = UnitTable({
            1: UnitSpec("WindOn", "CH", 500.0, NONDISP),
            2: UnitSpec("WindOn", "DE", 900.0, NONDISP),
        })
        entries = [
            {"technologies": ["WindOn"], "country": "CH", "max_MW": 400.0},
            {"technologies": ["WindOn"], "country": "DE", "max_MW": 800.0},
        ]

        # Act
        resolved = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild, candidates_batteries=units.batteries)

        # Assert
        assert [fleet.capacity.country for fleet in resolved] == ["CH", "DE"]


class TestCollectDuals:
    """The exported row per fleet, after the investment solve."""

    def test_a_bound_ceiling_reports_its_dual_per_MW(self):
        """The solver returns the dual in the model's per-unit terms, so it is
        divided by baseMVA to reach CHF per MW per year."""
        # Arrange
        units = UnitTable({1: UnitSpec("WindOn", "CH", 900.0, NONDISP)})
        entries = [{"technologies": ["WindOn"], "country": "CH", "max_MW": 400.0}]
        capped_fleet = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild,
            candidates_batteries=units.batteries)[0]
        model = model_carrying([capped_fleet], built_pu=4.0)
        model.dual[model.MaxFleetCapacityCon["WindOn@CH"]] = 1678.11

        # Act
        rows = fleet_capacity.collect_duals(model, [capped_fleet])

        # Assert
        assert rows[0].dual_CHF_per_MW_yr == pytest.approx(16.7811)
        assert rows[0].built_MW == pytest.approx(400.0)
        assert rows[0].headroom_MW == pytest.approx(0.0)

    def test_a_missing_dual_is_logged_rather_than_passed_off_as_zero(self, caplog):
        """The solver can return no dual for a row. An empty cell is not
        0 CHF/MW/yr, and a reader of the CSV cannot tell the two apart, so the
        run says which it is."""
        # Arrange
        units = UnitTable({1: UnitSpec("WindOn", "CH", 900.0, NONDISP)})
        entries = [{"technologies": ["WindOn"], "country": "CH", "max_MW": 400.0}]
        capped_fleet = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild,
            candidates_batteries=units.batteries)[0]
        model = model_carrying([capped_fleet])   # dual Suffix attached but empty

        # Act
        with caplog.at_level(logging.WARNING):
            rows = fleet_capacity.collect_duals(model, [capped_fleet])

        # Assert
        assert rows[0].dual_CHF_per_MW_yr is None
        assert ("max_fleet_capacities WindOn@CH: the solver returned no dual for "
                "this fleet. The exported cell is empty, which is not zero."
                ) in caplog.text


class TestDeactivateConstraint:
    """The ceiling leaves the model before the market re-solve."""

    def test_the_ceiling_is_inactive_for_the_market_re_solve(self):
        """The re-solve fixes capacities rounded up to the whole MW. With the
        ceiling still active, a fleet that bound in the investment stage is over
        its cap by the rounding and the re-solve is infeasible."""
        # Arrange
        units = UnitTable({1: UnitSpec("WindOn", "CH", 900.0, NONDISP)})
        entries = [{"technologies": ["WindOn"], "country": "CH", "max_MW": 400.0}]
        capped_fleets = fleet_capacity.resolve_fleet_ceilings(
            entries, units.generators, units.technology, units.nondisp, BASE_MVA,
            genbuild_units=units.genbuild,
            candidates_batteries=units.batteries)
        model = model_carrying(capped_fleets, built_pu=4.0)
        assert model.MaxFleetCapacityCon.active

        # Act
        fleet_capacity.deactivate_constraint(model, capped_fleets)

        # Assert
        assert not model.MaxFleetCapacityCon.active
        assert not model.MaxFleetCapacityCon["WindOn@CH"].active

    def test_without_ceilings_there_is_nothing_to_deactivate(self):
        """A run without max_fleet_capacities never built the constraint, and the
        re-solve must not look for it."""
        # Arrange
        model = ConcreteModel()

        # Act
        fleet_capacity.deactivate_constraint(model, [])

        # Assert
        assert not hasattr(model, "MaxFleetCapacityCon")
