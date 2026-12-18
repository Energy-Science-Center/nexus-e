"""Tests for the minimum local generation/storage floor.

MinLocalGenerationPotentialCon is only built when timeperiods == 8760, so a
short verification run never reaches this code at all and a full-year run costs
an hour of Gurobi. Every branch below is therefore unreachable from any
integration test we can afford to run, which is exactly why it needs unit tests:
the unreachable branch is the one that rots.

The scoping rules -- country, technology, existing-versus-candidate -- decide
which plant counts towards a 10-38 TWh target. Getting one wrong does not crash;
it quietly changes the answer.
"""

import logging
import re
from dataclasses import fields

import pytest
from pyomo.environ import (ConcreteModel, NonNegativeReals, Param, Set,
                           Suffix, Var, value)

import plugins.centiv.cgep.min_local_gen as min_local_gen
from plugins.centiv.cgep.create_scenario_fast import Config
from plugins.centiv.cgep.min_local_gen import (FloorAlreadyUnreachable, MalformedSeason,
                           PotentialSource, UnknownCountry,
                           UnmatchedTechnologies)

BASE_MVA = 100.0

JAN, FEB, JUL, OCT, NOV, DEC = 1, 2, 7, 10, 11, 12

CONVENTIONAL = PotentialSource.CONVENTIONAL
NUCLEAR = PotentialSource.NUCLEAR
CANDIDATE_NONDISP = PotentialSource.CANDIDATE_NONDISP
EXISTING_PV = PotentialSource.EXISTING_PV
EXISTING_WIND = PotentialSource.EXISTING_WIND
EXISTING_BATTERY = PotentialSource.EXISTING_BATTERY
CANDIDATE_BATTERY = PotentialSource.CANDIDATE_BATTERY


class FakeResChange:
    """Stands in for ChangeResolution: maps original hour -> model period."""

    def __init__(self, hours=None, stride=1):
        hours = range(8760) if hours is None else hours
        kept = [hour for hour in hours if hour % stride == 0]
        self.mappingdict = {hour: index for index, hour in enumerate(kept)}


class FakeConfig:
    """The five min_local_gen settings plus the two the gate reads, named as in Config."""

    def __init__(self, **overrides):
        self.force_min_local_gen = True
        self.timeperiods = 8760
        self.resolution_in_days = 1
        self.min_local_gen_country = "CH"
        self.min_local_gen_months = [OCT, NOV, DEC, JAN, FEB, 3]
        self.min_local_gen_technologies = "all"
        self.min_local_gen_target_MWh = 10_000_000.0
        for key, value_ in overrides.items():
            setattr(self, key, value_)


class UnitTable:
    """The two structures resolve reads, built from {id: (technology, country,
    Pmax)}. Arrange only: every test calls resolve itself."""

    def __init__(self, units):
        self.generators = {unit_id: {"Country": country, "Pmax": pmax}
                           for unit_id, (_, country, pmax) in units.items()}
        self.technology = {unit_id: technology
                           for unit_id, (technology, _, _) in units.items()}


def a_ch_fleet() -> UnitTable:
    """A Swiss fleet with one unit of each technology, plus a German one."""
    return UnitTable({
        1: ("GasCC", "CH", 400.0),
        2: ("Nuclear", "CH", 1000.0),
        3: ("PV", "CH", 50.0),
        4: ("WindOn", "CH", 30.0),
        5: ("GasCC", "DE", 900.0),   # wrong country
    })


def pmax_pu_by_id(floor) -> dict[int, float]:
    """The capacity coefficient the conventional and nuclear terms carry."""
    return {unit.unit_id: floor.pmax_pu(unit) for unit in floor.units}


def battery_model(existing_pu, cand_pu=None, invested=1.0) -> ConcreteModel:
    """Existing batteries are Params; candidate batteries carry the BattInv Var."""
    model = ConcreteModel()
    model.dual = Suffix(direction=Suffix.IMPORT)
    model.BATT = Set(initialize=list(existing_pu))
    model.MaxEnergyCapacityBatt = Param(model.BATT, initialize=existing_pu)
    if cand_pu:
        model.CBATT = Set(initialize=list(cand_pu))
        model.MaxEnergyCapacityCandBatt = Param(model.CBATT, initialize=cand_pu)
        model.BattInv = Var(model.CBATT, domain=NonNegativeReals,
                            initialize=invested)
    return model


def a_battery_floor(target_MWh=1_000_000.0):
    """A floor whose whole scope is one existing and one candidate battery."""
    units = UnitTable({1: ("Battery", "CH", 0.0), 2: ("Battery", "CH", 0.0)})
    return min_local_gen.resolve(
        FakeConfig(min_local_gen_target_MWh=target_MWh,
                   min_local_gen_months=[JAN]),
        units.generators, units.technology, BASE_MVA, FakeResChange(),
        existing_batteries=[1], candidates_batteries=[2])


class TestSeasonalTargetFromConfig:
    """Reading the five settings off the config."""

    def test_the_five_settings_are_read(self):
        # Arrange
        config = FakeConfig(min_local_gen_technologies=["WindOn", "PV"],
                            min_local_gen_months=[JAN, FEB])

        # Act
        target = min_local_gen.SeasonalTarget.from_config(config)

        # Assert
        assert target.country == "CH"
        assert target.technologies == ("WindOn", "PV")
        assert target.months == (JAN, FEB)
        assert target.target_MWh == pytest.approx(10_000_000.0)
        assert not target.covers_every_technology

    def test_all_is_kept_as_the_no_filter_marker(self):
        # Arrange
        config = FakeConfig(min_local_gen_technologies="all")

        # Act
        target = min_local_gen.SeasonalTarget.from_config(config)

        # Assert
        assert target.covers_every_technology
        assert target.covers("anything", "CH")
        assert not target.covers("anything", "DE")

    def test_month_outside_the_calendar_raises(self):
        """A month that selects no hours would otherwise reach the model as a
        silently empty season."""
        # Arrange
        config = FakeConfig(min_local_gen_months=[13])

        # Act & Assert
        with pytest.raises(MalformedSeason):
            min_local_gen.SeasonalTarget.from_config(config)


class TestSeasonTimePeriods:
    """Turning calendar months into the model's own period indices."""

    def test_winter_half_year_is_182_days(self):
        """Oct+Nov+Dec = 92 days and Jan+Feb+Mar = 90, at hourly resolution."""
        # Arrange
        months = (OCT, NOV, DEC, JAN, FEB, 3)

        # Act
        periods = min_local_gen.season_time_periods(months, FakeResChange())

        # Assert
        assert len(periods) == 182 * 24

    def test_single_month_matches_its_calendar_length(self):
        # Arrange / Act
        periods = min_local_gen.season_time_periods((FEB,), FakeResChange())

        # Assert
        assert len(periods) == 28 * 24

    def test_day_sampling_shrinks_the_season_proportionally(self):
        """With one hour in eight kept, the season keeps one period in eight."""
        # Arrange
        res_change = FakeResChange(stride=8)

        # Act
        periods = min_local_gen.season_time_periods((JUL,), res_change)

        # Assert
        assert len(periods) == (31 * 24) // 8

    def test_months_outside_the_mapping_give_no_periods(self):
        """July hours are absent when only January was mapped."""
        # Arrange
        january_only = FakeResChange(hours=range(0, 31 * 24))

        # Act
        periods = min_local_gen.season_time_periods((JUL,), january_only)

        # Assert
        assert periods == ()


class TestResolve:
    """The gate, the scoping and the refusals."""

    def test_short_horizon_declines_and_says_so(self, caplog):
        """An annual target over a partial year is not the target asked for."""
        # Arrange
        units = a_ch_fleet()

        # Act
        with caplog.at_level(logging.WARNING):
            floor = min_local_gen.resolve(
                FakeConfig(timeperiods=168), units.generators, units.technology,
                BASE_MVA, FakeResChange())

        # Assert
        assert floor is None
        assert "timeperiods is 168" in caplog.text
        assert "MinLocalGenerationPotentialCon skipped" in caplog.text

    def test_toggle_off_returns_none_without_warning(self, caplog):
        # Arrange
        units = a_ch_fleet()

        # Act
        with caplog.at_level(logging.WARNING):
            floor = min_local_gen.resolve(
                FakeConfig(force_min_local_gen=False), units.generators,
                units.technology, BASE_MVA, FakeResChange())

        # Assert
        assert floor is None
        assert caplog.text == ""

    def test_zero_target_declines(self):
        # Arrange
        units = a_ch_fleet()

        # Act
        floor = min_local_gen.resolve(
            FakeConfig(min_local_gen_target_MWh=0), units.generators,
            units.technology, BASE_MVA, FakeResChange())

        # Assert
        assert floor is None

    def test_a_malformed_month_is_reported_even_when_the_target_is_zero(self):
        """A zero target declines the floor, but a month that is not a month is
        still a broken playlist and has to be said so."""
        # Arrange
        units = a_ch_fleet()
        config = FakeConfig(min_local_gen_months=[13],
                            min_local_gen_target_MWh=0)

        # Act & Assert
        with pytest.raises(MalformedSeason):
            min_local_gen.resolve(config, units.generators, units.technology,
                                  BASE_MVA, FakeResChange())

    def test_a_season_outside_the_mapping_declines(self, caplog):
        """No model period in the season means nothing to constrain."""
        # Arrange
        units = a_ch_fleet()
        january_only = FakeResChange(hours=range(0, 31 * 24))

        # Act
        with caplog.at_level(logging.WARNING):
            floor = min_local_gen.resolve(
                FakeConfig(min_local_gen_months=[JUL]), units.generators,
                units.technology, BASE_MVA, january_only, conv_units=[1])

        # Assert
        assert floor is None
        assert "no model time periods" in caplog.text

    def test_other_countries_are_excluded(self):
        # Arrange
        units = a_ch_fleet()

        # Act
        floor = min_local_gen.resolve(
            FakeConfig(), units.generators, units.technology, BASE_MVA,
            FakeResChange(), conv_units=[1, 5])

        # Assert
        assert floor.unit_ids_supplying(CONVENTIONAL) == [1]

    def test_technology_filter_narrows_the_scope(self):
        # Arrange
        units = a_ch_fleet()

        # Act
        floor = min_local_gen.resolve(
            FakeConfig(min_local_gen_technologies=["Nuclear"]),
            units.generators, units.technology, BASE_MVA, FakeResChange(),
            conv_units=[1], nuclear_units=[2])

        # Assert
        assert floor.unit_ids_supplying(CONVENTIONAL) == []
        assert floor.unit_ids_supplying(NUCLEAR) == [2]

    def test_all_means_every_technology_in_the_country(self):
        # Arrange
        units = a_ch_fleet()

        # Act
        floor = min_local_gen.resolve(
            FakeConfig(), units.generators, units.technology, BASE_MVA,
            FakeResChange(), conv_units=[1], nuclear_units=[2])

        # Assert
        assert floor.unit_ids_supplying(CONVENTIONAL) == [1]
        assert floor.unit_ids_supplying(NUCLEAR) == [2]

    def test_a_candidate_is_not_also_counted_as_existing(self):
        """A PV unit that is a candidate supplies through CandCapacityNonDisp,
        not PowerProductionPV -- counting both would double its contribution."""
        # Arrange
        units = a_ch_fleet()

        # Act
        floor = min_local_gen.resolve(
            FakeConfig(), units.generators, units.technology, BASE_MVA,
            FakeResChange(), pv_units=[3], wind_units=[4],
            candidates_nondisp=[3])

        # Assert
        assert floor.unit_ids_supplying(CANDIDATE_NONDISP) == [3]
        assert floor.unit_ids_supplying(EXISTING_PV) == []
        assert floor.unit_ids_supplying(EXISTING_WIND) == [4]

    def test_capacities_and_the_target_are_converted_to_per_unit(self):
        # Arrange
        units = a_ch_fleet()

        # Act
        floor = min_local_gen.resolve(
            FakeConfig(), units.generators, units.technology, BASE_MVA,
            FakeResChange(), conv_units=[1], nuclear_units=[2])

        # Assert
        assert pmax_pu_by_id(floor)[1] == pytest.approx(4.0)
        assert pmax_pu_by_id(floor)[2] == pytest.approx(10.0)
        assert floor.target_pu == pytest.approx(100_000.0)

    def test_country_with_no_units_raises(self):
        # Arrange
        units = a_ch_fleet()

        # Act & Assert
        with pytest.raises(UnknownCountry):
            min_local_gen.resolve(
                FakeConfig(min_local_gen_country="any_unknown_country"),
                units.generators, units.technology, BASE_MVA, FakeResChange())

    def test_technology_matching_nothing_raises_and_lists_what_is_there(self):
        """The message is the behaviour here: it has to name what is available,
        or the reader cannot tell a typo from a genuinely absent technology."""
        # Arrange
        units = a_ch_fleet()
        expected = (
            "min_local_gen_technologies ['any_unknown_technology'] matches no "
            "units in CH. Technologies present in CH are "
            "['GasCC', 'Nuclear', 'PV', 'WindOn']. Matching is exact against "
            "gendata.Technology.")

        # Act & Assert
        with pytest.raises(UnmatchedTechnologies, match=re.escape(expected)):
            min_local_gen.resolve(
                FakeConfig(min_local_gen_technologies=["any_unknown_technology"]),
                units.generators, units.technology, BASE_MVA, FakeResChange())


class TestAddConstraint:
    """Putting the floor on the model."""

    def test_the_constraint_carries_the_target_and_the_potential(self):
        # Arrange
        floor = a_battery_floor()
        model = battery_model({1: 250.0}, cand_pu={2: 100.0}, invested=1.0)

        # Act
        min_local_gen.add_constraint(model, floor)

        # Assert
        assert hasattr(model, "MinLocalGenerationPotentialCon")
        # 250 pu existing + 100 pu candidate fully invested.
        assert value(model.MinLocalGenerationPotentialCon.body) == pytest.approx(350.0)
        # 1 000 000 MWh / 100 MVA = 10 000 per-unit.
        assert value(model.MinLocalGenerationPotentialCon.lower) == pytest.approx(10_000.0)

    def test_conventional_potential_scales_with_genbuild_and_season_length(self):
        """Potential is capacity * hours * tpResolution, weighted by the build."""
        # Arrange
        units = UnitTable({1: ("GasCC", "CH", 400.0)})
        floor = min_local_gen.resolve(
            FakeConfig(min_local_gen_months=[JAN]), units.generators,
            units.technology, BASE_MVA, FakeResChange(), conv_units=[1])
        model = ConcreteModel()
        model.GEN = Set(initialize=[1])
        model.GenBuild = Var(model.GEN, domain=NonNegativeReals, initialize=0.5)

        # Act
        min_local_gen.add_constraint(model, floor)

        # Assert
        # 400 MW / 100 = 4 pu, * 744 hours in January, * 0.5 built.
        assert value(model.MinLocalGenerationPotentialCon.body) == pytest.approx(
            4.0 * 744 * 0.5)

    def test_fixed_plant_meeting_the_floor_skips_with_a_warning(self, caplog):
        """Every unit in scope is a Param and the floor is already met, so no
        decision could violate it and Pyomo gets no constraint."""
        # Arrange
        units = UnitTable({1: ("Battery", "CH", 0.0)})
        floor = min_local_gen.resolve(
            FakeConfig(min_local_gen_target_MWh=1000.0,
                       min_local_gen_months=[JAN]),
            units.generators, units.technology, BASE_MVA, FakeResChange(),
            existing_batteries=[1])
        model = battery_model({1: 250.0})   # 250 pu = 25 000 MWh vs a 1 000 MWh floor

        # Act
        with caplog.at_level(logging.WARNING):
            min_local_gen.add_constraint(model, floor)

        # Assert
        assert "No decision can violate it" in caplog.text
        assert len(model.MinLocalGenerationPotentialCon) == 0

    def test_fixed_plant_below_the_floor_raises(self):
        """The same shape but unreachable, which must not pass as 'skipped'."""
        # Arrange
        units = UnitTable({1: ("Battery", "CH", 0.0)})
        floor = min_local_gen.resolve(
            FakeConfig(min_local_gen_target_MWh=1_000_000.0,
                       min_local_gen_months=[JAN]),
            units.generators, units.technology, BASE_MVA, FakeResChange(),
            existing_batteries=[1])
        model = battery_model({1: 250.0})   # 25 000 MWh against a 1 000 000 floor

        # Act & Assert
        with pytest.raises(FloorAlreadyUnreachable):
            min_local_gen.add_constraint(model, floor)

    def test_no_floor_is_a_no_op(self):
        # Arrange
        model = ConcreteModel()

        # Act
        min_local_gen.add_constraint(model, None)

        # Assert
        assert not hasattr(model, "MinLocalGenerationPotentialCon")


class TestDeactivate:
    """Taking the floor off before the market re-solve."""

    def test_the_floor_is_off_after_deactivating(self):
        """The re-solve fixes investment and rounds small capacities to zero, so
        a floor met by a hair can land under its target and make the dispatch
        infeasible. Stage one has already taken the decision it governs."""
        # Arrange
        floor = a_battery_floor()
        model = battery_model({1: 250.0}, cand_pu={2: 100.0}, invested=1.0)
        min_local_gen.add_constraint(model, floor)
        assert model.MinLocalGenerationPotentialCon.active

        # Act
        min_local_gen.deactivate(model, floor)

        # Assert
        assert not model.MinLocalGenerationPotentialCon.active

    def test_deactivating_without_a_floor_is_a_no_op(self):
        """A run with the floor off must not trip over the teardown."""
        # Arrange
        model = ConcreteModel()

        # Act
        min_local_gen.deactivate(model, None)

        # Assert
        assert not hasattr(model, "MinLocalGenerationPotentialCon")

    def test_deactivating_when_the_constraint_was_skipped_is_a_no_op(self):
        """resolve can return a floor whose constraint add_constraint never put
        on the model, when every unit in scope is fixed plant that already
        clears the target."""
        # Arrange
        floor = a_battery_floor()
        model = ConcreteModel()

        # Act
        min_local_gen.deactivate(model, floor)

        # Assert
        assert not hasattr(model, "MinLocalGenerationPotentialCon")


class TestCollectDuals:
    """The exported row, after the investment solve."""

    def test_no_constraint_means_no_rows(self):
        # Arrange
        floor = a_battery_floor()

        # Act & Assert
        assert min_local_gen.collect_duals(ConcreteModel(), floor, BASE_MVA) == []
        assert min_local_gen.collect_duals(ConcreteModel(), None, BASE_MVA) == []

    def test_a_binding_floor_reports_what_one_required_MWh_costs(self):
        """Positive, because tightening a floor can only add cost. The solver's
        dual already carries that sign, so it is exported unchanged: on a
        two-technology LP the raw dual is +30 for a floor and -20 for a ceiling,
        each equal to the measured change in cost per unit of bound."""
        # Arrange
        floor = a_battery_floor()
        model = battery_model({1: 250.0}, cand_pu={2: 100.0}, invested=1.0)
        min_local_gen.add_constraint(model, floor)
        model.dual[model.MinLocalGenerationPotentialCon] = 1678.11

        # Act
        outcome = min_local_gen.collect_duals(model, floor, BASE_MVA)[0]

        # Assert
        assert outcome.dual_CHF_per_MWh == pytest.approx(16.7811)

    def test_a_missing_dual_is_logged_rather_than_passed_off_as_zero(self, caplog):
        # Arrange
        floor = a_battery_floor()
        model = battery_model({1: 250.0}, cand_pu={2: 100.0}, invested=1.0)
        min_local_gen.add_constraint(model, floor)

        # Act
        with caplog.at_level(logging.WARNING):
            rows = min_local_gen.collect_duals(model, floor, BASE_MVA)

        # Assert
        assert len(rows) == 1
        outcome = rows[0]
        # 250 pu * 100 MVA existing, 100 pu * 100 MVA candidate fully invested.
        assert outcome.potential_by_source[EXISTING_BATTERY] == pytest.approx(25_000.0)
        assert outcome.potential_by_source[CANDIDATE_BATTERY] == pytest.approx(10_000.0)
        assert outcome.achieved_MWh == pytest.approx(35_000.0)
        assert outcome.headroom_MWh == pytest.approx(35_000.0 - 1_000_000.0)
        # No solve, so the suffix is empty: None, not 0.0, which would read as
        # "the floor did not bind".
        assert outcome.dual_CHF_per_MWh is None
        assert ("min_local_gen: the solver returned no dual for the floor. The "
                "exported cell is empty, which is not zero.") in caplog.text

    def test_the_exported_row_names_the_scope(self):
        # Arrange
        floor = a_battery_floor()
        model = battery_model({1: 250.0}, cand_pu={2: 100.0}, invested=1.0)
        min_local_gen.add_constraint(model, floor)

        # Act
        row = min_local_gen.collect_duals(model, floor, BASE_MVA)[0].as_row()

        # Assert
        assert row["country"] == "CH"
        assert row["months"] == "1"
        assert row["technologies"] == "all"
        assert row["target_MWh"] == pytest.approx(1_000_000.0)
        assert row["existing_battery_MWh"] == pytest.approx(25_000.0)

    def test_a_half_built_candidate_contributes_half_its_capacity(self):
        # Arrange
        floor = a_battery_floor()
        model = battery_model({1: 250.0}, cand_pu={2: 100.0}, invested=0.5)
        min_local_gen.add_constraint(model, floor)

        # Act
        outcome = min_local_gen.collect_duals(model, floor, BASE_MVA)[0]

        # Assert
        assert outcome.potential_by_source[CANDIDATE_BATTERY] == pytest.approx(5_000.0)
        assert outcome.achieved_MWh == pytest.approx(30_000.0)


class TestFakeConfig:
    def test_sets_only_fields_of_the_real_config(self) -> None:
        """A setting that the real Config lacks would pass here and fail in a run."""
        # Arrange
        config_field_names = {config_field.name for config_field in fields(Config)}

        # Act
        fake_setting_names = set(vars(FakeConfig()))

        # Assert
        assert fake_setting_names <= config_field_names
