"""Tests of the unit selection and of each technology's scaling rule."""

import re

import pytest

from src.plugins.fix_installed_capacity.capacity_requests import (
    CapacityRequest,
    UnitByName,
    UnitsByTechnology,
)
from src.plugins.fix_installed_capacity.errors import CapacityDataError
from src.plugins.fix_installed_capacity.unit_changes import (
    GeneratorUnit,
    check_no_unit_selected_twice,
    compute_unit_changes,
    select_units,
)

YEAR = 2040
REQUEST_LABEL = "line 2 (GenName 'any selection', 2040)"


def make_unit(
    gen_name: str,
    technology: str,
    pmax_mw: float,
    gen_id: int,
    country: str = "CH",
    pmin_mw: float | None = 0.0,
    emax_mwh: float | None = None,
    emin_mwh: float | None = None,
    profile_id: int | None = None,
) -> GeneratorUnit:
    return GeneratorUnit(
        gen_config_id=4, bus_id=1, gen_id=gen_id, gen_name=gen_name,
        technology=technology, country=country, candidate_unit=1,
        pmax_mw=pmax_mw, pmin_mw=pmin_mw, emax_mwh=emax_mwh, emin_mwh=emin_mwh,
        profile_id=profile_id,
    )


def make_request(
    capacity_mw: float, emax_mwh: float | None = None, csv_line: int = 2
) -> CapacityRequest:
    """A request whose label is REQUEST_LABEL when csv_line is 2."""
    return CapacityRequest(
        csv_line=csv_line, year=YEAR, selection=UnitByName("any selection"),
        capacity_mw=capacity_mw, emax_mwh=emax_mwh, citation="any source",
    )


class TestSelectUnits:
    def test_selects_by_country_and_technology(self):
        # Arrange
        swiss_pv = make_unit("pv_ch", "PV-roof", 10.0, gen_id=1)
        german_pv = make_unit("pv_de", "PV-roof", 10.0, gen_id=2, country="DE")
        swiss_wind = make_unit("wind_ch", "WindOn", 10.0, gen_id=3)
        request = CapacityRequest(
            csv_line=2, year=YEAR, selection=UnitsByTechnology("CH", "PV-roof"),
            capacity_mw=1.0, emax_mwh=None, citation="any source",
        )

        # Act
        selected = select_units(request, [swiss_pv, german_pv, swiss_wind])

        # Assert
        assert selected == [swiss_pv]

    def test_selects_by_name(self):
        # Arrange
        unit_a = make_unit("unit_a", "Gas", 10.0, gen_id=1)
        unit_b = make_unit("unit_b", "Gas", 10.0, gen_id=2)
        request = CapacityRequest(
            csv_line=2, year=YEAR, selection=UnitByName("unit_b"),
            capacity_mw=1.0, emax_mwh=None, citation="any source",
        )

        # Act
        selected = select_units(request, [unit_a, unit_b])

        # Assert
        assert selected == [unit_b]

    def test_raises_when_no_unit_matches(self):
        # Arrange
        request = make_request(capacity_mw=1.0)

        # Act & Assert
        with pytest.raises(
            CapacityDataError, match=re.escape(f"{REQUEST_LABEL} matches no unit.")
        ):
            select_units(request, [make_unit("unit_a", "Gas", 10.0, gen_id=1)])


class TestCheckNoUnitSelectedTwice:
    def test_raises_when_two_requests_select_one_unit(self):
        # Arrange
        shared_unit = make_unit("unit_a", "Gas", 10.0, gen_id=1)
        first_request = make_request(capacity_mw=1.0, csv_line=2)
        second_request = make_request(capacity_mw=2.0, csv_line=3)
        expected_message = (
            "Unit 'unit_a' is selected by both line 2 (GenName 'any selection', 2040) and "
            "line 3 (GenName 'any selection', 2040)."
        )

        # Act & Assert
        with pytest.raises(CapacityDataError, match=re.escape(expected_message)):
            check_no_unit_selected_twice(
                [(first_request, [shared_unit]), (second_request, [shared_unit])]
            )

    def test_accepts_disjoint_selections(self):
        # Arrange
        first_selection = (make_request(1.0), [make_unit("unit_a", "Gas", 10.0, gen_id=1)])
        second_selection = (make_request(1.0), [make_unit("unit_b", "Gas", 10.0, gen_id=2)])

        # Act & Assert: returns without raising.
        check_no_unit_selected_twice([first_selection, second_selection])


class TestComputeUnitChanges:
    def test_spreads_pv_capacity_pro_rata_and_scales_profiles(self):
        # Arrange: 30 + 10 MW scaled to 20 MW, so f = 0.5.
        pv_a = make_unit("pv_a", "PV-roof", 30.0, gen_id=1, profile_id=11)
        pv_b = make_unit("pv_b", "PV-roof", 10.0, gen_id=2, profile_id=12)

        # Act
        unit_changes = compute_unit_changes(make_request(20.0), [pv_a, pv_b])

        # Assert
        assert [change.pmax_mw for change in unit_changes] == [15.0, 5.0]
        assert [change.profile_factor for change in unit_changes] == [0.5, 0.5]

    def test_keeps_run_of_river_profile(self):
        # Arrange
        run_of_river = make_unit("ror", "RoR", 40.0, gen_id=1, pmin_mw=4.0, profile_id=11)

        # Act
        [unit_change] = compute_unit_changes(make_request(10.0), [run_of_river])

        # Assert
        assert unit_change.pmax_mw == 10.0
        assert unit_change.pmin_mw == 1.0
        assert unit_change.profile_factor is None

    def test_scales_dispatchable_minimum_output(self):
        # Arrange
        nuclear = make_unit("nuclear", "Nuclear", 1000.0, gen_id=1, pmin_mw=400.0)

        # Act
        [unit_change] = compute_unit_changes(make_request(500.0), [nuclear])

        # Assert
        assert (unit_change.pmax_mw, unit_change.pmin_mw) == (500.0, 200.0)
        assert unit_change.emax_mwh is None

    def test_scales_dam_inflow_profile_inversely(self):
        # Arrange: f = 2, so the inflow capacity factor halves and the water stays.
        dam = make_unit(
            "dam", "Dam", 100.0, gen_id=1, emax_mwh=10000.0, emin_mwh=1000.0,
            profile_id=11,
        )

        # Act
        [unit_change] = compute_unit_changes(make_request(200.0, emax_mwh=30000.0), [dam])

        # Assert
        assert unit_change.pmax_mw == 200.0
        assert unit_change.profile_factor == 0.5
        assert (unit_change.emax_mwh, unit_change.emin_mwh) == (30000.0, 3000.0)

    def test_daily_pumps_keep_hours_and_others_take_the_rest(self):
        # Arrange: f = 2. The daily pump (10 h) keeps 10 h: 1000 -> 2000 MWh.
        # The rest, 20000 - 2000 = 18000 MWh, goes pro rata to 6000 + 3000 MWh.
        daily_pump = make_unit(
            "daily", "Pump-Open", 100.0, gen_id=1, pmin_mw=-90.0, emax_mwh=1000.0,
        )
        seasonal_pump = make_unit(
            "seasonal", "Pump-Open", 50.0, gen_id=2, pmin_mw=-40.0, emax_mwh=6000.0,
            emin_mwh=600.0,
        )
        foreign_pump = make_unit(
            "foreign", "Pump-Open", 50.0, gen_id=3, country="IT", emax_mwh=3000.0,
        )

        # Act
        unit_changes = compute_unit_changes(
            make_request(400.0, emax_mwh=20000.0), [daily_pump, seasonal_pump, foreign_pump]
        )

        # Assert
        assert [change.emax_mwh for change in unit_changes] == [2000.0, 12000.0, 6000.0]
        assert unit_changes[1].emin_mwh == 1200.0
        assert [change.pmin_mw for change in unit_changes] == [-180.0, -80.0, 0.0]

    def test_daily_pumps_alone_take_no_emax(self):
        # Arrange
        daily_pump = make_unit("daily", "Pump-Closed", 100.0, gen_id=1, emax_mwh=1000.0)

        # Act
        [unit_change] = compute_unit_changes(make_request(300.0), [daily_pump])

        # Assert: a pump without inflow has no profile to copy.
        assert unit_change.emax_mwh == 3000.0
        assert unit_change.profile_factor is None

    def test_spreads_battery_energy_pro_rata(self):
        # Arrange
        battery_a = make_unit("bat_a", "Battery", 10.0, gen_id=1, pmin_mw=-10.0, emax_mwh=30.0)
        battery_b = make_unit("bat_b", "Battery", 10.0, gen_id=2, pmin_mw=-10.0, emax_mwh=10.0)

        # Act
        unit_changes = compute_unit_changes(
            make_request(40.0, emax_mwh=80.0), [battery_a, battery_b]
        )

        # Assert
        assert [change.emax_mwh for change in unit_changes] == [60.0, 20.0]
        assert [change.pmin_mw for change in unit_changes] == [-20.0, -20.0]

    @pytest.mark.parametrize(
        ("units", "capacity_mw", "emax_mwh", "message_end"),
        [
            ([make_unit("x", "Hovercraft", 10.0, gen_id=1)], 1.0, None,
             "technology ['Hovercraft'] is not one fix_installed_capacity knows how to scale."),
            ([make_unit("x", "P2G2P", 10.0, gen_id=1)], 1.0, None,
             "['P2G2P'] units are not supported (NET and P2X: the size is -Pmin, not Pmax)."),
            ([make_unit("x", "Gas", 0.0, gen_id=1)], 1.0, None,
             "the selected units hold 0.0 MW in total, so the capacity cannot be "
             "spread over them."),
            ([make_unit("x", "Dam", 10.0, gen_id=1, emax_mwh=100.0)], 0.0, 100.0,
             "a dam or pump cannot be set to 0 MW, as its inflow would have no "
             "turbine to leave through."),
            ([make_unit("x", "Gas", 10.0, gen_id=1)], 1.0, 5.0,
             "Emax_MWh must be empty for units that hold no energy."),
            ([make_unit("x", "Pump", 10.0, gen_id=1, emax_mwh=100.0)], 20.0, 200.0,
             "Emax_MWh must be empty, as every selected unit is a daily pump and "
             "keeps its storage hours."),
            ([make_unit("x", "Battery", 10.0, gen_id=1, emax_mwh=20.0)], 20.0, None,
             "Emax_MWh is required for storage units."),
            ([make_unit("x", "Battery", 10.0, gen_id=1)], 20.0, 40.0,
             "storage unit 'x' has no Emax."),
            ([make_unit("x", "Battery", 10.0, gen_id=1, emax_mwh=0.0)], 20.0, 40.0,
             "the storage units other than daily pumps hold 0.0 MWh, so Emax_MWh "
             "cannot be spread over them."),
            ([make_unit("x", "Pump", 0.0, gen_id=1, emax_mwh=100.0),
              make_unit("y", "Pump", 10.0, gen_id=2, emax_mwh=100.0)], 20.0, None,
             "pump 'x' has Pmax 0.0 MW, so its storage hours are undefined."),
            ([make_unit("daily", "Pump", 10.0, gen_id=1, emax_mwh=100.0),
              make_unit("seasonal", "Pump", 10.0, gen_id=2, emax_mwh=1000.0)], 40.0, 150.0,
             "Emax_MWh 150.0 is below the 200.0 MWh the daily pumps keep."),
            ([make_unit("x", "WindOn", 10.0, gen_id=1)], 20.0, None,
             "units ['x'] have no profile, so their production cannot be scaled."),
        ],
    )
    def test_raises_on_inapplicable_request(self, units, capacity_mw, emax_mwh, message_end):
        # Arrange
        request = make_request(capacity_mw, emax_mwh=emax_mwh)

        # Act & Assert
        with pytest.raises(
            CapacityDataError, match=re.escape(f"{REQUEST_LABEL}: {message_end}")
        ):
            compute_unit_changes(request, units)

    def test_raises_when_technologies_follow_different_rules(self):
        # Arrange: one GenName cannot do this, so build the selection directly.
        units = [make_unit("x", "Gas", 10.0, gen_id=1), make_unit("y", "RoR", 10.0, gen_id=2)]
        expected_message = (
            f"{REQUEST_LABEL}: technologies ['Gas', 'RoR'] follow different rules."
        )

        # Act & Assert
        with pytest.raises(CapacityDataError, match=re.escape(expected_message)):
            compute_unit_changes(make_request(1.0), units)

    def test_raises_when_pump_would_become_daily(self):
        # Arrange: a seasonal pump of 50 MW and 3000 MWh (60 h), set to 100 MW
        # and 4000 MWh (40 h).
        seasonal_pump = make_unit("seasonal", "Pump-Open", 50.0, gen_id=1, emax_mwh=3000.0)
        expected_message = (
            f"{REQUEST_LABEL}: pump 'seasonal' would change CentIv's daily pump "
            f"class, from 60.0 h to 40.0 h of storage."
        )

        # Act & Assert
        with pytest.raises(CapacityDataError, match=re.escape(expected_message)):
            compute_unit_changes(make_request(100.0, emax_mwh=4000.0), [seasonal_pump])
