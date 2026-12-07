"""Tests of the template checks and of the rows built for a new unit."""

import re
from typing import Any

import pytest

from src.plugins.add_unit.errors import AddUnitDataError
from src.plugins.add_unit.unit_copy import (
    TemplateUnit,
    build_genconfiguration_row,
    build_gendata_row,
    check_template_can_be_copied,
)
from src.plugins.add_unit.unit_requests import UnitRequest

REQUEST_LABEL = "line 2 ('any_new_unit', 2040)"
TEMPLATE_LABEL = "template 'any_template' in 'any_source'"


def make_request(capacity_mw: float = 100.0) -> UnitRequest:
    """A request for 2040 whose label is REQUEST_LABEL."""
    return UnitRequest(
        csv_line=2, year=2040, source_database="any_source",
        template_gen_name="any_template", new_gen_name="any_new_unit",
        bus_name="any_bus", technology="any_new_technology", capacity_mw=capacity_mw,
        citation="any source",
    )


def make_template(
    gendata_changes: dict[str, Any] | None = None,
    genconfiguration_changes: dict[str, Any] | None = None,
) -> TemplateUnit:
    """A 50 MW dispatchable unit without profile or storage, valid 2050 to 2100.
    QT is a gendata column the ORM does not declare; it is copied all the same."""
    gendata_row = {
        "idGen": 9, "GenName": "any_template", "GenType": "RES",
        "Technology": "any_template_technology", "UnitType": "Dispatchable",
        "StartYr": 2050.0, "EndYr": 2100.0, "GenEffic": 1.0, "CO2Rate": 0.0,
        "RU": 10.0, "RD": 12.0, "RU_start": 6.0, "RD_shutd": 8.0,
        "UT": 0, "DT": 0, "Pini": 20.0, "Tini": 0.0, "Lifetime": 60.0, "QT": 3.0,
    }
    genconfiguration_row = {
        "idGenConfig": 5, "idBus": 1, "idGen": 9, "GenName": "any_template",
        "idProfile": None, "CandidateUnit": 1, "Pmax": 50.0, "Pmin": 5.0,
        "Qmax": 0.0, "Qmin": 0.0, "Emax": None, "Emin": None, "E_ini": None,
        "VOM_Cost": 1.04, "FOM_Cost": 215000.0, "InvCost": 1330328.0,
        "InvCost_E": 0.0, "InvCost_Charge": 0.0, "StartCost": 0.0,
        "TotVarCost": 1.04, "FuelType": "none", "CO2Type": "CO2", "status": 1.0,
        "HedgeRatio": None,
    }
    return TemplateUnit(
        year=2050,
        gendata_row={**gendata_row, **(gendata_changes or {})},
        genconfiguration_row={**genconfiguration_row, **(genconfiguration_changes or {})},
    )


class TestCheckTemplateCanBeCopied:
    def test_accepts_template_whose_storage_is_zero_or_empty(self):
        # Arrange: thermal units in the databases hold Emax 0 and no Emin.
        template = make_template(genconfiguration_changes={"Emax": 0.0, "Emin": None})

        # Act
        check_template_can_be_copied(template, make_request())

        # Assert: no error was raised.

    def test_raises_on_template_with_profile(self):
        # Arrange
        template = make_template(genconfiguration_changes={"idProfile": 77})
        expected_message = (
            f"{REQUEST_LABEL}: {TEMPLATE_LABEL} has idProfile 77; profiles belong "
            f"to one database, so add_unit does not copy them."
        )

        # Act & Assert
        with pytest.raises(AddUnitDataError, match=re.escape(expected_message)):
            check_template_can_be_copied(template, make_request())

    @pytest.mark.parametrize(
        ("storage_changes", "storage_text"),
        [
            ({"Emax": 100.0, "Emin": None}, "{'Emax': 100.0}"),
            ({"Emax": None, "Emin": 5.0}, "{'Emin': 5.0}"),
            ({"Emax": 100.0, "Emin": 5.0}, "{'Emax': 100.0, 'Emin': 5.0}"),
        ],
    )
    def test_raises_on_template_with_storage(self, storage_changes, storage_text):
        # Arrange
        template = make_template(genconfiguration_changes=storage_changes)
        expected_message = (
            f"{REQUEST_LABEL}: {TEMPLATE_LABEL} stores energy {storage_text}; "
            f"add_unit does not copy storage units."
        )

        # Act & Assert
        with pytest.raises(AddUnitDataError, match=re.escape(expected_message)):
            check_template_can_be_copied(template, make_request())

    @pytest.mark.parametrize("template_pmax_mw", [None, 0.0, -1.0])
    def test_raises_on_template_pmax_not_above_zero(self, template_pmax_mw):
        # Arrange
        template = make_template(genconfiguration_changes={"Pmax": template_pmax_mw})
        expected_message = (
            f"{REQUEST_LABEL}: {TEMPLATE_LABEL} has Pmax {template_pmax_mw}; the new "
            f"unit is scaled from it, so it must be more than 0."
        )

        # Act & Assert
        with pytest.raises(AddUnitDataError, match=re.escape(expected_message)):
            check_template_can_be_copied(template, make_request())

    @pytest.mark.parametrize(
        ("validity_changes", "years_text"),
        [
            ({"StartYr": None}, "StartYr None and EndYr 2100.0"),
            ({"EndYr": None}, "StartYr 2050.0 and EndYr None"),
        ],
    )
    def test_raises_on_template_without_validity_years(self, validity_changes, years_text):
        # Arrange
        template = make_template(gendata_changes=validity_changes)
        expected_message = (
            f"{REQUEST_LABEL}: {TEMPLATE_LABEL} has {years_text}; both are needed "
            f"to make the new unit valid in 2040."
        )

        # Act & Assert
        with pytest.raises(AddUnitDataError, match=re.escape(expected_message)):
            check_template_can_be_copied(template, make_request())


class TestBuildGendataRow:
    def test_scales_ramps_and_initial_power_and_copies_the_rest(self):
        # Arrange: 100 MW from a 50 MW template, so the MW columns double.
        template = make_template()

        # Act
        gendata_row = build_gendata_row(template, make_request(capacity_mw=100.0), 31)

        # Assert
        assert gendata_row == {
            "idGen": 31, "GenName": "any_new_unit", "GenType": "RES",
            "Technology": "any_new_technology", "UnitType": "Dispatchable",
            "StartYr": 2040, "EndYr": 2100.0, "GenEffic": 1.0, "CO2Rate": 0.0,
            "RU": 20.0, "RD": 24.0, "RU_start": 12.0, "RD_shutd": 16.0,
            "UT": 0, "DT": 0, "Pini": 40.0, "Tini": 0.0, "Lifetime": 60.0, "QT": 3.0,
        }

    @pytest.mark.parametrize(
        ("start_year", "end_year", "expected_years"),
        [
            (2050.0, 2100.0, (2040, 2100.0)),  # starts after 2040: start moves back
            (2012.0, 2035.0, (2012.0, 2040)),  # ends before 2040: end moves on
            (2030.0, 2060.0, (2030.0, 2060.0)),  # already valid in 2040: kept
            (2045.0, 2035.0, (2040, 2040)),  # neither covers 2040: both move
        ],
    )
    def test_widens_validity_years_to_cover_the_request_year(
        self, start_year, end_year, expected_years
    ):
        # Arrange
        template = make_template(gendata_changes={"StartYr": start_year, "EndYr": end_year})

        # Act
        gendata_row = build_gendata_row(template, make_request(), 31)

        # Assert
        assert (gendata_row["StartYr"], gendata_row["EndYr"]) == expected_years

    def test_keeps_empty_ramp_empty(self):
        # Arrange: an empty value has nothing to scale.
        template = make_template(gendata_changes={"RU_start": None})

        # Act
        gendata_row = build_gendata_row(template, make_request(), 31)

        # Assert
        assert gendata_row["RU_start"] is None


class TestBuildGenconfigurationRow:
    def test_sets_existing_unit_with_scaled_pmin_and_copies_the_rest(self):
        # Arrange: 100 MW from a 50 MW template; costs per MW or per MWh stay.
        template = make_template()

        # Act
        genconfiguration_row = build_genconfiguration_row(
            template, make_request(capacity_mw=100.0),
            new_gen_id=31, gen_config_id=4, bus_id=7,
        )

        # Assert
        assert genconfiguration_row == {
            "idGenConfig": 4, "idBus": 7, "idGen": 31, "GenName": "any_new_unit",
            "idProfile": None, "CandidateUnit": 0, "Pmax": 100.0, "Pmin": 10.0,
            "Qmax": 0.0, "Qmin": 0.0, "Emax": None, "Emin": None, "E_ini": None,
            "VOM_Cost": 1.04, "FOM_Cost": 215000.0, "InvCost": 1330328.0,
            "InvCost_E": 0.0, "InvCost_Charge": 0.0, "StartCost": 0.0,
            "TotVarCost": 1.04, "FuelType": "none", "CO2Type": "CO2", "status": 1.0,
            "HedgeRatio": None,
        }
