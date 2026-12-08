"""Tests of the corrected storage per unit and of the capacities-file rows built from it.

Energies are in GWh and Emax in MWh, as in the BFE table and the database.
"""

import re

import pytest

from src.plugins.fix_installed_capacity.bfe_hydro_storage.bfe_schemes import (
    BFE_SOURCE,
    BfeScheme,
    BfeStage,
)
from src.plugins.fix_installed_capacity.bfe_hydro_storage.storage_correction import (
    StorageCorrection,
    StorageUnit,
    corrected_emax_mwh,
    correction_rows,
)
from src.plugins.fix_installed_capacity.errors import CapacityDataError

# Two stages, each 30 MWh below its energy, and a third unit that only counts
# towards the scheme total: the model holds 10 + 20 + 30 = 60 MWh.
TWO_STAGE_EMAX_MWH = {"any_unit_a": 10.0, "any_unit_b": 20.0, "any_unit_c": 30.0}
TWO_STAGES = (
    BfeStage("any stage a", 0.040, ("any_unit_a",)),
    BfeStage("any stage b", 0.050, ("any_unit_b",)),
)
TWO_STAGE_COUNTED = ("any_unit_a", "any_unit_b", "any_unit_c")


class TestCorrectedEmaxMwh:
    def test_fills_stage_gaps_in_proportion_when_shortfall_is_smaller(self):
        # Arrange: 100 - 60 = 40 MWh short, against 30 + 30 MWh of stage gaps.
        scheme = BfeScheme("any scheme", 0.100, TWO_STAGE_COUNTED, TWO_STAGES)

        # Act
        new_emax_mwh = corrected_emax_mwh(scheme, TWO_STAGE_EMAX_MWH)

        # Assert: each stage gets 2/3 of its gap.
        assert new_emax_mwh == pytest.approx({"any_unit_a": 30.0, "any_unit_b": 40.0})

    def test_stops_at_stage_energy_when_shortfall_is_larger(self):
        # Arrange: 1000 - 60 MWh short, far more than the 60 MWh of stage gaps.
        scheme = BfeScheme("any scheme", 1.000, TWO_STAGE_COUNTED, TWO_STAGES)

        # Act
        new_emax_mwh = corrected_emax_mwh(scheme, TWO_STAGE_EMAX_MWH)

        # Assert
        assert new_emax_mwh == pytest.approx({"any_unit_a": 40.0, "any_unit_b": 50.0})

    @pytest.mark.parametrize("scheme_energy_gwh", [0.060, 0.050])
    def test_leaves_scheme_at_or_above_bfe_unchanged(self, scheme_energy_gwh):
        # Arrange: the model's 60 MWh equals or exceeds the scheme energy.
        scheme = BfeScheme("any scheme", scheme_energy_gwh, TWO_STAGE_COUNTED, TWO_STAGES)

        # Act
        new_emax_mwh = corrected_emax_mwh(scheme, TWO_STAGE_EMAX_MWH)

        # Assert
        assert new_emax_mwh == {}

    def test_leaves_stage_at_its_energy_unchanged(self):
        # Arrange: unit a already holds its stage energy of 40 MWh.
        scheme = BfeScheme("any scheme", 1.000, TWO_STAGE_COUNTED, TWO_STAGES)
        emax_mwh_by_name = {**TWO_STAGE_EMAX_MWH, "any_unit_a": 40.0}

        # Act
        new_emax_mwh = corrected_emax_mwh(scheme, emax_mwh_by_name)

        # Assert
        assert new_emax_mwh == pytest.approx({"any_unit_b": 50.0})

    def test_never_lowers_a_stage_above_its_energy(self):
        # Arrange: unit a holds 60 MWh of a 40 MWh stage; the scheme is still short.
        scheme = BfeScheme("any scheme", 1.000, TWO_STAGE_COUNTED, TWO_STAGES)
        emax_mwh_by_name = {**TWO_STAGE_EMAX_MWH, "any_unit_a": 60.0}

        # Act
        new_emax_mwh = corrected_emax_mwh(scheme, emax_mwh_by_name)

        # Assert
        assert new_emax_mwh == pytest.approx({"any_unit_b": 50.0})

    def test_splits_a_stage_by_the_units_current_storage(self):
        # Arrange: two units hold 1 and 3 MWh of one 20 MWh stage.
        stage = BfeStage("any shared stage", 0.020, ("any_unit_p1", "any_unit_p2"))
        scheme = BfeScheme("any scheme", 1.000, ("any_unit_p1", "any_unit_p2"), (stage,))

        # Act
        new_emax_mwh = corrected_emax_mwh(scheme, {"any_unit_p1": 1.0, "any_unit_p2": 3.0})

        # Assert
        assert new_emax_mwh == pytest.approx({"any_unit_p1": 5.0, "any_unit_p2": 15.0})

    def test_sets_stages_to_their_energy_also_downwards(self):
        # Arrange: unit a holds 1000 MWh of a 40 MWh stage; unit b is below its 50 MWh.
        scheme = BfeScheme(
            "any scheme", 0.100, TWO_STAGE_COUNTED, TWO_STAGES, set_to_stage_energy=True
        )
        emax_mwh_by_name = {**TWO_STAGE_EMAX_MWH, "any_unit_a": 1000.0}

        # Act
        new_emax_mwh = corrected_emax_mwh(scheme, emax_mwh_by_name)

        # Assert
        assert new_emax_mwh == pytest.approx({"any_unit_a": 40.0, "any_unit_b": 50.0})

    def test_leaves_out_counted_units_missing_from_the_year(self):
        # Arrange: unit c is counted but does not exist this year, so the model
        # holds 30 MWh and the 70 MWh shortfall exceeds the 60 MWh of gaps.
        scheme = BfeScheme("any scheme", 0.100, TWO_STAGE_COUNTED, TWO_STAGES)
        emax_mwh_by_name = {"any_unit_a": 10.0, "any_unit_b": 20.0}

        # Act
        new_emax_mwh = corrected_emax_mwh(scheme, emax_mwh_by_name)

        # Assert
        assert new_emax_mwh == pytest.approx({"any_unit_a": 40.0, "any_unit_b": 50.0})

    def test_raises_when_a_stage_unit_is_missing(self):
        # Arrange
        scheme = BfeScheme("any scheme", 0.100, TWO_STAGE_COUNTED, TWO_STAGES)
        emax_mwh_by_name = {"any_unit_b": 20.0, "any_unit_c": 30.0}

        # Act & Assert
        with pytest.raises(CapacityDataError, match=re.escape(
            "Scheme any scheme: stage units ['any_unit_a'] are not in the database."
        )):
            corrected_emax_mwh(scheme, emax_mwh_by_name)

    def test_raises_when_a_stage_to_change_holds_no_storage(self):
        # Arrange
        scheme = BfeScheme("any scheme", 0.100, TWO_STAGE_COUNTED, TWO_STAGES)
        emax_mwh_by_name = {**TWO_STAGE_EMAX_MWH, "any_unit_a": 0.0}

        # Act & Assert
        with pytest.raises(CapacityDataError, match=re.escape(
            "Scheme any scheme, stage any stage a: units ['any_unit_a'] hold no storage, "
            "so there are no shares to split the stage energy by."
        )):
            corrected_emax_mwh(scheme, emax_mwh_by_name)


class TestCorrectionRows:
    def test_keeps_pmax_and_writes_new_emax_of_changed_units(self):
        # Arrange: unit a already holds its stage energy, so only unit b changes.
        scheme = BfeScheme("any scheme", 1.000, TWO_STAGE_COUNTED, TWO_STAGES)
        units = [
            StorageUnit("any_unit_a", pmax_mw=5.0, emax_mwh=40.0),
            StorageUnit("any_unit_b", pmax_mw=7.0, emax_mwh=20.0),
            StorageUnit("any_unit_c", pmax_mw=9.0, emax_mwh=30.0),
        ]

        # Act
        corrections = correction_rows(2040, units, (scheme,))

        # Assert
        assert corrections == [StorageCorrection(
            year=2040,
            gen_name="any_unit_b",
            capacity_mw=7.0,
            emax_mwh=pytest.approx(50.0),
            citation=f"{BFE_SOURCE}: scheme any scheme 1.00 GWh, "
                     "stage any stage b 0.05 GWh; see issue #50",
        )]

    def test_raises_when_a_gen_name_appears_twice(self):
        # Arrange
        units = [
            StorageUnit("any_duplicate_unit", pmax_mw=5.0, emax_mwh=1.0),
            StorageUnit("any_duplicate_unit", pmax_mw=5.0, emax_mwh=1.0),
        ]

        # Act & Assert
        with pytest.raises(CapacityDataError, match=re.escape(
            "Year 2040: a GenName appears more than once."
        )):
            correction_rows(2040, units, ())
