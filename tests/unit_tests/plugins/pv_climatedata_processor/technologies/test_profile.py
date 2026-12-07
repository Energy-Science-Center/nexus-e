"""Tests for how a technology names its generators and reads its inputs."""

import re
from pathlib import Path

import pytest

from src.plugins.pv_climatedata_processor import technologies
from src.plugins.pv_climatedata_processor.technologies import profile, rooftop

from ..conftest import no_default


class TestGeneratorNameParsing:
    """Rooftop's name grammar: a name that does not parse raises, so no capacity is lost."""

    @pytest.mark.parametrize(
        ("gen_name", "expected"),
        [
            (
                "CH_RES_PV_CH_Test_220_35_180_1-10kW",
                {"BusName": "CH_Test_220", "Tilt": "35", "Azimuth": "180", "PV Size Class": "1-10kW"},
            ),
            (
                "CH_RES_PV_Bus_35_180_1-10kW",
                {"BusName": "Bus", "Tilt": "35", "Azimuth": "180", "PV Size Class": "1-10kW"},
            ),
            (
                # The bus name keeps every underscore it was written with.
                "CH_RES_PV_CH_A_B_C_220_8_135_10-30kW",
                {"BusName": "CH_A_B_C_220", "Tilt": "8", "Azimuth": "135", "PV Size Class": "10-30kW"},
            ),
        ],
    )
    def test_a_well_formed_name_splits_into_the_installation_columns(
        self, gen_name: str, expected: dict[str, str]
    ) -> None:
        """The bus name keeps its own underscores; the last three parts are fixed."""
        # Arrange
        sut = rooftop.ROOFTOP_GENERATOR_NAMES.parse

        # Act
        result = sut(gen_name)

        # Assert
        assert result == expected

    @pytest.mark.parametrize(
        ("gen_name", "fields"),
        [
            ("CH_RES_PV_short", 1),
            ("CH_RES_PV_35_180_1-10kW", 3),  # no bus name at all
        ],
    )
    def test_too_few_fields_is_reported_as_too_few(self, gen_name: str, fields: int) -> None:
        """Not as an empty bus name, which is what it would otherwise become."""
        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape(
                f"generator name {gen_name!r} has {fields} fields after 'CH_RES_PV_', "
                "expected at least 4 (BusName_Tilt_Azimuth_PV Size Class)"
            ),
        ):
            rooftop.ROOFTOP_GENERATOR_NAMES.parse(gen_name)

    @pytest.mark.parametrize(
        ("gen_name", "empty"),
        [
            ("CH_RES_PV__35_180_1-10kW", "BusName"),
            ("CH_RES_PV_Bus_35_180_", "PV Size Class"),
            ("CH_RES_PV_Bus__180_1-10kW", "Tilt"),
        ],
    )
    def test_an_empty_field_raises_naming_it(self, gen_name: str, empty: str) -> None:
        """A field left empty between underscores is refused by name."""
        # Act & Assert
        with pytest.raises(
            ValueError, match=re.escape(f"generator name {gen_name!r} has an empty {empty}")
        ):
            rooftop.ROOFTOP_GENERATOR_NAMES.parse(gen_name)

    @pytest.mark.parametrize("gen_name", ["XX_YY_ZZ_Bus_35_180_1-10kW", ""])
    def test_a_name_with_another_prefix_raises(self, gen_name: str) -> None:
        """Even with the right number of parts, a name with another prefix is no rooftop generator."""
        # Arrange
        sut = rooftop.ROOFTOP_GENERATOR_NAMES.parse

        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape(f"generator name {gen_name!r} does not start with 'CH_RES_PV_'"),
        ):
            sut(gen_name)

    @pytest.mark.parametrize(
        ("grammar", "gen_name", "expected"),
        [
            (   # the open field last, as an agri or alpine name has it
                dict(prefix="CH_RES_AlpinePV_", fields=("Scenario", "BusName"), open_field="BusName"),
                "CH_RES_AlpinePV_S5_CH_Gondo_220",
                {"Scenario": "S5", "BusName": "CH_Gondo_220"},
            ),
            (   # no open field with underscores to absorb
                dict(prefix="CH_RES_PV-open_", fields=("Unit", "Azimuth", "Tilt"), open_field="Unit"),
                "CH_RES_PV-open_44_180_45",
                {"Unit": "44", "Azimuth": "180", "Tilt": "45"},
            ),
        ],
    )
    def test_a_grammar_is_data_not_code(self, grammar, gen_name, expected) -> None:
        """Another technology's names need a new grammar value, not a new parser."""
        # Act
        result = profile.NameGrammar(**grammar).parse(gen_name)

        # Assert
        assert result == expected


class TestGeneratorNameFormatting:
    @pytest.mark.parametrize(
        ("key", "gen_name", "record"),
        [
            (
                "rooftop",
                "CH_RES_PV_CH_Aathal_220_35_180_1-10kW",
                {"BusName": "CH_Aathal_220", "Tilt": "35", "Azimuth": "180", "PV Size Class": "1-10kW"},
            ),
            ("openfield", "CH_RES_PV-open_4_180_45", {"Unit": "4", "Azimuth": "180", "Tilt": "45"}),
            (
                "agri",
                "CH_RES_AgriPV_T2_4_90_90",
                {"PV Size Class": "T2", "Unit": "4", "Azimuth": "90", "Tilt": "90"},
            ),
            # A node name with underscores of its own
            ("alpine", "CH_RES_AlpinePV_S5_CH_Gabi_2_220", {"Scenario": "S5", "Node": "CH_Gabi_2_220"}),
        ],
    )
    def test_each_technologys_name_reads_back_as_its_record(
        self, key: str, gen_name: str, record: dict[str, str]
    ) -> None:
        # Arrange
        grammar = technologies.TECHNOLOGIES[key].generator_names

        # Act
        result = grammar.format(record)

        # Assert
        assert result == gen_name
        assert grammar.parse(result) == record

    def test_a_record_that_would_not_read_back_is_refused(self) -> None:
        """An underscore in a fixed field would move every field after it."""
        # Arrange
        grammar = profile.NameGrammar(
            prefix="CH_RES_Any_", fields=("Unit", "Azimuth", "Tilt"), open_field="Unit"
        )

        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape(
                "{'Unit': '4', 'Azimuth': '1_80', 'Tilt': '45'} cannot be named by "
                "'CH_RES_Any_': 'CH_RES_Any_4_1_80_45' reads back as "
                "{'Unit': '4_1', 'Azimuth': '80', 'Tilt': '45'}"
            ),
        ):
            grammar.format({"Unit": 4, "Azimuth": "1_80", "Tilt": 45})


ANY_INPUTS = profile.TechnologyInputs(
    substation_shapefile=Path("any/substations.shp"),
    grid_data_dir=Path("any/grid_data"),
    rooftop_historic_reference="any/rooftop.nc",
)


def handed_inputs(*args, inputs: profile.TechnologyInputs) -> profile.TechnologyInputs:
    """Return the inputs a `UsingInputs` function is handed."""
    return inputs


class TestATechnologyReadsTheConfiguredInputs:
    def test_every_function_reading_inputs_is_handed_the_given_ones(self) -> None:
        # Arrange: two functions read inputs, the climate weights do not
        sut = no_default(
            get_unit_buses=profile.UsingInputs(handed_inputs),
            read_installations=profile.UsingInputs(handed_inputs),
        )

        # Act
        result = sut.bind_inputs(ANY_INPUTS)

        # Assert
        assert result.get_unit_buses("any_dataset") == ANY_INPUTS
        assert result.read_installations("any_folder", "any_reference") == ANY_INPUTS
        assert result.get_climate_weights == sut.get_climate_weights
