"""Tests for `definitions.py`: the constants and naming rules the modules share."""

import re

import numpy as np
import pytest

from src.plugins.pv_climatedata_processor import definitions


class TestAzimuthLabel:
    """The compass label a profile column is named with."""

    @pytest.mark.parametrize(
        ("azimuth", "expected"),
        [(180, "S"), (180.0, "S"), (np.int64(225), "SW")],
        ids=["int", "float, as step 04 parses a name field", "numpy int, as read from a file"],
    )
    def test_a_mapped_azimuth_returns_its_compass_label(
        self, azimuth: float, expected: str
    ) -> None:
        # Arrange
        sut = definitions.azimuth_label

        # Act
        result = sut(azimuth)

        # Assert
        assert result == expected

    def test_an_unmapped_azimuth_raises_instead_of_naming_a_column_after_it(
        self,
    ) -> None:
        """An azimuth outside the map raises here, rather than naming a column
        such as `tilt-35_200` that no step writes or reads."""
        # Arrange
        sut = definitions.azimuth_label
        message = (
            "Azimuth 200 has no compass label; AZIMUTH_MAP covers [0, 90, 135, "
            "180, 225, 270]. Naming a column after the number instead would name "
            "a variable no other step writes."
        )

        # Act & Assert
        with pytest.raises(KeyError, match=re.escape(message)):
            sut(200)

    def test_the_azimuth_map_covers_the_committed_orientations(self) -> None:
        """The six azimuths rooftop's historic reference file carries."""
        # Act & Assert
        assert definitions.AZIMUTH_MAP == {
            0: "N", 90: "E", 135: "SE", 180: "S", 225: "SW", 270: "W",
        }


class TestProfileColumn:
    @pytest.mark.parametrize(
        ("tilt", "azimuth", "expected"),
        [
            (35, 180, "tilt-35_S"),
            (0, 90, "tilt-0_E"),                     # a flat roof keeps tilt 0
            (np.int64(15), np.int64(225), "tilt-15_SW"),  # as read from a file
        ],
    )
    def test_a_tilt_and_an_azimuth_name_their_profile_column(
        self, tilt: int, azimuth: int, expected: str
    ) -> None:
        # Arrange
        sut = definitions.profile_column

        # Act
        result = sut(tilt, azimuth)

        # Assert
        assert result == expected
        assert definitions.PROFILE_COLUMN_PATTERN.fullmatch(result)


class TestClimateColumnFor:
    """How every step pairs a profile column with its climate variable."""

    @pytest.mark.parametrize(
        ("profile_column", "expected"),
        [
            ("tilt-0_S", "tilt-3_S"),     # a flat roof reads the nearest climate tilt
            ("tilt-0_E", "tilt-3_E"),
            ("tilt-3_S", "tilt-3_S"),     # tilt 3 itself is untouched
            ("tilt-35_SW", "tilt-35_SW"),
        ],
    )
    def test_a_profile_column_pairs_with_its_climate_variable(
        self, profile_column: str, expected: str
    ) -> None:
        # Arrange
        sut = definitions.climate_column_for

        # Act
        result = sut(profile_column)

        # Assert
        assert result == expected

    def test_a_name_that_is_not_a_profile_column_raises(self) -> None:
        # Arrange
        sut = definitions.climate_column_for
        message = (
            "'tilt_0_azimuth_S' is not a profile column name; expected "
            "'tilt-<degrees>_<compass label>', as in 'tilt-35_S'"
        )

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut("tilt_0_azimuth_S")


class TestTheExportedSchemaNames:
    """These names are a contract with code outside this module.

    Every reader indexes the column by name, so a rename here raises a
    KeyError at another layer, or in MATLAB.
    """

    def test_the_remaining_schema_names(self) -> None:
        """`GenNum` becomes `idGen` in `upload_res_data`."""
        # Act & Assert
        assert definitions.GEN_NUMBER_COLUMN == "GenNum"
        assert definitions.GEN_START_YEAR_COLUMN == "StartYr"
        assert definitions.PROFILE_YEAR_COLUMN == "year"
        assert definitions.PROFILE_SUM_COLUMN == "SUM"
