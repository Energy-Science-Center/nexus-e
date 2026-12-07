"""Tests for `paths.py`: the folders one step writes and the next reads."""

import os
import re

import pytest

from src.plugins.pv_climatedata_processor import paths


class TestRunFolder:
    def test_the_run_folder_is_the_technology_and_the_file_name_without_extension(
        self,
    ) -> None:
        # Arrange
        sut = paths.run_folder

        # Act
        result = sut("agri", "/data/agri_scenario2.nc")

        # Assert
        assert result == os.path.join("agri", "agri_scenario2")


class TestStageFolders:
    """Each stage's folder, as the next stage reads it."""

    def test_step_02_writes_a_climate_year_where_its_folder_name_says(self) -> None:
        # Act
        result = paths.climate_year_dir("/base", "rooftop/ref", "RCP26", 2030)

        # Assert
        assert result == os.path.join(
            "/base", "02_filter_and_scale", "rooftop/ref", "RCP26", "climate_year_2030"
        )

    def test_step_03_writes_hourly_profiles_to_its_artificial_folder(self) -> None:
        # Act
        result = paths.hourly_profiles_dir("/base", "rooftop/ref", "RCP26", 2030)

        # Assert
        assert result == os.path.join(
            "/base", "03_temporal_downscaling", "rooftop/ref", "RCP26", "artificial_2030"
        )

    def test_a_bus_file_is_the_bus_name_with_the_netcdf_suffix(self) -> None:
        # Act
        result = paths.bus_file("/folder", "CH_Aathal_220")

        # Assert
        assert result == os.path.join("/folder", "CH_Aathal_220.nc")


class TestTargetYearsFolder:
    """The export's year folder, which step 04 writes and step 05 reads."""

    @pytest.mark.parametrize(
        ("target_years", "expected"),
        [
            ([2030, 2040, 2050], "allyears"),
            ([2050, 2030, 2040], "allyears"),   # the set, not the order
            ([2050], "2050"),
            ([2040, 2030], "2030-2040"),        # sorted before joining
            ([2030, 2040, 2060], "2030-2040-2060"),  # three years, not *the* three
        ],
    )
    def test_the_three_naming_branches(
        self, target_years: list[int], expected: str
    ) -> None:
        """Expected names written by hand, not derived from the expression."""
        # Arrange
        sut = paths._target_years_folder

        # Act
        result = sut(target_years)

        # Assert
        assert result == expected

    def test_an_empty_year_list_raises(self) -> None:
        """An empty folder name would put the export one level up, beside the
        year folders. `Config` refuses an empty `years`, so only a step
        configured directly reaches this."""
        # Arrange
        sut = paths._target_years_folder
        message = "target_years is empty, so the export has no folder name"

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut([])


class TestExportOutputDir:
    @pytest.mark.parametrize(
        ("export_to_zengarden", "tail"),
        [
            (False, ("strgrid2040", "rooftop", "RCP26", "2050", "winteropt")),
            (True, ("strgrid2040", "rooftop", "RCP26", "2050", "winteropt", "ZENGARDEN")),
        ],
    )
    def test_the_zengarden_export_goes_in_a_child_of_the_output_directory(
        self, export_to_zengarden: bool, tail: tuple[str, ...]
    ) -> None:
        """Step 04 appends it on write; step 05 descends into it."""
        # Arrange
        sut = paths.export_output_dir

        # Act
        result = sut(
            "/base", "strgrid2040", "rooftop", "RCP26", [2050], "winteropt",
            export_to_zengarden,
        )

        # Assert
        assert result == os.path.join("/base", "final_results", *tail)
