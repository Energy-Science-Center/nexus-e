import os

import pytest

from src.plugins.postprocess.legacy.moveToMysql import filter_excluded


class TestFilterExcluded:

    def test_keep_all_files_when_no_patterns_given(self):
        # Arrange
        any_files = [
            os.path.join("Outputs", "any_simulation", "any_table.csv"),
            os.path.join("Outputs", "any_simulation", "another_table.csv"),
        ]

        # Act
        kept_files = filter_excluded(any_files, [])

        # Assert
        assert kept_files == any_files

    @pytest.mark.parametrize(
        ("exclude_patterns", "expected_kept_names"),
        [
            (["any_table_hourly_*"], ["any_table_yearly"]),
            (["any_table_hourly_2020"], ["any_table_hourly_2030", "any_table_yearly"]),
            (["*hourly*", "*yearly"], []),
            (["no_match_*"], ["any_table_hourly_2020", "any_table_hourly_2030", "any_table_yearly"]),
        ],
    )
    def test_drop_files_whose_name_matches_a_pattern(
        self, exclude_patterns: list[str], expected_kept_names: list[str]
    ):
        # Arrange
        folder = os.path.join("Outputs", "any_simulation")
        any_files = [
            os.path.join(folder, "any_table_hourly_2020.csv"),
            os.path.join(folder, "any_table_hourly_2030.csv"),
            os.path.join(folder, "any_table_yearly.csv"),
        ]
        expected_kept_files = [
            os.path.join(folder, f"{name}.csv") for name in expected_kept_names
        ]

        # Act
        kept_files = filter_excluded(any_files, exclude_patterns)

        # Assert
        assert kept_files == expected_kept_files

    def test_match_patterns_case_insensitively_by_default(self):
        # Arrange
        any_files = [os.path.join("Outputs", "any_simulation", "Any_Table.csv")]

        # Act
        kept_files = filter_excluded(any_files, ["ANY_TABLE"])

        # Assert
        assert kept_files == []

    def test_ignore_folder_and_extension_when_matching(self):
        # Arrange
        # The pattern matches the folder name and would match with the
        # extension, but not the bare file name, so the file is kept.
        given_file = [os.path.join("any_folder", "any_table.csv")]
        exclusion_patterns = ["any_folder*", "any_table.csv"]
        expected_results = given_file

        # Act
        kept_files = filter_excluded(given_file, exclusion_patterns)

        # Assert
        assert kept_files == expected_results
