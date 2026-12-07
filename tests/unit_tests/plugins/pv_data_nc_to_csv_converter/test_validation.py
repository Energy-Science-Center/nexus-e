from pathlib import Path

import pandas as pd
import pytest

from src.plugins.pv_data_nc_to_csv_converter.constants import ROOFTOP_OUTPUT_FILES, OutputFiles
from src.plugins.pv_data_nc_to_csv_converter.validation import find_inconsistencies, validate_output_files

OUTPUT_FILES = OutputFiles("gens.csv", "profiles.csv")


def generator_table() -> pd.DataFrame:
    return pd.DataFrame({
        "GenName": ["CH_RES_PV_A", "CH_RES_PV_B"],
        "idProfile": [1, 2],
        "Pmax": [1.5, 2.0],
    })


def profile_table() -> pd.DataFrame:
    return pd.DataFrame({
        "idProfile": [1, 2],
        "name": ["CH_RES_PV_A", "CH_RES_PV_B"],
        "SUM": [1000.0, 1500.0],
    })


class TestValidateOutputFiles:
    def test_accepts_a_matching_pair(self, tmp_path: Path) -> None:
        # Arrange
        generator_table().to_csv(tmp_path / "gens.csv", index=False)
        profile_table().to_csv(tmp_path / "profiles.csv", index=False)

        # Act
        validate_output_files(tmp_path, OUTPUT_FILES)

        # Assert: no exception was raised

    def test_raises_for_a_pair_that_does_not_agree(self, tmp_path: Path) -> None:
        # Arrange
        generator_table().assign(idProfile=[2, 1]).to_csv(tmp_path / "gens.csv", index=False)
        profile_table().to_csv(tmp_path / "profiles.csv", index=False)

        # Act & Assert
        with pytest.raises(ValueError):
            validate_output_files(tmp_path, OUTPUT_FILES)

    def test_raises_when_the_named_files_are_missing(self, tmp_path: Path) -> None:
        # Arrange
        generator_table().to_csv(tmp_path / "gens.csv", index=False)
        profile_table().to_csv(tmp_path / "profiles.csv", index=False)

        # Act & Assert
        with pytest.raises(FileNotFoundError):
            validate_output_files(tmp_path, ROOFTOP_OUTPUT_FILES)


class TestFindInconsistencies:
    @pytest.mark.parametrize(
        ("generator_change", "profile_change", "expected_problem"),
        [
            ({"idProfile": [1, 1]}, {"idProfile": [1, 1]},
             "idProfile values are not unique: 1 unique of 2 profiles"),
            ({"Pmax": [1.5, 0.0]}, {}, "1 generators with capacity <= 0 MW"),
            ({}, {"SUM": [1000.0, 0.0]}, "1 profiles with production <= 0 MWh"),
            ({"idProfile": [2, 1]}, {},
             "idProfile values differ between the generator and its profile for 2 generators"),
        ],
        ids=["duplicate_profile_number", "zero_capacity", "zero_production", "ids_swapped"],
    )
    def test_reports_the_failed_check(
        self, generator_change: dict[str, list[object]], profile_change: dict[str, list[object]], expected_problem: str
    ) -> None:
        # Arrange
        generators = generator_table().assign(**generator_change)
        profiles = profile_table().assign(**profile_change)

        # Act
        problems = find_inconsistencies(generators, profiles)

        # Assert
        assert problems == [expected_problem]

    def test_reports_names_that_differ(self) -> None:
        # Arrange
        generators = generator_table().assign(GenName=["CH_RES_PV_A", "CH_RES_PV_C"])

        # Act
        problems = find_inconsistencies(generators, profile_table())

        # Assert
        assert problems == [
            "1 generators only in the table (first: CH_RES_PV_C), 1 only in the profiles (first: CH_RES_PV_B)",
            "idProfile values differ between the generator and its profile for 1 generators",
        ]

    def test_reports_nothing_for_a_matching_pair(self) -> None:
        # Arrange
        generators, profiles = generator_table(), profile_table()

        # Act
        problems = find_inconsistencies(generators, profiles)

        # Assert
        assert problems == []
