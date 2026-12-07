import re

import numpy as np
import pandas as pd
import pytest

from src.plugins.upload_res_data.data_processing import (
    _assert_new_format,
    add_cd_suffixes,
    assert_candidates_have_cd_suffix,
    merge_duplicate_generators,
    prepare_data_profiles,
    prepare_pathway_data,
    process_hydro_cascade,
    process_ror_data,
    select_wind_categories,
)
from src.plugins.upload_res_data.column_map import PROFILES_RENAME


def _profiles(ids: list[int]) -> pd.DataFrame:
    """Return a renamed profiles DataFrame with two hourly values per profile."""
    return pd.DataFrame({
        "idProfile": ids,
        "name": [f"profile_{i}" for i in ids],
        "year": [2020] * len(ids),
        "type": ["Generation"] * len(ids),
        "resolution": ["1"] * len(ids),
        "unit": ["MW"] * len(ids),
        "1": [0.5] * len(ids),
        "2": [0.25] * len(ids),
    })


class TestAssertNewFormat:
    def test_old_column_names_raise(self):
        # Arrange
        df = pd.DataFrame(columns=["Profile Number", "Name"])

        # Act / Assert
        with pytest.raises(ValueError, match="rename_all_csv_files"):
            _assert_new_format(df, required_col="idProfile", rename_map=PROFILES_RENAME)

    def test_missing_required_column_raises(self):
        # Arrange
        df = pd.DataFrame(columns=["name"])

        # Act / Assert
        with pytest.raises(ValueError, match="missing required column 'idProfile'"):
            _assert_new_format(df, required_col="idProfile", rename_map=PROFILES_RENAME)

    def test_new_format_passes(self):
        # Arrange
        df = pd.DataFrame(columns=["idProfile", "name"])

        # Act / Assert
        _assert_new_format(df, required_col="idProfile", rename_map=PROFILES_RENAME)


class TestPrepareDataProfiles:
    def test_hourly_values_become_rounded_json_series(self):
        # Arrange
        raw = pd.DataFrame({
            "idProfile": [1, 2],
            "name": ["a", "b"],
            "Country": ["CH", "CH"],
            "year": [2020, 2020],
            "type": ["Generation", "Generation"],
            "resolution": ["1", "1"],
            "unit": ["MW", "MW"],
            "1": [0.123456, 0.5],
            "2": [1, 0.25],
            "3": [2, np.nan],
        })

        # Act
        result = prepare_data_profiles(raw)

        # Assert
        assert list(result.columns) == ["idProfile", "name", "year", "type", "resolution", "unit", "timeSeries"]
        assert result["timeSeries"].tolist() == ["[0.1235, 1.0, 2.0]", "[0.5, 0.25]"]


class TestSelectWindCategories:
    names = ["WindOn_cat1_A", "WindOn_cat2_B", "WindOn_cat3_C", "WindOn_cat5_D"]
    select_data = [
        ("cat:(1-5)", ["WindOn_cat1_A", "WindOn_cat2_B", "WindOn_cat3_C", "WindOn_cat5_D"]),
        ("cat:(1-3)", ["WindOn_cat1_A", "WindOn_cat2_B", "WindOn_cat3_C"]),
        ("cat:(1-1)", ["WindOn_cat1_A"]),
    ]

    @pytest.mark.parametrize("wind_categories, expected_names", select_data)
    def test_only_allowed_categories_are_kept(self, wind_categories, expected_names):
        # Arrange
        df = pd.DataFrame({"name": self.names})

        # Act
        result = select_wind_categories(df, wind_categories, name_col="name")

        # Assert
        assert result["name"].tolist() == expected_names

    def test_unknown_filter_keeps_all_rows_and_warns(self, caplog):
        # Arrange
        df = pd.DataFrame({"name": self.names})

        # Act
        result = select_wind_categories(df, "cat:(2-3)", name_col="name")

        # Assert
        assert result["name"].tolist() == self.names
        assert "Unknown wind data scenario" in caplog.text


class TestMergeDuplicateGenerators:
    def test_duplicates_are_merged_by_summing_pmax(self):
        # Arrange
        df = pd.DataFrame({
            "GenName": ["A", "A", "B"],
            "StartYr": [2030, 2030, 2030],
            "Pmax": [10.0, 5.0, 3.0],
            "FuelType": ["first", "second", "other"],
        })

        # Act
        result = merge_duplicate_generators(df, tech_type="PV-roof")

        # Assert
        rows = {row.GenName: (row.Pmax, row.FuelType) for row in result.itertuples()}
        assert rows == {"A": (15.0, "first"), "B": (3.0, "other")}

    def test_same_name_in_other_year_is_not_merged(self):
        # Arrange
        df = pd.DataFrame({"GenName": ["A", "A"], "StartYr": [2030, 2040], "Pmax": [10.0, 5.0]})

        # Act
        result = merge_duplicate_generators(df, tech_type="PV-roof")

        # Assert
        assert result["Pmax"].tolist() == [10.0, 5.0]


class TestProcessRorAndHydro:
    def _ror_gens(self) -> pd.DataFrame:
        """Return RoR gens: one plain, one cascade, one without profile."""
        return pd.DataFrame({
            "GenName": ["Zürich RoR", "Cascade RoR", "No profile RoR"],
            "StartYr": [2020, 2020, 2020],
            "Pmax": [1.0, 2.0, 3.0],
            "idProfile": [1, 2, np.nan],
            "HydroCHCasc": [0, 1, 0],
            "WASTA": [11, 12, 13],
        })

    def test_ror_keeps_plain_generators_with_profile(self):
        # Arrange
        gens = self._ror_gens()
        profiles = _profiles([1, 2])

        # Act
        result_gens, result_profiles = process_ror_data(gens, profiles)

        # Assert
        assert result_gens["GenName"].tolist() == ["Zurich RoR"]
        assert result_gens["WASTA"].isna().all()
        assert result_profiles["idProfile"].tolist() == [1]

    def test_ror_does_not_change_its_inputs(self):
        # Arrange
        gens = self._ror_gens()
        profiles = _profiles([1, 2])
        profiles.loc[0, "name"] = "Zürich RoR"

        # Act
        process_ror_data(gens, profiles)

        # Assert
        assert gens["GenName"].tolist() == ["Zürich RoR", "Cascade RoR", "No profile RoR"]
        assert profiles["name"].tolist() == ["Zürich RoR", "profile_2"]

    hydro_data = [
        (True, ["Agg"], True),
        (False, ["Casc"], False),
    ]

    @pytest.mark.parametrize("aggregate_hydro, expected_names, cascade_cols_cleared", hydro_data)
    def test_hydro_filters_by_representation(self, aggregate_hydro, expected_names, cascade_cols_cleared):
        # Arrange
        gens = pd.DataFrame({
            "GenName": ["Agg", "Old", "Casc"],
            "StartYr": [2020, 2000, 2020],
            "EndYr": [2100, 2010, 2100],
            "Pmax": [1.0, 2.0, 3.0],
            "idProfile": [1, 1, 2],
            "HydroCHAgg": [1, 1, 0],
            "HydroCHCasc": [0, 1, 1],
            "WASTA": [11, 12, 13],
        })
        profiles = _profiles([1, 2])

        # Act
        result_gens, _ = process_hydro_cascade(gens, profiles, aggregate_hydro=aggregate_hydro)

        # Assert
        assert result_gens["GenName"].tolist() == expected_names
        assert result_gens["WASTA"].isna().all() == cascade_cols_cleared


class TestPreparePathwayData:
    def test_single_year_is_expanded_to_pathway_years(self):
        # Arrange
        gens = pd.DataFrame({"GenName": ["CH_RES_PV_123"], "StartYr": [2040], "EndYr": [2100], "CandidateUnit": [1]})
        profiles = pd.DataFrame({"name": ["CH_RES_PV_123"]})

        # Act
        result_gens, result_profiles = prepare_pathway_data(gens, profiles, tech_type="PV-roof")

        # Assert
        assert result_gens["StartYr"].tolist() == [2030, 2040, 2050]
        assert result_gens["EndYr"].tolist() == [2039, 2049, 2100]
        names = result_gens["GenName"].tolist()
        assert len(set(names)) == 1
        assert re.fullmatch(r"CH_RES_PV_Cd\d+_123", names[0])
        assert result_profiles["name"].tolist() == [names[0]]

    def test_pathway_rows_get_capped_end_years(self):
        # Arrange
        gens = pd.DataFrame({"GenName": ["A", "A", "A"], "StartYr": [2030, 2040, 2050], "EndYr": [2100, 2100, 2100]})
        profiles = pd.DataFrame({"name": ["A"]})

        # Act
        result_gens, _ = prepare_pathway_data(gens, profiles, tech_type="RoR")

        # Assert
        assert result_gens["StartYr"].tolist() == [2030, 2040, 2050]
        assert result_gens["EndYr"].tolist() == [2039, 2049, 2100]

    def test_ror_gets_no_candidate_suffix(self):
        # Arrange
        gens = pd.DataFrame({"GenName": ["CH_RES_RoR_1"], "StartYr": [2040], "EndYr": [2100]})
        profiles = pd.DataFrame({"name": ["CH_RES_RoR_1"]})

        # Act
        result_gens, result_profiles = prepare_pathway_data(gens, profiles, tech_type="RoR")

        # Assert
        assert set(result_gens["GenName"]) == {"CH_RES_RoR_1"}
        assert result_profiles["name"].tolist() == ["CH_RES_RoR_1"]

    # Expected entries are regex patterns (\d+ stands for "any number") since only the
    # _Cd marker itself is required, not a specific digit.
    suffix_data = [
        (["CH_RES_PV_123"], [1], [r"CH_RES_PV_Cd\d+_123"]),
        (["Wind1"], [1], [r"Wind1_Cd\d+"]),
        (["CH_RES_PV_Cd1_123", "CH_RES_PV_4"], [1, 1], ["CH_RES_PV_Cd1_123", r"CH_RES_PV_Cd\d+_4"]),
        (["CH_RES_PV_Cd2_123"], [1], ["CH_RES_PV_Cd2_123"]),
        (["CH_RES_PV_123", "CH_RES_PV_4"], [1, 0], [r"CH_RES_PV_Cd\d+_123", "CH_RES_PV_4"]),
    ]

    @pytest.mark.parametrize("names, candidate_flags, expected_patterns", suffix_data)
    def test_candidate_suffix(self, names, candidate_flags, expected_patterns):
        # Arrange
        gens = pd.DataFrame({"GenName": names, "CandidateUnit": candidate_flags})
        profiles = pd.DataFrame({"name": names})

        # Act
        result_gens, result_profiles = add_cd_suffixes(gens, profiles, tech_type="WindOn")

        # Assert
        result_names = result_gens["GenName"].tolist()
        for actual, pattern in zip(result_names, expected_patterns):
            assert re.fullmatch(pattern, actual), f"{actual!r} does not match {pattern!r}"
        assert result_profiles["name"].tolist() == result_names


class TestAddCdSuffixesIsIdempotent:
    def test_a_second_pass_changes_nothing(self):
        # Arrange
        gens = pd.DataFrame({"GenName": ["CH_RES_PV_1", "CH_RES_PV_2"], "CandidateUnit": [1, 0]})
        profiles = pd.DataFrame({"name": ["CH_RES_PV_1", "CH_RES_PV_2"]})
        once_gens, once_profiles = add_cd_suffixes(gens, profiles, tech_type="PV-roof")

        # Act
        twice_gens, twice_profiles = add_cd_suffixes(once_gens, once_profiles, tech_type="PV-roof")

        # Assert
        pd.testing.assert_frame_equal(once_gens, twice_gens)
        pd.testing.assert_frame_equal(once_profiles, twice_profiles)

    def test_a_tech_without_candidate_suffix_is_left_alone(self):
        # Arrange
        gens = pd.DataFrame({"GenName": ["CH_RES_RoR_1"], "CandidateUnit": [1]})
        profiles = pd.DataFrame({"name": ["CH_RES_RoR_1"]})

        # Act
        result_gens, result_profiles = add_cd_suffixes(gens, profiles, tech_type="RoR")

        # Assert
        assert result_gens["GenName"].tolist() == ["CH_RES_RoR_1"]
        assert result_profiles["name"].tolist() == ["CH_RES_RoR_1"]


class TestAssertCandidatesHaveCdSuffix:
    def test_passes_when_every_candidate_has_the_suffix(self):
        # Arrange
        gens = pd.DataFrame({
            "GenName": ["CH_RES_PV_Cd1_123", "CH_RES_PV_4"],
            "CandidateUnit": [1, 0],
        })

        # Act / Assert (no raise)
        assert_candidates_have_cd_suffix(gens, tech_type="PV-roof")

    def test_raises_when_a_candidate_is_missing_the_suffix(self):
        # Arrange
        gens = pd.DataFrame({
            "GenName": ["CH_RES_PV_123"],
            "CandidateUnit": [1],
        })

        # Act / Assert
        with pytest.raises(ValueError, match="missing the _Cd suffix"):
            assert_candidates_have_cd_suffix(gens, tech_type="PV-roof")

    def test_ignores_non_candidate_techs(self):
        # Arrange: RoR is not in _CANDIDATE_SUFFIX_TECHS, so a missing suffix is not an error
        gens = pd.DataFrame({
            "GenName": ["CH_RES_RoR_1"],
            "CandidateUnit": [1],
        })

        # Act / Assert (no raise)
        assert_candidates_have_cd_suffix(gens, tech_type="RoR")
