from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.plugins.upload_res_data import rename_csv_columns
from src.plugins.upload_res_data.rename_csv_columns import (
    _apply_rename_and_order,
    _assign_gen_idprofile,
    _detect_file_type,
    _resolve_pmin,
    _strip_special_chars,
    rename_res_csv,
)

# Source gens columns that rename to every required DB column without a zero default.
_GENS_SOURCE_REQUIRED = {
    "Gen_ID": ["CH_RES_PV_1", "CH_RES_PV_2"],
    "UnitType": ["RES", "RES"],
    "SubType": ["PV-roof", "PV-roof"],
    "UnitType_2": ["PV", "PV"],
    "NodeCode": ["NODE_A", "NODE_B"],
    "start_year": [2030, 2030],
    "end_year (50yrNucl)": [2060, 2060],
    "Status": [1, 1],
    "P_gen_max in 2015 (MW)": [10.0, 20.0],
    "Pmin (MW)": [0.0, 0.0],
    "Lifetime (yr)": [30, 30],
    "Fuel Type": ["Sun", "Sun"],
    "CO2 Price Indicator": ["None", "None"],
    "Efficiency/HeatRate (MWh elec / MWh heat)": [1.0, 1.0],
}

_PROFILES_SOURCE = {
    "Profile Number": [1, 2],
    "Name": ["CH_RES_PV_1", "CH_RES_PV_2"],
    "1": [0.1, 0.2],
    "2": [0.3, 0.4],
}

_HYDRORES_SOURCE_TEXT = (
    "resid,resname,stor_max (1000 m3),elevation_m,year,cascade_id,profile_unit,timeSeries,,\n"
    "1,Lac A,100,1800,2020,7,m3/s,0.5,0.6,0.7\n"
)


def _write_csv(path: Path, columns: dict) -> None:
    """Write columns (name -> values) as a CSV file at path."""
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(columns).to_csv(path, index=False)


def _header(path: Path) -> list[str]:
    """Return the header cells of the CSV file at path, blank headers included."""
    with open(path, encoding="utf-8-sig") as file:
        return file.readline().rstrip("\n").split(",")


class TestDetectFileType:
    detect_data = [
        (["resid", "resname", "timeSeries"], "hydrores"),
        (["Profile Number", "Name", "1"], "profiles"),
        (["idProfile", "name", "1", "2"], "profiles"),
        (["Gen_ID", "start_year"], "gens"),
        (["GenName", "idProfile", "name"], "gens"),
    ]

    @pytest.mark.parametrize("columns, expected_result", detect_data)
    def test_detect_file_type_from_columns(self, columns, expected_result):
        # Arrange
        df = pd.DataFrame(columns=columns)

        # Act
        result = _detect_file_type(df)

        # Assert
        assert result == expected_result


class TestStripSpecialChars:
    strip_data = [
        ("Zürich", "Zuerich"),
        ("Straße", "Strasse"),
        ("ÄÖÜ", "AeOeUe"),
        ("Genève", "Geneve"),
        ("Mendrisio Città", "Mendrisio Citta"),
        ("Bad�Name", "BadName"),
        ("CH_RES_PV_1", "CH_RES_PV_1"),
    ]

    @pytest.mark.parametrize("value, expected_result", strip_data)
    def test_strip_special_chars_from_string(self, value, expected_result):
        # Act
        result = _strip_special_chars(value)

        # Assert
        assert result == expected_result

    @pytest.mark.parametrize("value", [3.5, 7, None])
    def test_non_string_is_returned_unchanged(self, value):
        # Act
        result = _strip_special_chars(value)

        # Assert
        assert result is value


class TestResolvePmin:
    winner_data = [
        ({"Pmin (MW)": [5.0, 0.0], "Pmin_database (MW)": [0.0, 0.0]}, [5.0, 0.0]),
        ({"Pmin (MW)": [0.0, 0.0], "Pmin_database (MW)": [3.0, 4.0]}, [3.0, 4.0]),
        ({"Pmin (MW)": [0.0, 0.0], "Pmin_database (MW)": [0.0, 0.0]}, [0.0, 0.0]),
        ({"Pmin (MW)": [np.nan, 0.0], "Pmin_database (MW)": [9.0, 9.0]}, [9.0, 9.0]),
        ({"Pmin (MW)": [2.0, np.nan]}, [2.0, 0.0]),
        ({"Pmin_database (MW)": [np.nan, 1.0]}, [0.0, 1.0]),
    ]

    @pytest.mark.parametrize("columns, expected_pmin", winner_data)
    def test_source_column_with_data_becomes_pmin(self, columns, expected_pmin):
        # Arrange
        df = pd.DataFrame(columns)

        # Act
        result = _resolve_pmin(df)

        # Assert
        assert list(result.columns) == ["Pmin"]
        assert result["Pmin"].tolist() == expected_pmin

    def test_both_source_columns_with_data_raises(self):
        # Arrange
        df = pd.DataFrame({"Pmin (MW)": [1.0], "Pmin_database (MW)": [2.0]})

        # Act / Assert
        with pytest.raises(ValueError, match="Multiple Pmin source columns"):
            _resolve_pmin(df)

    def test_no_source_column_raises(self):
        # Arrange
        df = pd.DataFrame({"GenName": ["A"]})

        # Act / Assert
        with pytest.raises(ValueError, match="cannot resolve 'Pmin'"):
            _resolve_pmin(df)

    def test_no_source_column_with_pmin_zero_ok_sets_zero(self):
        # Arrange
        df = pd.DataFrame({"GenName": ["A", "B"]})

        # Act
        result = _resolve_pmin(df, pmin_zero_ok=True)

        # Assert
        assert result["Pmin"].tolist() == [0, 0]

    def test_already_resolved_pmin_is_unchanged(self):
        # Arrange
        df = pd.DataFrame({"Pmin": [4.0]})

        # Act
        result = _resolve_pmin(df)

        # Assert
        assert result["Pmin"].tolist() == [4.0]


class TestApplyRenameAndOrder:
    def test_gens_columns_are_renamed_classified_and_dropped(self):
        # Arrange
        df = pd.DataFrame({
            "Comment": ["keep", "keep"],
            "Pmin (MW)": [0.0, 0.0],
            "Gen_ID": ["CH_RES_PV_1", "CH_RES_PV_2"],
            "name": ["CH_RES_PV_1", "CH_RES_PV_2"],
            "VOM lookup": [1.0, 2.0],
            "Notes": [np.nan, np.nan],
        })

        # Act
        result, uploaded_present, with_data, without_data, always_dropped, autonumbered = _apply_rename_and_order(df, "gens")

        # Assert
        assert list(result.columns) == ["Comment", "Pmin", "GenName", "Notes"]
        assert uploaded_present == ["GenName", "Pmin"]
        assert with_data == ["Comment"]
        assert without_data == ["Notes"]
        assert always_dropped == ["VOM lookup"]
        assert autonumbered is False

    def test_profiles_are_renamed_without_pmin_handling(self):
        # Arrange
        df = pd.DataFrame(_PROFILES_SOURCE)

        # Act
        result, uploaded_present, with_data, _, _, autonumbered = _apply_rename_and_order(df, "profiles")

        # Assert
        assert list(result.columns) == ["idProfile", "name", "1", "2"]
        assert result["idProfile"].tolist() == [1, 2]
        assert uploaded_present == []
        assert with_data == ["idProfile", "name", "1", "2"]
        assert autonumbered is False

    def test_empty_profile_numbers_are_autonumbered(self):
        # Arrange
        df = pd.DataFrame({"Profile Number": [np.nan, np.nan, np.nan], "Name": ["a", "b", "c"], "1": [0.1, 0.2, 0.3]})

        # Act
        result, _, _, _, _, autonumbered = _apply_rename_and_order(df, "profiles")

        # Assert
        assert result["idProfile"].tolist() == [1, 2, 3]
        assert autonumbered is True


class TestAssignGenIdProfile:
    def test_idprofile_is_matched_by_name(self, tmp_path):
        # Arrange
        gens = pd.DataFrame({"GenName": ["CH_RES_PV_2", "CH_RES_PV_1"]})
        profiles = pd.DataFrame({"idProfile": [11, 12], "name": ["CH_RES_PV_1", "CH_RES_PV_2"]})

        # Act
        result, derived = _assign_gen_idprofile(gens, tmp_path, profiles_df=profiles)

        # Assert
        assert result["idProfile"].tolist() == [12, 11]
        assert derived is True

    def test_existing_idprofile_is_unchanged(self, tmp_path):
        # Arrange
        gens = pd.DataFrame({"GenName": ["CH_RES_PV_1"], "idProfile": [5]})

        # Act
        result, derived = _assign_gen_idprofile(gens, tmp_path)

        # Assert
        assert result["idProfile"].tolist() == [5]
        assert derived is False

    def test_unmatched_genname_raises(self, tmp_path):
        # Arrange
        gens = pd.DataFrame({"GenName": ["CH_RES_PV_1", "CH_RES_PV_9"]})
        profiles = pd.DataFrame({"idProfile": [11], "name": ["CH_RES_PV_1"]})

        # Act / Assert
        with pytest.raises(ValueError, match="CH_RES_PV_9"):
            _assign_gen_idprofile(gens, tmp_path, profiles_df=profiles)

    def test_profiles_without_db_column_names_raises(self, tmp_path):
        # Arrange
        gens = pd.DataFrame({"GenName": ["CH_RES_PV_1"]})
        profiles = pd.DataFrame({"Profile Number": [11], "Name": ["CH_RES_PV_1"]})

        # Act / Assert
        with pytest.raises(ValueError, match="must have DB column names"):
            _assign_gen_idprofile(gens, tmp_path, profiles_df=profiles)

    def test_no_profiles_file_in_folder_raises(self, tmp_path):
        # Arrange
        gens = pd.DataFrame({"GenName": ["CH_RES_PV_1"]})

        # Act / Assert
        with pytest.raises(FileNotFoundError, match="No profiles file"):
            _assign_gen_idprofile(gens, tmp_path)

    def test_two_profiles_files_in_folder_raises(self, tmp_path):
        # Arrange
        gens = pd.DataFrame({"GenName": ["CH_RES_PV_1"]})
        _write_csv(tmp_path / "profiles_a.csv", _PROFILES_SOURCE)
        _write_csv(tmp_path / "profiles_b.csv", _PROFILES_SOURCE)

        # Act / Assert
        with pytest.raises(ValueError, match="Multiple profiles files"):
            _assign_gen_idprofile(gens, tmp_path)


class TestRenameResCsv:
    def test_gens_file_is_written_in_upload_layout(self, tmp_path, monkeypatch):
        # Arrange
        monkeypatch.setattr("builtins.input", lambda prompt: "y")
        _write_csv(tmp_path / "pv" / "profiles.csv", _PROFILES_SOURCE)
        _write_csv(tmp_path / "pv" / "gens.csv", {
            **_GENS_SOURCE_REQUIRED,
            "Comment": ["extra", "extra"],
            "VOM lookup": [1.0, 1.0],
            "Notes": [np.nan, np.nan],
        })
        expected_header = [
            "GenName", "GenType", "Technology", "UnitType", "SwissgridNodeCode",
            "StartYr", "EndYr", "CandidateUnit", "status", "idProfile",
            "Pmax", "Pmin",
            "RU", "RD", "RU_start", "RD_shutd", "UT", "DT", "Pini", "Tini", "Qmax", "Qmin",
            "VOM_Cost", "FOM_Cost", "InvCost", "InvCost_E", "InvCost_Charge", "StartCost", "TotVarCost", "Lifetime",
            "meanErrorForecast24h", "sigmaErrorForecast24h", "FuelType", "CO2Type", "GenEffic", "CO2Rate",
            "", "cols right not uploaded ->", "Comment",
        ]

        # Act
        rename_res_csv(tmp_path, "pv", ["gens.csv", "profiles.csv"])

        # Assert
        assert _header(tmp_path / "pv" / "gens.csv") == expected_header
        gens = pd.read_csv(tmp_path / "pv" / "gens.csv")
        assert gens["idProfile"].tolist() == [1, 2]
        assert gens["VOM_Cost"].tolist() == [0, 0]
        assert _header(tmp_path / "pv" / "profiles.csv") == ["idProfile", "name", "1", "2"]

    def test_originals_are_backed_up(self, tmp_path):
        # Arrange
        (tmp_path / "hydro").mkdir()
        (tmp_path / "hydro" / "hydrores.csv").write_text(_HYDRORES_SOURCE_TEXT)
        (tmp_path / "hydro" / "readme.txt").write_text("notes")

        # Act
        rename_res_csv(tmp_path, "hydro", ["hydrores.csv"])

        # Assert
        backup = tmp_path / rename_csv_columns.BACKUP_FOLDER_NAME / "hydro"
        assert (backup / "hydrores.csv").read_text() == _HYDRORES_SOURCE_TEXT
        assert (backup / "readme.txt").read_text() == "notes"

    def test_existing_backup_copy_is_kept(self, tmp_path):
        # Arrange
        (tmp_path / "hydro").mkdir()
        (tmp_path / "hydro" / "hydrores.csv").write_text(_HYDRORES_SOURCE_TEXT)
        backup = tmp_path / rename_csv_columns.BACKUP_FOLDER_NAME / "hydro"
        backup.mkdir(parents=True)
        (backup / "hydrores.csv").write_text("earlier original")

        # Act
        rename_res_csv(tmp_path, "hydro", ["hydrores.csv"])

        # Assert
        assert (backup / "hydrores.csv").read_text() == "earlier original"

    def test_hydrores_keeps_blank_headers_without_separator(self, tmp_path):
        # Arrange
        (tmp_path / "hydro").mkdir()
        (tmp_path / "hydro" / "hydrores.csv").write_text(_HYDRORES_SOURCE_TEXT)
        expected_header = ["resid", "resname", "stor_max", "elevation_m", "year", "cascade_id", "prof_unit", "timeSeries", "", ""]

        # Act
        rename_res_csv(tmp_path, "hydro", ["hydrores.csv"])

        # Assert
        assert _header(tmp_path / "hydro" / "hydrores.csv") == expected_header

    def test_declined_zero_fill_raises(self, tmp_path, monkeypatch):
        # Arrange
        monkeypatch.setattr("builtins.input", lambda prompt: "n")
        _write_csv(tmp_path / "pv" / "profiles.csv", _PROFILES_SOURCE)
        _write_csv(tmp_path / "pv" / "gens.csv", _GENS_SOURCE_REQUIRED)

        # Act / Assert
        with pytest.raises(ValueError, match="Required columns not filled"):
            rename_res_csv(tmp_path, "pv", ["gens.csv", "profiles.csv"])

    def test_zero_fill_is_asked_once_per_folder(self, tmp_path, monkeypatch):
        # Arrange
        prompts = []
        monkeypatch.setattr("builtins.input", lambda prompt: prompts.append(prompt) or "y")
        _write_csv(tmp_path / "pv" / "profiles.csv", _PROFILES_SOURCE)
        _write_csv(tmp_path / "pv" / "gens_a.csv", _GENS_SOURCE_REQUIRED)
        _write_csv(tmp_path / "pv" / "gens_b.csv", _GENS_SOURCE_REQUIRED)

        # Act
        rename_res_csv(tmp_path, "pv", ["gens_a.csv", "gens_b.csv", "profiles.csv"])

        # Assert
        assert len(prompts) == 1

    def test_missing_required_column_raises(self, tmp_path, monkeypatch):
        # Arrange
        monkeypatch.setattr("builtins.input", lambda prompt: "y")
        source = {key: values for key, values in _GENS_SOURCE_REQUIRED.items() if key != "Fuel Type"}
        _write_csv(tmp_path / "pv" / "profiles.csv", _PROFILES_SOURCE)
        _write_csv(tmp_path / "pv" / "gens.csv", source)

        # Act / Assert
        with pytest.raises(ValueError, match="FuelType"):
            rename_res_csv(tmp_path, "pv", ["gens.csv", "profiles.csv"])
