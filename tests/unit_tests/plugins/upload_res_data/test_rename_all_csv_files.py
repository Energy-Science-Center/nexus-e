from pathlib import Path

import pytest

from src.plugins.upload_res_data.rename_all_csv_files import (
    RenameConfig,
    _discover_folders,
    _select_folders,
    load_rename_config,
    run,
)

_HYDRORES_HEADER = "resid,resname,stor_max (1000 m3),elevation_m,year,cascade_id,profile_unit,timeSeries,,\n"
_RENAMED_HYDRORES_HEADER = "resid,resname,stor_max,elevation_m,year,cascade_id,prof_unit,timeSeries,,"


def _hydrores_text(resname: str) -> str:
    """Return a source hydrores.csv with one reservoir called resname."""
    return _HYDRORES_HEADER + f"1,{resname},100,1800,2020,7,m3/s,0.5,0.6,0.7\n"


def _write_text(path: Path, text: str) -> None:
    """Write text to path, creating parent folders."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def _write_toml(path: Path, lines: list[str]) -> Path:
    """Write lines as a TOML file at path and return path."""
    path.write_text("\n".join(lines) + "\n")
    return path


class TestLoadRenameConfig:
    def test_valid_file_is_loaded(self, tmp_path):
        # Arrange
        config_file = _write_toml(tmp_path / "rename.toml", [
            f"base_folder = '{tmp_path.as_posix()}'",
            "folders = ['ror_data\\rcp26', 'pv_data/rcp45']",
            "dry_run = true",
            "overwrite_backup = false",
        ])
        expected_result = RenameConfig(
            base_folder=Path(tmp_path.as_posix()),
            folders=["ror_data/rcp26", "pv_data/rcp45"],
            dry_run=True,
            overwrite_backup=False,
        )

        # Act
        result = load_rename_config(config_file)

        # Assert
        assert result == expected_result

    invalid_data = [
        (["folders = []", "dry_run = true", "overwrite_backup = false"], "missing settings"),
        (["folders = []", "dry_run = true", "overwrite_backup = false", "verbose = true"], "unknown settings"),
        (["folders = 'pv_data'", "dry_run = true", "overwrite_backup = false"], "folders must be a list"),
        (["folders = [1]", "dry_run = true", "overwrite_backup = false"], "folders must be a list"),
        (["folders = []", "dry_run = 'yes'", "overwrite_backup = false"], "dry_run must be true or false"),
        (["folders = []", "dry_run = true", "overwrite_backup = 1"], "overwrite_backup must be true or false"),
    ]

    @pytest.mark.parametrize("lines, message", invalid_data)
    def test_invalid_setting_raises(self, tmp_path, lines, message):
        # Arrange
        base_folder_line = [] if message == "missing settings" else [f"base_folder = '{tmp_path.as_posix()}'"]
        config_file = _write_toml(tmp_path / "rename.toml", base_folder_line + lines)

        # Act / Assert
        with pytest.raises(ValueError, match=message):
            load_rename_config(config_file)

    def test_missing_base_folder_raises(self, tmp_path):
        # Arrange
        config_file = _write_toml(tmp_path / "rename.toml", [
            f"base_folder = '{(tmp_path / 'does_not_exist').as_posix()}'",
            "folders = []",
            "dry_run = true",
            "overwrite_backup = false",
        ])

        # Act / Assert
        with pytest.raises(ValueError, match="is not an existing folder"):
            load_rename_config(config_file)


class TestFolderSelection:
    def test_discover_skips_base_folder_and_backup(self, tmp_path):
        # Arrange
        _write_text(tmp_path / "top.csv", "a\n1\n")
        _write_text(tmp_path / "ror_data" / "rcp26" / "gens.csv", "a\n1\n")
        _write_text(tmp_path / "_backup" / "ror_data" / "rcp26" / "gens.csv", "a\n1\n")

        # Act
        result = _discover_folders(tmp_path)

        # Assert
        assert result == {tmp_path / "ror_data" / "rcp26": ["gens.csv"]}

    def test_empty_folder_list_selects_all(self, tmp_path):
        # Arrange
        all_folders = {tmp_path / "a": ["x.csv"], tmp_path / "b": ["y.csv"]}
        config = RenameConfig(base_folder=tmp_path, folders=[], dry_run=False, overwrite_backup=False)

        # Act
        result = _select_folders(all_folders, config)

        # Assert
        assert result == all_folders

    def test_named_folders_are_selected(self, tmp_path):
        # Arrange
        all_folders = {tmp_path / "a" / "1": ["x.csv"], tmp_path / "b": ["y.csv"]}
        config = RenameConfig(base_folder=tmp_path, folders=["a/1"], dry_run=False, overwrite_backup=False)

        # Act
        result = _select_folders(all_folders, config)

        # Assert
        assert result == {tmp_path / "a" / "1": ["x.csv"]}

    def test_unknown_folder_raises(self, tmp_path):
        # Arrange
        all_folders = {tmp_path / "a": ["x.csv"]}
        config = RenameConfig(base_folder=tmp_path, folders=["c"], dry_run=False, overwrite_backup=False)

        # Act / Assert
        with pytest.raises(ValueError, match="'c'"):
            _select_folders(all_folders, config)


class TestRun:
    def _config(self, base_folder: Path, dry_run: bool = False, overwrite_backup: bool = False) -> RenameConfig:
        """Return a config that processes the hydro folder under base_folder."""
        return RenameConfig(base_folder=base_folder, folders=["hydro"], dry_run=dry_run, overwrite_backup=overwrite_backup)

    def _live_lines(self, base_folder: Path) -> list[str]:
        """Return the lines of the live hydrores.csv."""
        return (base_folder / "hydro" / "hydrores.csv").read_text(encoding="utf-8-sig").splitlines()

    def test_dry_run_writes_nothing(self, tmp_path):
        # Arrange
        _write_text(tmp_path / "hydro" / "hydrores.csv", _hydrores_text("Lac A"))

        # Act
        run(self._config(tmp_path, dry_run=True))

        # Assert
        assert (tmp_path / "hydro" / "hydrores.csv").read_text() == _hydrores_text("Lac A")
        assert not (tmp_path / "_backup").exists()

    def test_run_renames_and_backs_up(self, tmp_path):
        # Arrange
        _write_text(tmp_path / "hydro" / "hydrores.csv", _hydrores_text("Lac A"))

        # Act
        run(self._config(tmp_path))

        # Assert
        assert self._live_lines(tmp_path)[0] == _RENAMED_HYDRORES_HEADER
        assert (tmp_path / "_backup" / "hydro" / "hydrores.csv").read_text() == _hydrores_text("Lac A")

    def test_rerun_without_overwrite_renames_the_backed_up_originals(self, tmp_path):
        # Arrange
        _write_text(tmp_path / "hydro" / "hydrores.csv", _hydrores_text("Lac A"))
        run(self._config(tmp_path))
        _write_text(tmp_path / "hydro" / "hydrores.csv", _hydrores_text("Lac B"))

        # Act
        run(self._config(tmp_path, overwrite_backup=False))

        # Assert
        assert self._live_lines(tmp_path)[1].startswith("1,Lac A,")
        assert (tmp_path / "_backup" / "hydro" / "hydrores.csv").read_text() == _hydrores_text("Lac A")

    def test_rerun_with_overwrite_replaces_the_backup(self, tmp_path):
        # Arrange
        _write_text(tmp_path / "hydro" / "hydrores.csv", _hydrores_text("Lac A"))
        run(self._config(tmp_path))
        _write_text(tmp_path / "hydro" / "hydrores.csv", _hydrores_text("Lac B"))

        # Act
        run(self._config(tmp_path, overwrite_backup=True))

        # Assert
        assert self._live_lines(tmp_path)[1].startswith("1,Lac B,")
        assert (tmp_path / "_backup" / "hydro" / "hydrores.csv").read_text() == _hydrores_text("Lac B")
