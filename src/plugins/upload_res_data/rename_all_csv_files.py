"""
Rename RES CSV files to the DB column names, configured by a TOML file.

Usage (run from the repo root):
    python -m src.plugins.upload_res_data.rename_all_csv_files path/to/rename.toml

See rename_csv_example.toml for the settings. Messages go to the terminal and to a log file next to
the TOML file (rename.toml -> rename.log).

IMPORTANT — backup behaviour
------------------------------
The first time a folder is processed, every file in it is snapshotted to
<base_folder>/_backup/<subfolder>/ BEFORE any renaming happens.

Running the rename a second time on already-renamed files would apply the
rename maps to columns that are already DB-named, which can cause unexpected
results (double-processing, wrong Pmin resolution, etc.). The setting
overwrite_backup decides what happens for folders that already have a backup:

  false  — keeps the backup, copies the originals back to the live folder and
           renames them from scratch (safe re-run)
  true   — replaces the backup with the current files, then renames them (for new
           input files; the old originals are lost, so never use it on renamed files)
"""

import logging
import shutil
import sys
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

from nexus_e.config import TomlFile
from src.plugins.upload_res_data.rename_csv_columns import (
    BACKUP_FOLDER_NAME,
    preview_res_csv,
    rename_res_csv,
)

@dataclass(frozen=True)
class RenameConfig:
    """Settings of one rename run."""
    base_folder: Path
    folders: list[str]
    dry_run: bool
    overwrite_backup: bool


def load_rename_config(path: Path) -> RenameConfig:
    """Read and validate a rename TOML file; raises on missing, unknown or malformed settings."""
    raw = TomlFile(str(path)).load()
    expected_keys = {"base_folder", "folders", "dry_run", "overwrite_backup"}
    missing = expected_keys - set(raw)
    unknown = set(raw) - expected_keys
    if missing:
        raise ValueError(f"{path}: missing settings {sorted(missing)}")
    if unknown:
        raise ValueError(f"{path}: unknown settings {sorted(unknown)}")

    base_folder = Path(raw["base_folder"])
    if not base_folder.is_dir():
        raise ValueError(f"{path}: base_folder '{base_folder}' is not an existing folder")
    if not isinstance(raw["folders"], list) or not all(isinstance(folder, str) for folder in raw["folders"]):
        raise ValueError(f"{path}: folders must be a list of subfolder paths, got {raw['folders']!r}")
    for key in ("dry_run", "overwrite_backup"):
        if not isinstance(raw[key], bool):
            raise ValueError(f"{path}: {key} must be true or false, got {raw[key]!r}")

    return RenameConfig(
        base_folder=base_folder,
        folders=[folder.replace("\\", "/") for folder in raw["folders"]],
        dry_run=raw["dry_run"],
        overwrite_backup=raw["overwrite_backup"],
    )


def _relative_name(folder: Path, base_folder: Path) -> str:
    """Return folder relative to base_folder with forward slashes."""
    return folder.relative_to(base_folder).as_posix()


def _discover_folders(base_folder: Path) -> dict[Path, list[str]]:
    """Return every subfolder of base_folder holding CSV files (outside the backup folder), with its CSV names."""
    by_folder: dict[Path, list[str]] = defaultdict(list)
    for src in base_folder.rglob("*.csv"):
        if src.parent == base_folder:
            continue
        if BACKUP_FOLDER_NAME in src.relative_to(base_folder).parts:
            continue
        by_folder[src.parent].append(src.name)
    return dict(by_folder)


def _select_folders(all_folders: dict[Path, list[str]], config: RenameConfig) -> dict[Path, list[str]]:
    """Return the folders requested in config (all discovered folders if the list is empty); raises on unknown folders."""
    if not config.folders:
        return all_folders
    by_name = {_relative_name(folder, config.base_folder): folder for folder in all_folders}
    missing = [folder for folder in config.folders if folder not in by_name]
    if missing:
        raise ValueError(f"Folders without CSV files under {config.base_folder}: {missing}")
    return {by_name[folder]: all_folders[by_name[folder]] for folder in config.folders}


def _backup_path(folder: Path, base_folder: Path) -> Path:
    """Return the backup folder of folder."""
    return base_folder / BACKUP_FOLDER_NAME / folder.relative_to(base_folder)


def _restore_from_backup(folders: list[Path], base_folder: Path) -> None:
    """Copy the backed-up originals of each folder back into the folder."""
    for folder in folders:
        for item in _backup_path(folder, base_folder).iterdir():
            if item.is_file():
                shutil.copy2(item, folder / item.name)
        logging.info(f"[RESTORED] {_relative_name(folder, base_folder)}")


def _delete_backups(folders: list[Path], base_folder: Path) -> None:
    """Delete the backup of each folder so the next rename backs up the current files."""
    for folder in folders:
        shutil.rmtree(_backup_path(folder, base_folder))
        logging.info(f"[BACKUP REPLACED] {_relative_name(folder, base_folder)}: old backup deleted, current files are backed up")


def run(config: RenameConfig) -> None:
    """Preview or rename the CSV files of the configured folders."""
    by_folder = _select_folders(_discover_folders(config.base_folder), config)
    if not by_folder:
        logging.warning(f"No subfolders with CSV files found under {config.base_folder}.")
        return
    logging.info(f"Folders to process ({len(by_folder)}):")
    for folder in sorted(by_folder):
        logging.info(f"  {_relative_name(folder, config.base_folder)}")

    backed_up_folders = sorted(folder for folder in by_folder if _backup_path(folder, config.base_folder).exists())

    if config.dry_run:
        # Preview the files the real run would rename: the backed-up originals unless the backup gets replaced.
        preview_from_backup = set() if config.overwrite_backup else set(backed_up_folders)
        if preview_from_backup:
            logging.info(f"[DRY RUN] {len(preview_from_backup)} folder(s) have a backup; previewing the backed-up originals.")
        for folder, files in sorted(by_folder.items()):
            source_root = config.base_folder / BACKUP_FOLDER_NAME if folder in preview_from_backup else config.base_folder
            preview_res_csv(source_root, _relative_name(folder, config.base_folder), files)
        return

    if backed_up_folders:
        logging.info(f"{len(backed_up_folders)} folder(s) already have a backup (overwrite_backup = {str(config.overwrite_backup).lower()}).")
        if config.overwrite_backup:
            _delete_backups(backed_up_folders, config.base_folder)
        else:
            _restore_from_backup(backed_up_folders, config.base_folder)

    for folder, files in sorted(by_folder.items()):
        rename_res_csv(config.base_folder, _relative_name(folder, config.base_folder), files)


def _configure_logging(log_file: Path) -> None:
    """Log INFO and above to the terminal and, with timestamps, to log_file."""
    file_handler = logging.FileHandler(log_file, mode="w", encoding="utf-8")
    file_handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    logging.basicConfig(level=logging.INFO, format="%(message)s", handlers=[logging.StreamHandler(), file_handler])


def main(argv: list[str]) -> None:
    """Run the rename configured by the TOML file given as the only argument."""
    if len(argv) != 1:
        raise SystemExit("Usage: python -m src.plugins.upload_res_data.rename_all_csv_files path/to/rename.toml")
    config_path = Path(argv[0])
    _configure_logging(config_path.with_suffix(".log"))
    run(load_rename_config(config_path))


if __name__ == "__main__":
    main(sys.argv[1:])
