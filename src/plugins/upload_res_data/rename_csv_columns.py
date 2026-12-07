"""
Rename and reorder columns in RES data CSV files.

Applies the DB column names defined in column_map.py and resolves
which Pmin source column maps to the upload column "Pmin" based on which one
actually contains non-zero data:

  only "Pmin (MW)" has non-zero data           →  becomes Pmin;  "Pmin_database (MW)" is dropped
  only "Pmin_database (MW)" has non-zero data  →  becomes Pmin;  "Pmin (MW)" is dropped
  neither has non-zero data                    →  "Pmin (MW)" becomes Pmin (default — Pmin=0
                                                    is a legitimate value, e.g. for wind/PV)
  both have non-zero data                      →  raises ValueError (ambiguous, needs manual resolution)
  neither column is present at all             →  raises ValueError (nothing to resolve from)

Before touching anything, the whole source folder is snapshotted into
<base_folder>/_backup/<subfolder>/ (every file in the folder, not just the one(s) being renamed),
skipping any file that's already backed up so an existing backup never gets
overwritten by an already-renamed version. The renamed file is then written back to
the original location.

Column ordering after rename:
  1. Columns uploaded to MySQL  (from UPLOADED_*_COLS, including "Pmin")
  2. Other columns that still contain data
  3. Columns with no data at all  →  dropped
  4. Columns listed in ALWAYS_DROP_GENS_COLS  →  dropped unconditionally, even if they have data

All string values are also sanitized: German umlauts/ß are transliterated (ü→ue, ö→oe,
ä→ae, ß→ss) and any other accented character (French/Italian place names, etc.) has its
diacritic stripped, so exports from different tools/locales don't leave behind special
or mis-encoded characters in the uploaded CSV. Files are written with utf-8-sig encoding
so they also open correctly in Excel.

For profiles.csv: if 'idProfile' is missing or entirely empty, rows are auto-numbered 1, 2, 3, ...
For gens files: if 'idProfile' is missing or entirely empty, it is derived by matching GenName to
the 'name' column in profiles.csv (which must already be renamed). Raises an error if any GenName
has no matching profile name, so the upload fails visibly rather than silently skipping generators.

profiles.csv only gets a plain rename (PROFILES_RENAME) — no reordering, no always-drop,
no Pmin handling.

hydrores.csv needs special care: its hourly inflow values are stored as thousands of
columns with a literally blank header (only the first, "timeSeries", is named); db_ops.py
locates that block positionally via `columns.get_loc("timeSeries")` onward. So for
hydrores files this tool: skips the empty separator column (it would land inside that
block and shift every hourly value by one), and restores the blank header (pandas reads
it as "Unnamed: N") before writing back out.

Run it through rename_all_csv_files, configured by a TOML file (see rename_csv_example.toml):
    python -m src.plugins.upload_res_data.rename_all_csv_files path/to/rename.toml
"""

from __future__ import annotations

import logging
import re
import shutil
import unicodedata
from pathlib import Path

import pandas as pd

from .column_map import (
    ALWAYS_DROP_GENS_COLS,
    GENS_RENAME,
    HYDRORES_RENAME,
    NON_DB_READABILITY_COLS,
    PROFILES_RENAME,
    UPLOADED_GENS_COLS,
    UPLOADED_HYDRORES_COLS,
    ZERO_FILL_OK_GENS_COLS,
)
from .db_ops import GENCONFIG_ALLOWED_NULL, GENDATA_ALLOWED_NULL

BACKUP_FOLDER_NAME = "_backup"


# Columns that only appear in a specific file type and are never renamed away,
# so they are reliable markers even after the rename map has been applied.
_HYDRORES_MARKERS = {"timeSeries", "resid", "resname", "stor_max (1000 m3)"}
_PROFILES_SOURCE_MARKER = "Profile Number"  # present before rename


def _detect_file_type(df: pd.DataFrame) -> str:
    """Return 'hydrores', 'profiles', or 'gens' based on the file's column names.

    Detection works on both source (pre-rename) and already-renamed files.
    """
    cols = set(df.columns)
    if cols & _HYDRORES_MARKERS:
        return "hydrores"
    if _PROFILES_SOURCE_MARKER in cols:
        return "profiles"
    # Already-renamed profiles: idProfile + name + at least one numeric hourly column
    if "idProfile" in cols and "name" in cols and any(re.fullmatch(r"\d+", c) for c in cols):
        return "profiles"
    return "gens"


def _select_map(file_type: str) -> tuple[dict[str, str], list[str]]:
    if file_type == "hydrores":
        return HYDRORES_RENAME, UPLOADED_HYDRORES_COLS
    if file_type == "profiles":
        return PROFILES_RENAME, []
    return GENS_RENAME, UPLOADED_GENS_COLS


# German umlauts/sharp-s don't decompose into a base letter + accent under NFKD, so they
# need an explicit transliteration; French/Italian accented letters (é, à, ì, ç, ...) do
# decompose and are handled generically by the NFKD pass in _strip_special_chars below.
_GERMAN_TRANSLITERATION = {
    "ä": "ae", "ö": "oe", "ü": "ue", "ß": "ss",
    "Ä": "Ae", "Ö": "Oe", "Ü": "Ue",
}


def _strip_special_chars(value):
    """Transliterate German umlauts/ß and strip accents from any other character
    (covers French/Italian place names too), dropping anything left non-ASCII
    (e.g. mojibake/replacement characters from a mis-encoded source export)."""
    if not isinstance(value, str):
        return value
    for char, repl in _GERMAN_TRANSLITERATION.items():
        value = value.replace(char, repl)
    value = unicodedata.normalize("NFKD", value)
    value = "".join(c for c in value if not unicodedata.combining(c))
    return value.encode("ascii", errors="ignore").decode("ascii")


def _sanitize_special_chars(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for col in df.select_dtypes(include="object").columns:
        df[col] = df[col].map(_strip_special_chars)
    return df


def _resolve_pmin(df: pd.DataFrame, pmin_zero_ok: bool = False) -> pd.DataFrame:
    """Rename whichever Pmin source column is authoritative to 'Pmin'; drop the other.

    "Has data" means at least one non-null, non-zero value — an all-zero column doesn't
    count as data for the purpose of picking which source column is authoritative, since
    it's indistinguishable from an unused placeholder. An all-zero column is still a valid
    *value* for Pmin though (e.g. wind/PV genuinely have Pmin=0), so it's only treated as
    "no data" when deciding between two present candidates, never as a reason to fail.

    - 'Pmin' already present and neither raw candidate is -> already resolved by an
                                                     earlier run; nothing to do.
    - Neither candidate column is present at all -> raise (nothing to resolve from).
    - Both candidates have non-zero data         -> raise (ambiguous, needs manual resolution).
    - Otherwise                                  -> the one with non-zero data wins; if
                                                     neither has non-zero data, default to
                                                     'Pmin (MW)' (the common case for
                                                     non-hydro-cascade techs where Pmin=0).
                                                     Any remaining null values in the chosen
                                                     column are filled with 0 — 'Pmin' must
                                                     never be silently uploaded as NULL.
    """
    candidates = [c for c in ("Pmin (MW)", "Pmin_database (MW)") if c in df.columns]
    if not candidates:
        if "Pmin" in df.columns:
            return df
        if pmin_zero_ok:
            df = df.copy()
            df["Pmin"] = 0
            return df
        raise ValueError(
            "Neither 'Pmin (MW)' nor 'Pmin_database (MW)' found in this file — "
            "cannot resolve 'Pmin'."
        )

    def _has_data(col: str) -> bool:
        return bool(((df[col].notna()) & (df[col] != 0)).any())

    with_data = [c for c in candidates if _has_data(c)]

    if len(with_data) > 1:
        raise ValueError(
            f"Multiple Pmin source columns contain non-zero data ({with_data}) — "
            "cannot determine which one is the upload value for 'Pmin'."
        )

    pmin_col = with_data[0] if with_data else (
        "Pmin (MW)" if "Pmin (MW)" in candidates else candidates[0]
    )
    df = df.copy()
    df[pmin_col] = df[pmin_col].fillna(0)
    df = df.rename(columns={pmin_col: "Pmin"})

    for leftover_col in candidates:
        if leftover_col != pmin_col and leftover_col in df.columns:
            df = df.drop(columns=[leftover_col])

    return df


_GENS_ALLOWED_MISSING = (
    GENCONFIG_ALLOWED_NULL | GENDATA_ALLOWED_NULL | NON_DB_READABILITY_COLS | {"Pmin"}
)


def _check_gens_columns(
    df: pd.DataFrame,
    zero_fill_accepted: set[str],
) -> tuple[pd.DataFrame, set[str]]:
    """Check for missing or null required gens columns and prompt to fill with zero.

    Raises ValueError immediately for columns that are required but cannot be zero-filled.
    For zero-fill-eligible columns, prompts once per folder run (state tracked in
    zero_fill_accepted) and fills missing columns with 0 and NaN values with 0.
    Returns (updated_df, updated_zero_fill_accepted).
    """
    df_cols = set(df.columns)

    missing_required = [
        c for c in UPLOADED_GENS_COLS
        if c not in df_cols
        and c not in _GENS_ALLOWED_MISSING
        and c not in ZERO_FILL_OK_GENS_COLS
    ]
    if missing_required:
        raise ValueError(
            f"Missing required column(s) with no valid zero default: {missing_required}. "
            "These must be present in the CSV."
        )

    all_needing_zero = [
        c for c in ZERO_FILL_OK_GENS_COLS
        if c not in df_cols or df[c].isna().any()
    ]
    new_needing_zero = [c for c in all_needing_zero if c not in zero_fill_accepted]

    if new_needing_zero:
        logging.info("Missing or partially null columns that can be set to 0:")
        for c in new_needing_zero:
            status = "absent" if c not in df_cols else "has null values"
            logging.info(f"  {c} ({status})")
        answer = input("Set all of these to 0? [y/n]: ").strip().lower()
        if answer != "y":
            raise ValueError(
                f"Required columns not filled: {new_needing_zero}. "
                "Add them to the CSV or re-run and answer y."
            )
        zero_fill_accepted = zero_fill_accepted | set(new_needing_zero)

    if not all_needing_zero:
        return df, zero_fill_accepted

    df = df.copy()
    for c in all_needing_zero:
        if c not in df_cols:
            df[c] = 0
        else:
            df[c] = df[c].fillna(0)
    return df, zero_fill_accepted


def _restore_blank_headers(df: pd.DataFrame) -> pd.DataFrame:
    """Undo pandas' "Unnamed: N" placeholder for columns that were blank in the source CSV.

    hydrores.csv stores its hourly inflow values as thousands of columns with a literally
    blank header (only the first, "timeSeries", is named) — db_ops.py locates that block
    positionally via `columns.get_loc("timeSeries")` onward, so writing "Unnamed: N" back
    out would just be cosmetic noise, but restoring "" matches the original file format.
    """
    return df.rename(columns=lambda c: "" if isinstance(c, str) and re.fullmatch(r"Unnamed: \d+", c) else c)


def _autonumber_idprofile(df: pd.DataFrame) -> tuple[pd.DataFrame, bool]:
    """If 'idProfile' is missing or entirely empty, number rows 1, 2, 3, ... in order.

    Returns (df, was_autonumbered).
    """
    if "idProfile" in df.columns and df["idProfile"].notna().any():
        return df, False
    df = df.copy()
    df["idProfile"] = range(1, len(df) + 1)
    return df, True


def _assign_gen_idprofile(
    gens_df: pd.DataFrame,
    folder_path: Path,
    profiles_df: pd.DataFrame | None = None,
) -> tuple[pd.DataFrame, bool]:
    """Derive idProfile for gens rows by matching GenName to profile name in profiles.csv.

    Only runs when idProfile is absent or entirely empty. Uses profiles_df if provided
    (for preview / dry-run); otherwise reads profiles.csv from folder_path.
    Raises FileNotFoundError if profiles.csv is not found on disk.
    Raises ValueError listing every unmatched GenName so the caller fails explicitly.
    Returns (df, was_derived).
    """
    if "idProfile" in gens_df.columns and gens_df["idProfile"].notna().any():
        return gens_df, False

    if profiles_df is None:
        candidates = [
            p for p in folder_path.iterdir()
            if p.is_file() and p.suffix == ".csv"
            and _detect_file_type(pd.read_csv(p, nrows=0, low_memory=False)) == "profiles"
        ]
        if not candidates:
            raise FileNotFoundError(
                f"No profiles file found in {folder_path} — "
                "cannot derive idProfile for gens without a profiles file in the same folder."
            )
        if len(candidates) > 1:
            raise ValueError(
                f"Multiple profiles files found in {folder_path}: {[p.name for p in candidates]} — "
                "cannot determine which one to use."
            )
        profiles_df = pd.read_csv(candidates[0], low_memory=False)

    if "idProfile" not in profiles_df.columns or "name" not in profiles_df.columns:
        raise ValueError(
            "profiles.csv must have DB column names 'idProfile' and 'name' "
            "(run the rename tool on profiles.csv first)."
        )

    name_to_id: dict[str, int] = dict(
        zip(profiles_df["name"].astype(str), profiles_df["idProfile"])
    )

    gens_df = gens_df.copy()
    gen_names = gens_df["GenName"].astype(str)
    gens_df["idProfile"] = gen_names.map(name_to_id)

    unmatched = gen_names[gens_df["idProfile"].isna()].unique().tolist()
    if unmatched:
        raise ValueError(
            f"These GenNames have no matching profile name in profiles.csv: {unmatched}"
        )

    return gens_df, True


def _apply_rename_and_order(df: pd.DataFrame, file_type: str, pmin_zero_ok: bool = False) -> tuple[pd.DataFrame, list[str], list[str], list[str], list[str], bool]:
    """Rename columns and compute the final column order, without writing anything.

    Returns (renamed_df, uploaded_present, with_data, without_data, always_dropped, idprofile_autonumbered).
    """
    rename_map, uploaded_cols = _select_map(file_type)
    uploaded_set = set(uploaded_cols)

    df = df.rename(columns=rename_map)

    if file_type == "gens":
        df = _resolve_pmin(df, pmin_zero_ok=pmin_zero_ok)
        # Drop 'name' if it is just a duplicate of GenName (redundant after rename)
        if "name" in df.columns and "GenName" in df.columns and df["name"].equals(df["GenName"]):
            df = df.drop(columns=["name"])

    always_drop = ALWAYS_DROP_GENS_COLS if file_type == "gens" else []
    always_dropped = [c for c in always_drop if c in df.columns]
    df = df.drop(columns=always_dropped)

    # Auto-number idProfile only for profiles files.
    # Gens: derived from profiles.csv by the caller.  Hydrores: no idProfile at all.
    if file_type == "profiles":
        df, idprofile_autonumbered = _autonumber_idprofile(df)
    else:
        idprofile_autonumbered = False

    df = _sanitize_special_chars(df)

    current_cols = set(df.columns)
    uploaded_present = [c for c in uploaded_cols if c in current_cols]
    non_uploaded     = [c for c in df.columns if c not in uploaded_set]
    with_data        = [c for c in non_uploaded if df[c].notna().any()]
    without_data     = [c for c in non_uploaded if not df[c].notna().any()]

    return df, uploaded_present, with_data, without_data, always_dropped, idprofile_autonumbered


def preview_res_csv(base_folder: Path, folder: str, files: list[str]) -> None:
    """Print the column order that `rename_res_csv` would produce, without writing anything."""
    folder_path = base_folder / folder

    # Detect file types from column content (not filename) and process profiles first.
    file_types: dict[str, str] = {}
    for filename in files:
        src = folder_path / filename
        if src.exists():
            file_types[filename] = _detect_file_type(pd.read_csv(src, nrows=0, low_memory=False))
    ordered_files = sorted(files, key=lambda f: (0 if file_types.get(f) == "profiles" else 1, f))
    in_memory_profiles: pd.DataFrame | None = None

    for filename in ordered_files:
        src = folder_path / filename
        if not src.exists():
            logging.warning(f"[SKIP] Not found: {src}")
            continue

        df = pd.read_csv(src, low_memory=False)
        file_type = file_types.get(filename, _detect_file_type(df))
        df_renamed, uploaded_present, with_data, without_data, always_dropped, idprofile_autonumbered = _apply_rename_and_order(df, file_type)

        if file_type == "profiles":
            in_memory_profiles = df_renamed

        if file_type == "gens":
            df_cols = set(df_renamed.columns)
            missing_required = [
                c for c in UPLOADED_GENS_COLS
                if c not in df_cols
                and c not in _GENS_ALLOWED_MISSING
                and c not in ZERO_FILL_OK_GENS_COLS
            ]
            if missing_required:
                logging.warning(f"[PREVIEW] Missing required columns (no zero default): {missing_required}")
            cols_needing_zero = [
                c for c in ZERO_FILL_OK_GENS_COLS
                if c not in df_cols or df_renamed[c].isna().any()
            ]
            if cols_needing_zero:
                logging.info(f"[PREVIEW] Would prompt to fill with 0: {sorted(cols_needing_zero)}")

        idprofile_derived = False
        if file_type == "gens":
            try:
                df_renamed, idprofile_derived = _assign_gen_idprofile(
                    df_renamed, folder_path, profiles_df=in_memory_profiles
                )
                if idprofile_derived:
                    _, uploaded_cols = _select_map(file_type)
                    uploaded_present = [c for c in uploaded_cols if c in set(df_renamed.columns)]
            except (FileNotFoundError, ValueError) as exc:
                logging.warning(f"[PREVIEW] Cannot derive idProfile: {exc}")

        is_hydrores = file_type == "hydrores"

        logging.info(f"=== {folder}/{filename} ===")
        for i, col in enumerate(uploaded_present, 1):
            logging.info(f"{i:3d}. {col}")
        if uploaded_present and with_data and not is_hydrores:
            logging.info("    --- (empty separator column) ---")
        # hydrores.csv has thousands of blank-header hourly columns ("Unnamed: N") and
        # profiles.csv has numbered hourly columns ("1"…"8760") — collapse both to a
        # short preview instead of flooding the output.
        unnamed_with_data = [c for c in with_data if re.fullmatch(r"Unnamed: \d+", c)]
        all_named = [c for c in with_data if c not in set(unnamed_with_data)]
        hourly_named = [c for c in all_named if re.fullmatch(r"\d+", c)]
        named_with_data = [c for c in all_named if c not in set(hourly_named)]
        for i, col in enumerate(named_with_data, len(uploaded_present) + 1):
            logging.info(f"{i:3d}. {col}")
        if hourly_named:
            start_idx = len(uploaded_present) + len(named_with_data) + 1
            for i, col in enumerate(hourly_named[:4], start_idx):
                logging.info(f"{i:3d}. {col}")
            if len(hourly_named) > 4:
                logging.info(f"    ... plus {len(hourly_named) - 4} more hourly columns ({hourly_named[4]}...{hourly_named[-1]})")
        if unnamed_with_data:
            logging.info(f"    ... plus {len(unnamed_with_data)} blank-header columns (hourly timeSeries values)")
        logging.info(
            f"[PREVIEW] {len(uploaded_present)} db-columns, "
            f"{len(with_data)} extra data cols kept, "
            f"{len(without_data)} empty cols would be dropped: {without_data}, "
            f"{len(always_dropped)} always-dropped cols: {always_dropped}"
        )
        if idprofile_autonumbered:
            logging.info(f"[PREVIEW] 'idProfile' was entirely empty - would be auto-numbered 1..{len(df_renamed)}")
        if idprofile_derived:
            logging.info("[PREVIEW] 'idProfile' absent - would be derived from profile names via GenName match")


def _backup_folder(folder_path: Path, backup_folder: Path) -> None:
    """Snapshot every file in `folder_path` into `backup_folder`, skipping any file
    that's already backed up.

    The backup is meant to capture the pristine pre-rename state of the whole folder
    the first time it's touched. If we overwrote an existing backup copy on a later
    run, an already-renamed file could clobber the original backup, making it
    impossible to revert.
    """
    backup_folder.mkdir(parents=True, exist_ok=True)
    for item in folder_path.iterdir():
        if not item.is_file():
            continue
        dest = backup_folder / item.name
        if dest.exists():
            continue
        shutil.copy2(item, dest)


def rename_res_csv(base_folder: Path, folder: str, files: list[str]) -> None:
    """
    Rename and reorder columns for each file in `files` under `base_folder / folder`.

    Args:
        base_folder: Folder holding the data folders; the backup goes to base_folder / "_backup" / folder
        folder: Path relative to base_folder, e.g. "ror_data/rcp26"
        files:  Filenames to process, e.g. ["gens.csv", "hydrores.csv"]
    """
    folder_path = base_folder / folder

    # Snapshot the whole folder before touching anything in it, not just the file(s)
    # being renamed — see _backup_folder for why existing backup copies are kept.
    _backup_folder(folder_path, base_folder / BACKUP_FOLDER_NAME / folder)

    # Detect file types from column content (not filename) and process profiles first.
    file_types: dict[str, str] = {}
    for filename in files:
        src = folder_path / filename
        if src.exists():
            file_types[filename] = _detect_file_type(pd.read_csv(src, nrows=0, low_memory=False))
    ordered_files = sorted(files, key=lambda f: (0 if file_types.get(f) == "profiles" else 1, f))

    pmin_zero_ok = False
    zero_fill_accepted: set[str] = set()

    for filename in ordered_files:
        src = folder_path / filename
        if not src.exists():
            logging.warning(f"[SKIP] Not found: {src}")
            continue

        df = pd.read_csv(src, low_memory=False)
        file_type = file_types.get(filename, _detect_file_type(df))
        original_cols = list(df.columns)
        rename_map, _ = _select_map(file_type)

        try:
            df, uploaded_present, with_data, without_data, always_dropped, idprofile_autonumbered = _apply_rename_and_order(df, file_type, pmin_zero_ok=pmin_zero_ok)
        except ValueError as exc:
            if file_type == "gens" and "cannot resolve 'Pmin'" in str(exc):
                answer = input(f"\nNo Pmin source column found in '{folder}'. Set Pmin=0 for all generators? [y/n]: ").strip().lower()
                if answer == "y":
                    pmin_zero_ok = True
                    df, uploaded_present, with_data, without_data, always_dropped, idprofile_autonumbered = _apply_rename_and_order(df, file_type, pmin_zero_ok=pmin_zero_ok)
                else:
                    raise
            else:
                raise

        if file_type == "gens":
            df, zero_fill_accepted = _check_gens_columns(df, zero_fill_accepted)
            _, uploaded_cols = _select_map(file_type)
            uploaded_present = [c for c in uploaded_cols if c in set(df.columns)]

        idprofile_derived = False
        if file_type == "gens":
            df, idprofile_derived = _assign_gen_idprofile(df, folder_path)
            if idprofile_derived:
                _, uploaded_cols = _select_map(file_type)
                uploaded_present = [c for c in uploaded_cols if c in set(df.columns)]

        df = df[uploaded_present + with_data]
        # Skip the separator for hydrores: its hourly timeSeries values are thousands of
        # blank-header columns read positionally from "timeSeries" onward (db_ops.py) —
        # inserting a column in between would shift that block and corrupt the data.
        if uploaded_present and with_data and file_type != "hydrores":
            df.insert(len(uploaded_present), "", pd.NA)
            df.insert(len(uploaded_present) + 1, "cols right not uploaded ->", pd.NA)
        df = _restore_blank_headers(df)
        df.to_csv(src, index=False, encoding="utf-8-sig")

        renamed_count = sum(1 for old in original_cols if old in rename_map)
        unnamed_extra = [c for c in with_data if re.fullmatch(r"Unnamed: \d+", str(c))]
        hourly_named  = [c for c in with_data if re.fullmatch(r"\d+", str(c))]
        other_extra   = [c for c in with_data if c not in set(unnamed_extra) and c not in set(hourly_named)]
        extra_parts = []
        if other_extra:
            extra_parts.append(f"{len(other_extra)} extra data cols")
        if hourly_named:
            extra_parts.append(f"{len(hourly_named)} hourly cols")
        if unnamed_extra:
            extra_parts.append(f"{len(unnamed_extra)} blank-header hourly cols")
        extra_str = ", ".join(extra_parts) if extra_parts else "0 extra data cols"
        logging.info(
            f"[OK] {folder}/{filename}: "
            f"renamed {renamed_count} cols, "
            f"kept {extra_str}, "
            f"dropped {len(without_data)} empty cols, "
            f"dropped {len(always_dropped)} always-drop cols"
        )
        if idprofile_autonumbered:
            logging.info(f"[OK] {folder}/{filename}: 'idProfile' was entirely empty - auto-numbered 1..{len(df)}")
        if idprofile_derived:
            logging.info(f"[OK] {folder}/{filename}: 'idProfile' absent - derived from profile names via GenName match")
