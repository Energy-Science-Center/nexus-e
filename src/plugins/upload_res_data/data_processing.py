import pandas as pd
import numpy as np
import json
import logging
import unicodedata
from . import column_map

_HYDRO_CASCADE_COLS = ['WASTA', 'QT', 'QP', 'idResUp', 'idResLow', 'idCasc', 'HydroCHAgg', 'HydroCHCasc']

_PATHWAY_YEARS = {2030, 2040, 2050}

def _assert_new_format(df: pd.DataFrame, required_col: str, rename_map: dict[str, str]) -> None:
    """Raise a clear error if df uses old column names (keys of rename_map) instead of new ones."""
    old_cols = [c for c in df.columns if c in rename_map]
    if old_cols:
        mapping_hint = ", ".join(f"'{k}' -> '{rename_map[k]}'" for k in old_cols)
        raise ValueError(
            f"CSV is in the old format (found: {old_cols}). "
            f"Run: python -m src.plugins.upload_res_data.rename_all_csv_files path/to/rename.toml"
            f" (see rename_csv_example.toml)"
            f" (renames: {mapping_hint})."
        )
    if required_col not in df.columns:
        raise ValueError(
            f"CSV is missing required column '{required_col}'. "
            f"Found columns: {list(df.columns[:10])}..."
        )

def prepare_data_profiles(raw_profiles_df: pd.DataFrame) -> pd.DataFrame:
    """
    Identifies hourly columns, formats timeSeries data, and returns a profiledata DataFrame.
    """
    _assert_new_format(raw_profiles_df, required_col='idProfile', rename_map=column_map.PROFILES_RENAME)
    # --------------------------------------------------------------------------------------------------------------------------------------------
    # Identify hourly columns - exclude metadata columns and find numeric column names
    metadata_columns = ['idProfile', 'name', 'Country', 'year', 'type', 'resolution', 'unit']
    is_numeric_name = pd.to_numeric(pd.Series(raw_profiles_df.columns), errors='coerce').notna().to_numpy()
    is_metadata = raw_profiles_df.columns.isin(metadata_columns)
    hourly_values = raw_profiles_df.columns[is_numeric_name & ~is_metadata]

    # Round the whole hourly-values matrix at once instead of cell-by-cell
    hourly_data = np.round(raw_profiles_df[hourly_values].to_numpy(dtype=float), 4)

    # Rows have a variable number of valid hours, so NaN-dropping stays per-row;
    # serialize directly to JSON text here since that's the format the DB column stores.
    timeseries_json = [json.dumps(row[~np.isnan(row)].tolist()) for row in hourly_data]

    # colNames of table for sql: colNames = {'idProfile','name','year','type','resolution','unit','timeSeries'};
    profiles_df = raw_profiles_df[['idProfile', 'name', 'year', 'type', 'resolution', 'unit']].copy()
    profiles_df['timeSeries'] = timeseries_json

    return profiles_df

def select_wind_categories(df: pd.DataFrame, wind_categories: str, name_col: str) -> pd.DataFrame:
    """Select wind data categories based on the scenario settings.
    Explanation of categories:
    capacity factor = cf
    cat1: cf >= 0.3
    cat2: 0.25 <= cf < 0.3
    cat3: 0.2 <= cf < 0.25
    cat4: 0.15 <= cf < 0.2
    cat5: cf < 0.15"""
    
    mapping = {
        'cat:(1-5)': ['cat1', 'cat2', 'cat3', 'cat4', 'cat5'],
        'cat:(1-4)': ['cat1', 'cat2', 'cat3', 'cat4'],
        'cat:(1-3)': ['cat1', 'cat2', 'cat3'],
        'cat:(1-2)': ['cat1', 'cat2'],
        'cat:(1-1)': ['cat1'],
    }
    
    if wind_categories not in mapping:
        logging.warning(f"Unknown wind data scenario '{wind_categories}', no filtering applied \n"
                        f"Possible options are: {list(mapping.keys())}")
        return df

    allowed_categories = mapping[wind_categories]

    # Extract the category token (e.g., 'cat1') from the name column
    cats = df[name_col].astype(str).str.extract(r'(cat[1-5])', expand=False)

    # Keep only rows whose extracted category is allowed
    mask = cats.isin(allowed_categories)
    filtered_df = df.loc[mask].reset_index(drop=True)
    return filtered_df

def merge_duplicate_generators(df: pd.DataFrame, tech_type: str, pmax_col: str = "Pmax") -> pd.DataFrame:
    """Check for duplicate generator entries (same name + start_year) and merge them by summing Pmax"""

    id_col = 'GenName'
    duplicate_mask = df.duplicated(subset=[id_col, 'StartYr'], keep=False)

    if not duplicate_mask.any():
        logging.debug(f"[{tech_type}] No duplicate generators found")
        return df

    duplicates_df = df[duplicate_mask].copy()
    unique_df = df[~duplicate_mask].copy()

    # Group duplicates by id_col and start_year
    agg_dict = {col: 'first' for col in duplicates_df.columns}
    agg_dict[pmax_col] = 'sum'

    merged_df = duplicates_df.groupby([id_col, 'StartYr'], as_index=False).agg(agg_dict)
    merge_count = len(merged_df)
    
    # Combine unique and merged rows
    result_df = pd.concat([unique_df, merged_df], ignore_index=True)
    logging.debug(f"[{tech_type}] Merged {merge_count} duplicate generator groups, reduced from {len(df)} to {len(result_df)} entries")
    return result_df


def remove_special_chars(text: str) -> str:
    """Remove special characters from a string, keeping only ASCII characters. Reason:
    When exporting to csv, some special characters (e.g., umlauts) can cause issues with encoding, 
    if utf-8-sig is not used.
    This function normalizes the string to NFKD form and encodes it to ASCII, ignoring non-ASCII characters."""
    if not text:
        return text
    return unicodedata.normalize('NFKD', text).encode('ascii', 'ignore').decode('ascii')


def process_ror_data(gens_df_raw: pd.DataFrame, profiles_df_raw: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    gens_df = gens_df_raw.copy()
    gens_df['GenName'] = gens_df['GenName'].apply(remove_special_chars)
    profiles_df_raw = profiles_df_raw.copy()
    profiles_df_raw['name'] = profiles_df_raw['name'].apply(remove_special_chars)
    logging.info(f"CSV loaded: {len(gens_df)} generators, {len(profiles_df_raw)} profiles")

    # Filter out cascade gens (HydroCHCasc=1) - they are uploaded via __upload_hydro_storage
    if 'HydroCHCasc' in gens_df.columns:
        cascade_mask = gens_df['HydroCHCasc'] == 1
        cascade_count = int(cascade_mask.sum())
        if cascade_count > 0:
            logging.info(f"[RoR] Excluding {cascade_count}/{len(gens_df)} cascade generators (HydroCHCasc=1)")
            gens_df = gens_df[~cascade_mask].reset_index(drop=True)

    # Filter profiles to only those referenced by remaining gens (excluding cascade gen profiles)
    if 'idProfile' in gens_df.columns and 'idProfile' in profiles_df_raw.columns:
        profiles_df_raw = profiles_df_raw[
            profiles_df_raw['idProfile'].isin(gens_df['idProfile'].dropna())
        ].reset_index(drop=True)

    # Null out all hydro cascade columns - not applicable to RoR gendata
    present_hydro_cols = [col for col in _HYDRO_CASCADE_COLS if col in gens_df.columns]
    if present_hydro_cols:
        gens_df[present_hydro_cols] = None
        logging.debug(f"[RoR] Set {present_hydro_cols} to NULL in gens DataFrame")

    gens_df = merge_duplicate_generators(gens_df, tech_type="RoR")

    gens_df = gens_df.dropna(subset=["idProfile"])
    profiles_df = prepare_data_profiles(profiles_df_raw)
    return gens_df, profiles_df


def process_hydro_cascade(
    gens_df_raw: pd.DataFrame,
    profiles_df_raw: pd.DataFrame,
    aggregate_hydro: bool,) -> tuple[pd.DataFrame, pd.DataFrame]:
    
    
    # Filter out gens with EndYr < 2018 as they are not part of any available genconfiguration
    nan_end_year = gens_df_raw['EndYr'].isna()
    if nan_end_year.any():
        logging.warning(f"[Hydro Cascade] Dropping {nan_end_year.sum()} generators with NaN EndYr")
    gens_df = gens_df_raw[gens_df_raw['EndYr'] >= 2018].copy()
    gens_df['GenName'] = gens_df['GenName'].apply(remove_special_chars)
    profiles_df_raw = profiles_df_raw.copy()
    profiles_df_raw['name'] = profiles_df_raw['name'].apply(remove_special_chars)
    logging.info(f"CSV loaded: {len(gens_df)} generators, {len(profiles_df_raw)} profiles")

    # Filter generators by HydroCHAgg or HydroCHCasc based on aggregate_hydro setting
    if aggregate_hydro:
        if 'HydroCHAgg' in gens_df.columns:
            gens_df = gens_df[gens_df['HydroCHAgg'] == 1].reset_index(drop=True)
            logging.info(f"Filtered by HydroCHAgg=1: {len(gens_df)} generators retained")
        else:
            logging.warning("Column 'HydroCHAgg' not found in gens_df, skipping filter")
    else:
        if 'HydroCHCasc' in gens_df.columns:
            gens_df = gens_df[gens_df['HydroCHCasc'] == 1].reset_index(drop=True)
            logging.info(f"Filtered by HydroCHCasc=1: {len(gens_df)} generators retained")
        else:
            logging.warning("Column 'HydroCHCasc' not found in gens_df, skipping filter")

    # Filter profiles to only those referenced by remaining gens
    if 'idProfile' in gens_df.columns and 'idProfile' in profiles_df_raw.columns:
        remaining_profile_ids = gens_df['idProfile'].dropna()
        profiles_df_raw = profiles_df_raw[
            profiles_df_raw['idProfile'].isin(remaining_profile_ids)
        ].reset_index(drop=True)
        shared = ", ".join(str(int(i)) for i in sorted(remaining_profile_ids.unique())) if not remaining_profile_ids.empty else "none"
        logging.debug(
            f"After {'aggregate (HydroCHAgg=1)' if aggregate_hydro else 'cascade/detailed (HydroCHCasc=1)'} filter: "
            f"{len(profiles_df_raw)} profiles retained "
            f"(all {len(gens_df)} cascade gens share profile(s): {shared})"
        )

    # In aggregate mode: null out hydro cascade columns (not applicable to aggregate gendata)
    if aggregate_hydro:
        present_hydro_cols = [col for col in _HYDRO_CASCADE_COLS if col in gens_df.columns]
        # We need to set these columns to None to avoid issues with the database schema, as they are not relevant for aggregated hydro data.
        gens_df[present_hydro_cols] = None

    gens_df = merge_duplicate_generators(gens_df, tech_type="HydroStorage")
    profiles_df = prepare_data_profiles(profiles_df_raw)
    return gens_df, profiles_df


def _is_pathway_data(gens_df: pd.DataFrame) -> bool:
    if 'StartYr' not in gens_df.columns or 'EndYr' not in gens_df.columns:
        return False
    min_start = gens_df['StartYr'].dropna().astype(int).min()
    max_end   = gens_df['EndYr'].dropna().astype(int).max()
    return min_start <= 2030 and max_end >= 2050


_CD_MARKER = r'_Cd\d+'
_CANDIDATE_SUFFIX_TECHS = {"WindOn", "PV-roof", "PV-agri", "PV-open", "PV-alpine"}


def assert_candidates_have_cd_suffix(gens_df: pd.DataFrame, tech_type: str) -> None:
    """Raise if a candidate unit (CandidateUnit == 1) is missing the _Cd marker in GenName.

    Applies only to Wind/PV techs (see _CANDIDATE_SUFFIX_TECHS): CentIv and
    FuncNexuse_Database_UpdateInvestments.m locate investable units by this marker, and a
    missing marker has previously gone undetected through a full upload and CentIv run.
    """
    if tech_type not in _CANDIDATE_SUFFIX_TECHS or 'CandidateUnit' not in gens_df.columns:
        return
    is_candidate = gens_df['CandidateUnit'] == 1
    has_cd = gens_df['GenName'].str.contains(_CD_MARKER, regex=True, na=False)
    missing = gens_df.loc[is_candidate & ~has_cd, 'GenName']
    if not missing.empty:
        raise ValueError(
            f"[{tech_type}] {len(missing)} candidate unit(s) are missing the _Cd suffix in "
            f"GenName: "
            f"{sorted(missing.dropna().unique())[:10]}"
        )


def add_cd_suffixes(
    gens_df: pd.DataFrame,
    profiles_df: pd.DataFrame,
    tech_type: str,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Insert _Cd1 into GenName and profile name of Wind/PV candidates (CandidateUnit == 1) that lack a _Cd<digits> marker.

    Names that already carry the marker stay unchanged, so the function can run repeatedly.
    """
    if tech_type not in _CANDIDATE_SUFFIX_TECHS or 'CandidateUnit' not in gens_df.columns:
        return gens_df, profiles_df

    is_candidate = gens_df['CandidateUnit'] == 1
    unmarked = ~gens_df['GenName'].str.contains(_CD_MARKER, regex=True, na=False)
    to_rename = gens_df.loc[is_candidate & unmarked, 'GenName'].dropna().unique()
    if len(to_rename) == 0:
        return gens_df, profiles_df
    logging.info(f"[{tech_type}] Adding _Cd1 to GenName of {len(to_rename)} candidate units")

    def _insert_cd(orig: str) -> str:
        # Format: CH_RES_<TECH>_<NODE_ID> → CH_RES_<TECH>_Cd1_<NODE_ID>
        parts = orig.split('_', 3)
        if len(parts) == 4:
            return f"{parts[0]}_{parts[1]}_{parts[2]}_Cd1_{parts[3]}"
        return f"{orig}_Cd1"  # fallback for unexpected format

    gen_name_mapping = {orig: _insert_cd(orig) for orig in to_rename}
    gens_df = gens_df.copy()
    rename_rows = is_candidate & unmarked
    gens_df.loc[rename_rows, 'GenName'] = gens_df.loc[rename_rows, 'GenName'].map(gen_name_mapping)

    profiles_df = profiles_df.copy()
    profiles_df['name'] = profiles_df['name'].map(gen_name_mapping).fillna(profiles_df['name'])

    logging.info(f"[{tech_type}] Renamed {len(gen_name_mapping)} GenNames and matching profile names")
    return gens_df, profiles_df


def _expand_to_pathway_years(
    gens_df: pd.DataFrame,
) -> pd.DataFrame:
    """Replicate single-year gens to all pathway years when CSV has only one start_year.

    If the CSV already contains multi-year pathway data (_is_pathway_data returns True),
    returns unchanged. Otherwise creates one copy per pathway year so that
    _collapse_pathway_rows and _resolve_config_years produce one Gendata row and one
    GenConfiguration entry per pathway year, all sharing the same profile.
    """
    if _is_pathway_data(gens_df):
        return gens_df

    copies = []
    for yr in sorted(_PATHWAY_YEARS):
        copy = gens_df.copy()
        copy['StartYr'] = yr
        copies.append(copy)
    return pd.concat(copies, ignore_index=True)


def _collapse_pathway_rows(
    gens_df: pd.DataFrame,
    end_year_col: str,
) -> pd.DataFrame:
    """
    For pathway data, keep all generator rows separate (one per pathway year).
    Caps each row's EndYr so it covers exactly one pathway config year,
    preventing duplicate GenConfiguration entries in _resolve_config_years.
    For non-pathway data, preserves StartYr and EndYr from CSV as-is.
    """
    if not _is_pathway_data(gens_df):
        return gens_df

    gens_df = gens_df.copy()
    sorted_pathway_years = sorted(_PATHWAY_YEARS)
    for i, yr in enumerate(sorted_pathway_years):
        mask = gens_df['StartYr'].astype(int) == yr
        next_yr = sorted_pathway_years[i + 1] if i + 1 < len(sorted_pathway_years) else None
        gens_df.loc[mask, end_year_col] = (next_yr - 1) if next_yr is not None else 2100

    return gens_df


def prepare_pathway_data(
    gens_df: pd.DataFrame,
    profiles_df: pd.DataFrame,
    tech_type: str,
    end_year_col: str = "EndYr",
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Prepares generators and profiles for pathway runs.

    All techs: expand single-year data to one row per pathway year (2030 / 2040 / 2050)
    and cap each row's EndYr so it covers exactly one pathway config year.
    Wind / PV candidate units (CandidateUnit == 1) additionally get a _Cd1 suffix on
    GenName and profile name to mark them as candidates.

    Generators and profiles stay linked through idProfile; the config-year expansion
    itself happens in _resolve_config_years inside insert_genconfiguration.
    """
    # Expand single-year data to all pathway years before collapsing
    gens_df = _expand_to_pathway_years(gens_df)
    # Collapse BEFORE suffixing — groupby('GenName') needs original names
    gens_df = _collapse_pathway_rows(gens_df, end_year_col)

    gens_df, profiles_df = add_cd_suffixes(gens_df, profiles_df, tech_type)

    return gens_df, profiles_df