"""
EU-wide generation postprocessing.

For countries that already have processed output files (all existing countries including CH with
its special DistIv path), read the existing monthly CSVs.
For countries with a per-country raw CSV (GenerationPerGenType_hourly_{country}_LP.csv), use that.
For remaining countries, fall back to GenerationConsumptionPerGen_hourly_ALL_LP.xlsx filtered by country.

Battery-TSO and Pump-Open carry both positive (generation) and negative (consumption) values.
They are split into separate columns before grouping:
  Battery-TSO  → positive values → "Battery-TSO"      → PlotGroup "Battery"
  Battery-TSO  → negative values → "Battery-TSO (Load)" → PlotGroup "Battery (Load)"
  Pump-Open    → positive values → "Pump-Open"         → PlotGroup "Pump"
  Pump-Open    → negative values → "Pump-Open (Load)"  → PlotGroup "Pump (Load)"

Output (monthly values in TWh, annual values in TWh):
  eu_national_generation_monthly.csv  — columns: Country, Year, Month, [plot groups]
  eu_national_generation_annual.csv   — columns: Country, Year, [plot groups]
"""
import os

import pandas as pd

from .Generation import group_n_rename, filter_by_country_and_format


# Technologies whose columns may carry both positive (generation) and negative (consumption) values.
# Key   = column name as it appears after grouping by technology
# Value = (positive-column-name, negative-column-name) used by group_n_rename / Generator_List
_BIDIRECTIONAL_TECHS = {
    "Battery-TSO": ("Battery-TSO", "Battery-TSO (Load)"),
    "Pump-Open":   ("Pump-Open",   "Pump-Open (Load)"),
}


def _split_bidirectional_columns(df: pd.DataFrame) -> pd.DataFrame:
    """
    For Battery-TSO and Pump-Open:
      - positive hourly values are kept in the original column  (generation)
      - negative hourly values become a new '(Load)' column with absolute values (consumption)
    The original column is clipped to >= 0 after the split.
    Must be called before group_n_rename so the '(Load)' column names are joinable.
    """
    df = df.copy()
    for tech, (pos_col, neg_col) in _BIDIRECTIONAL_TECHS.items():
        if tech in df.columns:
            df[neg_col] = df[tech].clip(upper=0)
            df[pos_col] = df[tech].clip(lower=0)
    return df


def _monthly_from_raw(centiv_dir: str, country: str) -> pd.DataFrame | None:
    """
    Read GenerationPerGenType_hourly_{country}_LP.csv, group by plot group,
    and return a monthly TWh DataFrame with index name 'Month' (1-12).
    Returns None if the file does not exist.
    """
    filepath = os.path.join(centiv_dir, f"GenerationPerGenType_hourly_{country}_LP.csv")
    if not os.path.exists(filepath):
        return None

    df = pd.read_csv(filepath, low_memory=False)
    # Row 0 is a metadata row (country codes); drop it and reset index
    df = df.drop([0]).reset_index(drop=True)
    # Drop unnamed index column if present
    unnamed = [c for c in df.columns if str(c).startswith("Unnamed")]
    if unnamed:
        df = df.drop(columns=unnamed)
    for col in df.columns:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    # Convert MWh → TWh (divide by 1e6)
    df = df / 1e6

    df = _split_bidirectional_columns(df)
    df_grouped = group_n_rename(df, index_name="Hour")

    df_grouped["date"] = pd.date_range(start="1/1/2018", periods=len(df_grouped), freq='H')
    df_m = df_grouped.resample("M", on="date").sum()
    df_m = df_m.reset_index(drop=True)
    df_m.index = range(1, 1 + len(df_m))
    df_m.index.name = "Month"
    return df_m


def _monthly_from_all_file(df_all, country: str):
    """
    Extract monthly generation (TWh) for one country from the ALL generation file.
    Returns None if no data is found for this country.
    """
    if df_all is None:
        return None
    df_country = filter_by_country_and_format(df_all.copy(), country)
    if df_country is None or df_country.empty:
        return None

    try:
        df_country = df_country.astype(float)
    except ValueError:
        for col in df_country.columns:
            df_country[col] = pd.to_numeric(df_country[col], errors="coerce")

    df_country = _split_bidirectional_columns(df_country)

    # Convert MWh → TWh
    df_country = df_country / 1e6

    df_country["date"] = pd.date_range(start="1/1/2018", periods=len(df_country), freq='H')
    df_m = df_country.resample("M", on="date").sum()
    df_m = df_m.reset_index(drop=True)
    df_m.index = range(1, 1 + len(df_m))
    df_m.index.name = "Month"

    df_m = group_n_rename(df_m, index_name="Month")
    return df_m
