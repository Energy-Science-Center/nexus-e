"""
EU-wide curtailment postprocessing.

For countries that already have a processed monthly output file (CH, DE, AT, FR, IT),
read the existing CSV.
For any new country without a processed file, derive monthly values from the
raw CurtailmentPerGen_hourly_ALL_LP.xlsx using Data_buses.csv-based country filtering.

Output (monthly values in TWh, annual values in TWh):
  eu_national_curtailment_monthly.csv  — columns: Country, Year, Month, [plot groups]
  eu_national_curtailment_annual.csv   — columns: Country, Year, [plot groups]
"""
import pandas as pd

from .Generation import group_n_rename, filter_by_country_and_format


def _monthly_from_all_file(df_all: pd.DataFrame | None, country: str):
    """
    Extract monthly curtailment (TWh) for one country from the ALL curtailment file.
    Returns None if df_all is None, or if no data is found for this country.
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

    # Convert MWh → TWh
    df_country = df_country / 1e6

    df_country["date"] = pd.date_range(start="1/1/2018", periods=len(df_country), freq='H')
    df_m = df_country.resample("M", on="date").sum()
    df_m = df_m.reset_index(drop=True)
    df_m.index = range(1, 1 + len(df_m))
    df_m.index.name = "Month"

    df_m = group_n_rename(df_m, index_name="Month")
    return df_m
