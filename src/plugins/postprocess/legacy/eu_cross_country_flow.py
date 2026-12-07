"""
EU-wide cross-country flow postprocessing.

Country topology (which countries border which) is derived dynamically from the
getBranchData DB result: all unique cross-border line pairs (Ind_CrossBord == 1) are used.
This avoids any hardcoded country lists and automatically includes new countries
as long as the DB lineconfiguration table contains their border lines.

Output (monthly values in GWh, annual values in GWh):
  eu_cross_country_flows_monthly.csv
      columns: FromCountry, ToCountry, Year, Month, Exports_GWh, Imports_GWh
  eu_cross_country_flows_annual.csv
      columns: FromCountry, ToCountry, Year, Exports_GWh, Imports_GWh
"""
import pandas as pd


class _MonthlyFlowRow(pd.DataFrame):
    """DataFrame with forced pre-defined columns for one FromCountry-ToCountry-Year monthly flow record."""
    _custom_columns: list[str] = [
        "FromCountry", "ToCountry", "Year", "Month", "Exports_GWh", "Imports_GWh",
    ]

    def __init__(self, *args, **kwargs):
        kwargs["columns"] = self._custom_columns
        super().__init__(*args, **kwargs)


class _AnnualFlowRow(pd.DataFrame):
    """DataFrame with forced pre-defined columns for one FromCountry-ToCountry-Year annual flow record."""
    _custom_columns: list[str] = [
        "FromCountry", "ToCountry", "Year", "Exports_GWh", "Imports_GWh",
    ]

    def __init__(self, *args, **kwargs):
        kwargs["columns"] = self._custom_columns
        super().__init__(*args, **kwargs)


def _get_cross_border_pairs(branch_data: pd.DataFrame) -> list[tuple[str, str]]:
    """
    Return a sorted, deduplicated list of (from_country, to_country) pairs
    for all cross-border lines in branch_data.
    Each pair appears only once (lower code first alphabetically).
    """
    cross = branch_data[branch_data["Ind_CrossBord"] == 1].copy()
    pairs: set[tuple[str, str]] = set()
    for _, row in cross.iterrows():
        a, b = row["FromCountry"], row["ToCountry"]
        if pd.notna(a) and pd.notna(b) and a != b:
            pairs.add((min(a, b), max(a, b)))
    return sorted(pairs)
