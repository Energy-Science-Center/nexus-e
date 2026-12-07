"""
EU-wide demand postprocessing.

Queries the load_profiles DB table for all countries found in Data_buses.csv.
The get_profiles_flex() function from demand.py already works for any country code
as long as BusName entries in load_profiles start with that country code.

Output:
  eu_demand_monthly.csv  — columns: Country, Year, Month, idProfile, idProfile_eMobility,
                                     idProfile_eHeatPump, idProfile_eHydrogen
  eu_demand_annual.csv   — columns: Country, Year, idProfile, idProfile_eMobility,
                                     idProfile_eHeatPump, idProfile_eHydrogen
"""
import pandas as pd

from .demand import DatabaseSchema, get_profiles_flex, get_profiles


_DEMAND_VALUE_COLUMNS = [
    "idProfile", "idProfile_eMobility", "idProfile_eHeatPump", "idProfile_eHydrogen",
]


class _DemandMonthlyRow(pd.DataFrame):
    """DataFrame with forced pre-defined columns for one Country-Year-Month demand record."""
    _custom_columns: list[str] = ["Country", "Year", "Month"] + _DEMAND_VALUE_COLUMNS

    def __init__(self, *args, **kwargs):
        kwargs["columns"] = self._custom_columns
        super().__init__(*args, **kwargs)


class _DemandAnnualRow(pd.DataFrame):
    """DataFrame with forced pre-defined columns for one Country-Year demand record."""
    _custom_columns: list[str] = ["Country", "Year"] + _DEMAND_VALUE_COLUMNS

    def __init__(self, *args, **kwargs):
        kwargs["columns"] = self._custom_columns
        super().__init__(*args, **kwargs)
