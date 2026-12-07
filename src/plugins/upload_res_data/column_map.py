"""
Column name mapping: original CSV names -> DB column names.

Units are documented in rename_columns_readme.md — not embedded in column names.

Only columns that differ from their DB column name appear in the rename dicts.
Columns already correctly named (e.g. "idProfile", "HedgeRatio", "WASTA", "idResUp",
"idResLow", "idCasc", "HydroCHAgg", "HydroCHCasc") are omitted.

Pmin is NOT in this dict — it is handled separately in rename_csv_columns.py
because the source column depends on the data folder (see that module for details).

Use rename_csv_columns.py to apply this mapping to data files.
"""

# ---------------------------------------------------------------------------
# gens.csv rename map
# ---------------------------------------------------------------------------
NON_DB_READABILITY_COLS: set[str] = {
    "GenNum", "AfemNodeNum", "BusName", "Country", "Canton", "CantonCode",
}

ZERO_FILL_OK_GENS_COLS: set[str] = {
    # GenConfiguration — numeric costs / reactive power
    "CandidateUnit",
    "Qmax", "Qmin",
    "VOM_Cost", "FOM_Cost", "InvCost", "InvCost_E", "InvCost_Charge",
    "StartCost", "TotVarCost",
    # Gendata — ramp rates, timing, forecast errors, emissions
    "CO2Rate",
    "RU", "RD", "RU_start", "RD_shutd",
    "UT", "DT",
    "Pini", "Tini",
    "meanErrorForecast24h", "sigmaErrorForecast24h",
}


GENS_RENAME: dict[str, str] = {
    # --- Gendata columns ---
    "Gen_ID":                                           "GenName",
    "UnitType":                                         "GenType",
    "SubType":                                          "Technology",
    "UnitType_2":                                       "UnitType",
    "NodeCode":                                         "SwissgridNodeCode",
    "NodeId":                                           "BusName",
    
    "Candidate Unit":                                   "CandidateUnit",
    "start_year":                                       "StartYr",
    "end_year (50yrNucl)":                              "EndYr",
    "P_gen_max in 2015 (MW)":                           "Pmax",
    "Emax Jared":                                       "Emax",
    "Emin":                                             "Emin",
    "E_ini (fraction)":                                 "E_ini",
    "Qmax":                                             "Qmax",
    "Qmin":                                             "Qmin",
    "eta_dis (fraction)":                               "eta_dis",
    "eta_ch (fraction)":                                "eta_ch",
    "Ramp Rate Up (MW/hr)":                             "RU",
    "Ramp Rate Down (MW/hr)":                           "RD",
    "Ramp Rate Up StartUp (MW/hr)":                     "RU_start",
    "Ramp Rate Down ShutDown (MW/hr)":                  "RD_shutd",
    "Min Up Time (hr)":                                 "UT",
    "Min Down Time (hr)":                               "DT",
    "Initial Pgen at T0 (MW)":                          "Pini",
    "Initial Up/Down Time at T0 (hr)":                  "Tini",
    "Lifetime (yr)":                                    "Lifetime",
    # Hydro cascade columns (previously renamed at runtime in data_processing.py)

    # --- GenConfiguration columns ---


    "Status":                                           "status",
    "non Fuel VOM (Euro/MWh)":                          "VOM_Cost",
    "Fixed O&M Costs (Euro/MW/yr)":                     "FOM_Cost",
    "Investment Cost (Euro/MWel/yr)":                   "InvCost",
    "Investment Cost for Energy (Euro/MWh-el/yr)":      "InvCost_E",
    "Investment Cost for Charging (Euro/MWe/yr)":       "InvCost_Charge",
    "StartUp Cost (Euro/MW/start)":                     "StartCost",
    "2018 Total Variable Cost (Euro/MWh-el)":           "TotVarCost",

    "Fuel Type":                                        "FuelType",
    "CO2 Price Indicator":                              "CO2Type",
    "Efficiency/HeatRate (MWh elec / MWh heat)":        "GenEffic",
    "CO2 Emission Rate (ton CO2 / MWh elec)":           "CO2Rate",
    "Mean Error Forecast 24h":                          "meanErrorForecast24h",
    "Sigma Error Forecast 24 hr":                       "sigmaErrorForecast24h",
    "WASTANum":                                         "WASTA",
    "WASTANumber":                                      "WASTA",
    "Qturbine (m3/s)":                                  "QT",
    "Qpump (m3/s)":                                     "QP",
    "idRes_up":                                         "idResUp",
    "idRes_low":                                        "idResLow",
    "cascade_id":                                       "idCasc",
    "HydroAggCH":                                       "HydroCHAgg",
    "HydroDetailCH":                                    "HydroCHCasc",
}

# Ordered list of DB gens columns, grouped thematically, that determines the
# CSV column order after rename. Most of these are uploaded to MySQL (see rename_columns_readme.md);
# a few identity/location columns (GenNum, AfemNodeNum, NodeName, BusName, Country,
# Canton, CantonCode) are not part of the DB schema but are kept up front for readability.
# After rename, the CSV is reordered so these come first, then any remaining
# non-empty columns. Empty-only columns are dropped.
# "Pmin" is always present after the rename tool resolves it (see rename_csv_columns.py).
UPLOADED_GENS_COLS: list[str] = [
    # Identity / location
    "GenNum", "GenName", "GenType", "Technology", "UnitType",
    "AfemNodeNum", "SwissgridNodeCode", "BusName", "Country", "Canton", "CantonCode",
    "StartYr", "EndYr", "CandidateUnit", "status","idProfile",
    # Capacity / energy
    "Pmax", "Pmin", "Emax", "Emin", "E_ini", "eta_dis", "eta_ch",
    # Operational / ramp / timing
    "RU", "RD", "RU_start", "RD_shutd", "UT", "DT", "Pini", "Tini", "Qmax", "Qmin",
    # Costs / lifetime
    "VOM_Cost", "FOM_Cost", "InvCost", "InvCost_E", "InvCost_Charge",
    "StartCost", "TotVarCost", "Lifetime",
    # Forecast error / status / fuel & emissions
    "meanErrorForecast24h", "sigmaErrorForecast24h", "HedgeRatio", 
    "FuelType", "CO2Type", "GenEffic", "CO2Rate",
    # Hydro cascade
    "WASTA", "QT", "QP", "idResUp", "idResLow", "idCasc", "HydroCHAgg", "HydroCHCasc",
]


# Source columns dropped unconditionally from gens.csv, regardless of whether they
# contain data. These are legacy/intermediate columns superseded by DB column names
# (e.g. yearly cost projections superseded by TotVarCost) or no longer used.
ALWAYS_DROP_GENS_COLS: list[str] = [
    "Indicator Generator in both 2025 & 2017",
    "Indicator Generator is REMOVED sometime after 2017",
    "Indicator Generator is ADDED sometime after 2017",
    "2015 AFEM VarCost at Pmax (Euro/MWh)",
    "2020 AFEM VarCost at Pmax (Euro/MWh)",
    "Want Fuel Cost (Euro/MWhe)",
    "2018 Fuel Price (Euro/MWh ht)",
    "2020 Fuel Price (Euro/MWh ht)",
    "2030 Fuel Price (Euro/MWh ht)",
    "2040 Fuel Price (Euro/MWh ht)",
    "2050 Fuel Price (Euro/MWh ht)",
    "2015 CO2 price (Euro/tonne)",
    "2020 CO2 price (Euro/tonne)",
    "2030 CO2 price (Euro/tonne)",
    "2040 CO2 price (Euro/tonne)",
    "2050 CO2 price (Euro/tonne)",
    "2018 Fuel Cost (Euro/MWh el)",
    "2020 Fuel Cost (Euro/MWh el)",
    "2030 Fuel Cost (Euro/MWh el)",
    "2040 Fuel Cost (Euro/MWh el)",
    "2050 Fuel Cost (Euro/MWh el)",
    "2018 CO2 cost (Euro/MWh el)",
    "2020 CO2 cost (Euro/MWh el)",
    "2030 CO2 cost (Euro/MWh el)",
    "2040 CO2 cost (Euro/MWh el)",
    "2050 CO2 cost (Euro/MWh el)",
    "2020 Total Variable Cost (Euro/MWh-el)",
    "2030 Total Variable Cost (Euro/MWh-el)",
    "2040 Total Variable Cost (Euro/MWh-el)",
    "2050 Total Variable Cost (Euro/MWh-el)",
    "2018 HedgeRatio",
    "2020 HedgeRatio",
    "2030 HedgeRatio",
    "2040 HedgeRatio",
    "2050 HedgeRatio",
    "CO2 Capture Rate (ton CO2 / MWh elec)",
    "VOM lookup",
    "IC lookup",
    "NodeName"
]

# ---------------------------------------------------------------------------
# hydrores.csv rename map
# ---------------------------------------------------------------------------
HYDRORES_RENAME: dict[str, str] = {
    "stor_max (1000 m3)":   "stor_max",
    "profile_unit":         "prof_unit",
}

UPLOADED_HYDRORES_COLS: list[str] = [
    "resid", "resname", "stor_max", "elevation_m",
    "year", "cascade_id", "prof_unit", "timeSeries",
]

# ---------------------------------------------------------------------------
# profiles.csv rename map
# ---------------------------------------------------------------------------
PROFILES_RENAME: dict[str, str] = {
    "Profile Number": "idProfile",
    "Name":           "name",
}
