"""Return on investment (ROI) of the new Swiss RES units built by CentIv.

For every Swiss candidate unit of a RES technology (rooftop PV, alpine PV, wind, ...) that
CentIv built, this script computes

    ROI = annual market revenue / annualised cost

    annual market revenue = sum over hours of  generation [MWh] x nodal price at the unit's bus [EUR/MWh]
    annualised cost       = (InvCost + FOM_Cost) [EUR/MW/yr] x built capacity [MW] + VOM_Cost [EUR/MWh] x generation
    (also written separately: InvestmentCost_EUR = InvCost x capacity, FixedOMCost_EUR = FOM_Cost x capacity)

ROI > 1 means the unit pays for itself on the market, ROI < 1 means it does not.
In runs with a RES target, CentIv also reports the RES premium (the dual of the target,
RESpremiumPrice_CH.csv). ROI_with_premium adds premium x potential generation to the revenue:
CentIv's target counts the potential PV/wind generation (PowerProductionRES x capacity), i.e. also the
curtailed energy, so the premium is earned on generation + curtailment.

Two price sources are written, so the webviewer can compare them:

    "1st stage"  InvestmentRun_<year>/NodalConstraint_dual.csv - nodal prices of the investment stage.
                 CentIv works in per-unit power there, so the dual is divided by baseMVA = 100.
                 Single-Swiss-node runs write NodalConstraint_one_CH_dual.csv instead (already EUR/MWh).
                 These are the prices the investment decision was based on.
    "2nd stage"  CentIv_<year>/ElPrice_hourly_CH.csv - nodal prices of the market (operation) stage.

Generation (2nd stage), built capacity and costs are the same for both sources, so any ROI difference
comes from the prices only. The 1st-stage dual is written when CentIv's export_raw_model_details
is on (the default); without it only the 2nd-stage rows are written.

All inputs come from the run folder itself (costs and buses from mappings/Data_generators.csv,
i.e. exactly what CentIv used), so no database connection is needed.

Output (one table per simulated year, picked up by moveToMysql.py and the webviewer), relative to the
simulation results folder:
    postprocess/national_generation_and_capacity/roi_perunit_c_ch_<year>.csv
"""
import logging
import os
from pathlib import Path

import numpy as np
import pandas as pd

from ..results_context import get_years_simulated_by_centiv

POSTPROCESS_OUTPUT_DIRECTORY = os.path.join("postprocess", "national_generation_and_capacity")

BASE_MVA = 100.0
# A mean price outside this range means a unit problem in the price file. Stop instead of rescaling.
PLAUSIBLE_MEAN_PRICE = (5.0, 500.0)
# Units smaller than this are numerical noise of the solver, not an investment.
MIN_CAPACITY_MW = 0.01

# CentIv technology -> webviewer technology name (as in the webviewer's technology_plotconfig.xlsx)
RES_TECHNOLOGIES = {
    "PV-roof": "PV Roof",
    "PV-alpine": "PV Alpine",
    "PV-open": "PV OpenField",
    "PV-agri": "PV Agri",
    "PV-highway": "PV Highway",
    "PV-facade": "PV Facade",
    "WindOn": "Wind Onshore",
    "WindOff": "Wind Offshore",
}

OUTPUT_COLUMNS = [
    "Year", "GenName", "Technology", "BusName", "PriceSource",
    "Capacity_MW", "Production_MWh", "Curtailment_MWh", "FullLoadHours",
    "AnnualisedCost_EUR", "InvestmentCost_EUR", "FixedOMCost_EUR", "Revenue_EUR", "RevenuePremium_EUR",
    "CapturePrice_EUR_per_MWh", "LCOE_EUR_per_MWh", "RESPremium_EUR_per_MWh",
    "ROI", "ROI_with_premium",
]


def _find(folder, *names):
    """First existing file among names in folder, or None."""
    for name in names:
        path = os.path.join(folder, name)
        if os.path.isfile(path):
            return path
    return None


def _check_price(prices, label):
    mean_price = float(np.nanmean(prices))
    low, high = PLAUSIBLE_MEAN_PRICE
    if not low <= mean_price <= high:
        raise ValueError(
            f"Mean {label} price is {mean_price:.3f}, outside {low}-{high} EUR/MWh. "
            "Check the unit of the price file."
        )
    logging.info(f"ROI: {label} prices, CH mean {mean_price:.1f} EUR/MWh")


def read_generation_per_unit(centiv_dir, gen_names,
                             file_stem="GenerationConsumptionPerGenGenNames_hourly_ALL_LP"):
    """Hourly generation [MWh] of the given units: DataFrame (hours x GenName).

    file_stem="CurtailmentPerGen_hourly_ALL_LP" gives the hourly curtailment in the same layout.
    GenerationConsumptionPerGenGenNames_hourly_ALL_LP has three label rows
    (country, technology, unit name) followed by the hourly values. Depending on the CentIv
    version it is a .csv (with or without a pandas index column/header row) or an .xlsx.
    """
    path = _find(centiv_dir, f"{file_stem}.csv", f"{file_stem}.xlsx")
    if path is None:
        raise FileNotFoundError(f"No {file_stem} in {centiv_dir}")

    if path.endswith(".csv"):
        # The file can be large (thousands of units x 8760 h): read the label rows first,
        # then only the needed columns, directly as numbers.
        with open(path) as file:
            has_index = file.read(1) == ","
        skip = 1 if has_index else 0  # pandas header row "<empty>,0,1,2,..."
        labels = pd.read_csv(path, header=None, skiprows=skip, nrows=3, dtype=str)
        names = labels.iloc[2]
        keep = names[names.isin(set(gen_names))]
        if has_index:
            keep = keep[keep.index > 0]  # first column is the pandas index
        data = pd.read_csv(path, header=None, skiprows=skip + 3, usecols=list(keep.index), dtype=float)
        data = data[list(keep.index)].fillna(0.0)
    else:
        raw = pd.read_excel(path, header=None)
        if pd.isna(raw.iat[0, 0]):
            # pandas index column and numeric header row
            raw = raw.iloc[1:, 1:]
        raw = raw.reset_index(drop=True)
        raw.columns = range(raw.shape[1])
        names = raw.iloc[2].astype(str)
        keep = names[names.isin(set(gen_names))]
        data = raw.loc[3:, keep.index].apply(pd.to_numeric, errors="coerce").fillna(0.0)
    data.columns = keep.values
    # The same unit may appear twice (e.g. split columns); add them up.
    return data.T.groupby(level=0).sum().T.reset_index(drop=True)


def read_second_stage_prices(centiv_dir, swiss_bus_ids):
    """{bus id: hourly prices [EUR/MWh]} of the market stage, or None if the file is missing.

    Single-Swiss-node runs (single_electric_node) write one column "CH00": that price holds for all Swiss buses.
    """
    path = _find(centiv_dir, "ElPrice_hourly_CH.csv", "ElPrice_hourly_CH.xlsx")
    if path is None:
        logging.warning(f"ROI: no ElPrice_hourly_CH in {centiv_dir}, skipping 2nd-stage prices")
        return None
    df = pd.read_csv(path, low_memory=False) if path.endswith(".csv") else pd.read_excel(path)
    df = df[[c for c in df.columns if not str(c).startswith("Unnamed")]]
    df = df.apply(pd.to_numeric, errors="coerce")
    _check_price(df.to_numpy(dtype=float), "2nd stage")
    if list(df.columns) == ["CH00"]:
        prices = df["CH00"].to_numpy(dtype=float)
        return {bus: prices for bus in swiss_bus_ids}
    return {int(c): df[c].to_numpy(dtype=float) for c in df.columns}


def read_first_stage_prices(investment_dir, swiss_bus_ids):
    """{bus id: hourly prices [EUR/MWh]} of the investment stage, or None if not exported."""
    one_ch = _find(investment_dir, "NodalConstraint_one_CH_dual.csv")
    nodal = _find(investment_dir, "NodalConstraint_dual.csv")
    if one_ch is not None:
        # Single Swiss node: one price for all Swiss buses, already in EUR/MWh.
        df = pd.read_csv(one_ch)
        df = df.sort_values(df.columns[0])
        prices = pd.to_numeric(df["value"], errors="coerce").to_numpy(dtype=float)
        _check_price(prices, "1st stage")
        return {bus: prices for bus in swiss_bus_ids}
    if nodal is None:
        logging.warning(
            f"ROI: no NodalConstraint_dual.csv in {investment_dir} (CentIv export_raw_model_details off?), "
            "skipping 1st-stage prices"
        )
        return None
    df = pd.read_csv(nodal)
    bus_col, time_col = df.columns[0], df.columns[1]
    df = df[df[bus_col].isin(swiss_bus_ids)]
    # CentIv works in per-unit power: dual [EUR per p.u.-hour] / baseMVA -> EUR/MWh
    wide = df.pivot(index=time_col, columns=bus_col, values="value").sort_index() / BASE_MVA
    _check_price(wide.to_numpy(dtype=float), "1st stage")
    return {int(bus): wide[bus].to_numpy(dtype=float) for bus in wide.columns}


def read_res_premium(centiv_dir):
    """RES premium [EUR/MWh] (dual of the RES target); 0 if the run has no target."""
    path = _find(centiv_dir, "RESpremiumPrice_CH.csv", "RESpremiumPrice_CH.xlsx")
    if path is None:
        return 0.0
    df = pd.read_csv(path) if path.endswith(".csv") else pd.read_excel(path)
    df = df[[c for c in df.columns if not str(c).startswith("Unnamed")]]  # pandas index column of the xlsx
    if df.empty:
        return 0.0
    values = pd.to_numeric(df.iloc[:, 0], errors="coerce").dropna()
    return float(values.iloc[0]) if len(values) else 0.0


def read_built_capacity(centiv_dir):
    """{GenName: built capacity [MW]} of the new units (NewUnits.xlsx)."""
    path = _find(centiv_dir, "NewUnits.xlsx", "NewUnits.csv")
    if path is None:
        raise FileNotFoundError(f"No NewUnits.xlsx in {centiv_dir}")
    new_units = pd.read_excel(path) if path.endswith(".xlsx") else pd.read_csv(path)
    return new_units.groupby("GenName")["Pmax"].sum().to_dict()


def compute_roi(year, centiv_dir, investment_dir):
    """Per-unit ROI table of one simulated year (see OUTPUT_COLUMNS)."""
    generators = pd.read_csv(os.path.join(centiv_dir, "mappings", "Data_generators.csv"), index_col=0)
    candidates = generators[
        (generators["Country"] == "CH")
        & (generators["CandidateUnit"] == 1)
        & generators["Technology"].isin(RES_TECHNOLOGIES)
    ].drop_duplicates("GenName").set_index("GenName")

    built = read_built_capacity(centiv_dir)
    candidates["Capacity_MW"] = candidates.index.map(built).fillna(0.0)
    candidates = candidates[candidates["Capacity_MW"] >= MIN_CAPACITY_MW]
    if candidates.empty:
        logging.info(f"ROI {year}: no Swiss RES units were built")
        return pd.DataFrame(columns=OUTPUT_COLUMNS)

    generation = read_generation_per_unit(centiv_dir, candidates.index)
    try:
        curtailment = read_generation_per_unit(centiv_dir, candidates.index, "CurtailmentPerGen_hourly_ALL_LP")
    except FileNotFoundError:
        logging.warning(f"ROI {year}: no CurtailmentPerGen_hourly_ALL_LP, RES premium on generation only")
        curtailment = pd.DataFrame(index=generation.index)
    n_hours = len(generation)

    swiss_buses = generators.loc[generators["Country"] == "CH", "idIntBus"].unique()
    price_sources = {
        "1st stage": read_first_stage_prices(investment_dir, swiss_buses),
        "2nd stage": read_second_stage_prices(centiv_dir, swiss_buses),
    }
    premium = read_res_premium(centiv_dir)

    rows = []
    for source, nodal_prices in price_sources.items():
        if nodal_prices is None:
            continue
        lengths = {len(p) for p in nodal_prices.values()}
        if lengths != {n_hours}:
            # e.g. a 1st stage on representative days against a full-year 2nd stage
            logging.warning(
                f"ROI {year}: {source} prices have {sorted(lengths)} time steps but generation has {n_hours}; "
                f"skipping {source}"
            )
            continue
        for gen_name, unit in candidates.iterrows():
            if gen_name not in generation.columns:
                logging.warning(f"ROI {year}: no generation found for {gen_name}")
                continue
            bus = int(unit["idIntBus"])
            if bus not in nodal_prices:
                logging.warning(f"ROI {year}: no {source} price for bus {bus} of {gen_name}")
                continue
            hourly_generation = generation[gen_name].to_numpy(dtype=float)
            production = hourly_generation.sum()
            capacity = unit["Capacity_MW"]
            investment_cost = unit["InvCost"] * capacity  # annualised investment (annuity)
            fixed_om_cost = unit["FOM_Cost"] * capacity
            cost = investment_cost + fixed_om_cost + unit["VOM_Cost"] * production
            revenue = float(np.dot(hourly_generation, nodal_prices[bus]))
            curtailed = float(curtailment[gen_name].clip(lower=0).sum()) if gen_name in curtailment else 0.0
            # The RES target counts potential generation, so the premium is also paid on curtailed energy.
            revenue_premium = premium * (production + curtailed)
            rows.append({
                "Year": year,
                "GenName": gen_name,
                "Technology": RES_TECHNOLOGIES[unit["Technology"]],
                "BusName": unit["BusName"],
                "PriceSource": source,
                "Capacity_MW": capacity,
                "Production_MWh": production,
                "Curtailment_MWh": curtailed,
                "FullLoadHours": production / capacity,
                "AnnualisedCost_EUR": cost,
                "InvestmentCost_EUR": investment_cost,
                "FixedOMCost_EUR": fixed_om_cost,
                "Revenue_EUR": revenue,
                "RevenuePremium_EUR": revenue_premium,
                "CapturePrice_EUR_per_MWh": revenue / production if production > 0 else np.nan,
                "LCOE_EUR_per_MWh": cost / production if production > 0 else np.nan,
                "RESPremium_EUR_per_MWh": premium,
                "ROI": revenue / cost if cost > 0 else np.nan,
                "ROI_with_premium": (revenue + revenue_premium) / cost if cost > 0 else np.nan,
            })
    return pd.DataFrame(rows, columns=OUTPUT_COLUMNS)


def main():
    """Write the ROI table of every simulated year. Runs in the simulation results folder, like the other
    legacy postprocess scripts."""
    os.makedirs(POSTPROCESS_OUTPUT_DIRECTORY, exist_ok=True)
    for year in get_years_simulated_by_centiv(Path()):
        roi = compute_roi(
            year,
            centiv_dir=f"CentIv_{year}",
            investment_dir=f"InvestmentRun_{year}",
        )
        output_file = os.path.join(POSTPROCESS_OUTPUT_DIRECTORY, f"roi_perunit_c_ch_{year}.csv")
        roi.to_csv(output_file, index=False)
        logging.info(f"ROI {year}: {roi['GenName'].nunique()} units, written to {output_file}")
