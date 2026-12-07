"""
Module: step07_wind_node_nc_to_nexuse
Author: Jara Späte

Description:
Step 7 of the wind processing pipeline. Reads every .nc file in node_nc.nc_folder and
writes gens.csv and profiles.csv for Nexus-e into one subfolder per file. Each start year in
`years` gets one gens row per node and CF bin; its end year comes from `end_years`. Investment
and fixed O&M costs are annualized from the tables in update_inv_costs/cost_data (scenario,
technology and size from the [costs] section).
The CSVs keep the template column names; upload_res_data's rename tool converts them to the
database names before the upload.

Invoked by WindDataProcessor._run_node_nc_to_nexus() when run_node_nc_to_nexus = true.
"""
import logging
import os
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

from src.plugins.wind_processing.common.wind_constants import (
    HOURS_PER_YEAR,
    NODE_NC_PREFIX,
    TURBINE_FOLDER_NAME,
)
from src.plugins.wind_processing.common.wind_step_logging import configure_step_logging

COST_DATA_DIR = Path(__file__).parents[2] / "update_inv_costs" / "cost_data"

def _read_cost_data(cost_data_dir: Path) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, dict]:
    """Return investment costs, annualisation parameters, FOM costs and currency rates."""
    inv_cost_path = cost_data_dir / "investment_costs.csv"
    annualization_path = cost_data_dir / "annualization_parameters.csv"
    fom_cost_path = cost_data_dir / "FOM_costs.csv"
    conversion_path = cost_data_dir / "currency_conversion.csv"

    df_investment_costs = pd.read_csv(inv_cost_path)
    df_annualization = pd.read_csv(annualization_path)
    df_fom_costs = pd.read_csv(fom_cost_path)
    df_conversion = pd.read_csv(conversion_path)

    currency_conversion = {
        (row["From"], row["To"]): row["ConversionFactor"]
        for _, row in df_conversion.iterrows()
    }
    return df_investment_costs, df_annualization, df_fom_costs, currency_conversion


def _calculate_annualized_costs(
    df_investment_costs: pd.DataFrame,
    df_annualization: pd.DataFrame,
    currency_conversion: dict[tuple[str, str], float],
) -> pd.DataFrame:
    """Return the investment costs in EUR with their annualised value.

    Raises ValueError if a technology has no WACC or lifetime, or if CHF costs exist
    without a CHF to EUR rate.
    """
    df_costs = df_investment_costs.merge(df_annualization, on="Technology", how="left")

    missing_params = df_costs["WACC"].isna() | df_costs["Lifetime"].isna()
    if missing_params.any():
        missing_techs = df_costs.loc[missing_params, "Technology"].unique()
        raise ValueError(
            f"No WACC or lifetime in annualization_parameters.csv for: {', '.join(missing_techs)}"
        )

    chf_mask = df_costs["Unit"].str.contains("CHF", na=False)
    if chf_mask.any() and ("CHF", "EUR") not in currency_conversion:
        raise ValueError("No CHF to EUR rate in currency_conversion.csv")
    df_costs["Investment_cost_EUR"] = df_costs["Investment_cost"].copy()
    if chf_mask.any():
        df_costs.loc[chf_mask, "Investment_cost_EUR"] *= currency_conversion[("CHF", "EUR")]

    wacc = df_costs["WACC"]
    lifetime = df_costs["Lifetime"]
    df_costs["annualization_factor"] = (
        wacc * (1 + wacc) ** lifetime / ((1 + wacc) ** lifetime - 1)
    )
    df_costs["annualized_cost"] = df_costs["Investment_cost_EUR"] * df_costs["annualization_factor"]
    df_costs["Size"] = df_costs["Size"].fillna("")
    df_costs = df_costs.dropna(subset=["Year", "Investment_cost"])
    return df_costs


def _build_year_config_from_cost_data(
    cost_data_dir: Path,
    technology: str,
    scenario: str,
    size: str,
    years: tuple[int, ...],
) -> dict:
    """Return per start year the investment and FOM cost columns of the gens in EUR/MW/yr.

    Raises ValueError if a year has no investment cost row for technology, scenario and size.
    """
    df_investment_costs, df_annualization, df_fom_costs, currency_conversion = (
        _read_cost_data(cost_data_dir)
    )

    df_investment_costs = df_investment_costs[
        (df_investment_costs["Technology"] == technology)
        & (df_investment_costs["Variant"] == scenario)
    ].copy()

    if df_investment_costs.empty:
        raise ValueError(
            f"No investment cost data for technology={technology}, scenario={scenario}."
        )

    df_costs = _calculate_annualized_costs(
        df_investment_costs, df_annualization, currency_conversion
    )

    df_fom_costs = df_fom_costs.copy()
    df_fom_costs["percentage_per_investmentCost"] = df_fom_costs[
        "percentage_per_investmentCost"
    ].fillna(0)
    df_fom_costs["annualized_costs [EUR/kW/Year]"] = df_fom_costs[
        "annualized_costs [EUR/kW/Year]"
    ].fillna(0)

    year_config: dict[int, dict] = {}

    for year in years:
        year_rows = df_costs[df_costs["Year"] == year]
        if size:
            year_rows = year_rows[year_rows["Size"] == size]

        if year_rows.empty:
            raise ValueError(
                f"No cost data for technology={technology}, year={year}, size='{size}'."
            )
        if len(year_rows) > 1:
            logging.warning(
                "Multiple cost rows for technology=%s, year=%s; using first.",
                technology, year,
            )

        row = year_rows.iloc[0]
        annualized_cost_eur_mw = float(row["annualized_cost"] * 1000)
        raw_cost_eur_mw = float(row["Investment_cost_EUR"] * 1000)

        fom_row = df_fom_costs[
            (df_fom_costs["Technology"] == technology) & (df_fom_costs["Year"] == year)
        ]
        if fom_row.empty:
            fom_cost = 0.0
        else:
            fom_row = fom_row.iloc[0]
            percentage = float(fom_row["percentage_per_investmentCost"])
            annualized_fom = float(fom_row["annualized_costs [EUR/kW/Year]"])
            if annualized_fom > 0:
                fom_cost = annualized_fom * 1000
            elif percentage > 0:
                fom_cost = raw_cost_eur_mw * (percentage / 100)
            else:
                fom_cost = 0.0

        year_config[year] = {
            "Fixed O&M Costs (Euro/MW/yr)": fom_cost,
            "Investment Cost (Euro/MWel/yr)": annualized_cost_eur_mw,
        }

    return year_config


def _parse_years(years_value: list[int] | str | int) -> list[int]:
    if isinstance(years_value, (list, tuple)):
        return [int(y) for y in years_value]
    if isinstance(years_value, str):
        return [int(y.strip()) for y in years_value.split(",") if y.strip()]
    return [int(years_value)]


def _build_year_pairs(years: list[int], end_years: dict[str, int]) -> list[tuple[int, int]]:
    """Return (start year, end year) per start year; end_years is keyed by the start year as text."""
    missing = [year for year in years if str(year) not in end_years]
    if missing:
        raise ValueError(f"No end year in end_years for start years: {missing}")
    return [(int(year), int(end_years[str(year)])) for year in sorted(set(years))]


def _find_nc_files(directory: str) -> list[Path]:
    dir_path = Path(directory)
    if not dir_path.exists():
        raise FileNotFoundError(f"NC folder not found: {directory}")
    nc_files = sorted(dir_path.glob("*.nc"))
    logging.info(f"Found {len(nc_files)} .nc files in {directory}")
    return nc_files


def extract_template_values(df_gens_template: pd.DataFrame) -> tuple[dict, list[str]]:
    """Return the values the gens copy from the template row, and the column order of gens.csv."""
    if df_gens_template.empty:
        raise ValueError("gensTemplate sheet is empty.")
    if len(df_gens_template) > 1:
        logging.warning("gensTemplate has multiple rows; using the first row only.")

    template_row = df_gens_template.iloc[0]

    exclude_cols = {
        "GenNum",
        "name",
        "Gen_ID",
        "AfemNodeNum",
        "NodeCode",
        "NodeName",
        "NodeId",
        "Canton",
        "CantonCode",
        "start_year",
        "end_year (50yrNucl)",
        "P_gen_max in 2015 (MW)",
        "idProfile",
        "Fixed O&M Costs (Euro/MW/yr)",
        "Investment Cost (Euro/MWel/yr)",
        "IC lookup",
        "turbine_type",
    }
    template_cols = set(df_gens_template.columns) - exclude_cols
    template_values = {}
    for col in template_cols:
        value = template_row.get(col)
        template_values[col] = value if pd.notna(value) else None

    # "IC lookup" is never uploaded (upload_res_data drops it), so gens.csv leaves it out.
    cols_order = [col for col in df_gens_template.columns if col != "IC lookup"]
    if "turbine_type" not in cols_order:
        cols_order = cols_order + ["turbine_type"]

    return template_values, cols_order


def build_node_info_lookup(df_gens: pd.DataFrame) -> dict:
    """Return per NodeId the node columns (AfemNodeNum, NodeCode, ...) of the node codes table."""
    key_cols = ["AfemNodeNum", "NodeCode", "NodeName", "NodeId", "Canton", "CantonCode"]
    lookup = {}
    grouped = df_gens.dropna(subset=["NodeId"]).groupby("NodeId")
    for node_id, group in grouped:
        sample = group.iloc[0]
        lookup[node_id] = {col: sample[col] for col in key_cols}
    return lookup


def generate_new_profiles_from_nc(
    ds: xr.Dataset,
    starting_id: int,
    year: int,
) -> tuple[pd.DataFrame, int]:
    """Return one profile row per node and CF bin with capacity, and the next free profile number.

    Each row holds the hourly generation in MWh (CF profile times capacity); bin 0 becomes cat5.
    Raises ValueError if the dataset lacks P or hourly_profile, or a profile is not 8760 hours long.
    """
    if "P" not in ds or "hourly_profile" not in ds:
        raise ValueError("Dataset missing required variables: P, hourly_profile")

    nodes = ds["node"].values
    bins = ds["bin"].values

    new_profiles = []
    profile_number = starting_id

    for node in nodes:
        for bin_idx in bins:
            P = float(ds["P"].sel(node=node, bin=bin_idx).values)
            profile = ds["hourly_profile"].sel(node=node, bin=bin_idx).values

            if np.isnan(P) or P <= 0:
                continue
            if profile is None or np.all(np.isnan(profile)) or np.all(profile == 0):
                continue
            if len(profile) != HOURS_PER_YEAR:
                raise ValueError(
                    f"Profile for node={node}, bin={bin_idx} has length {len(profile)}"
                )

            scaled_profile = profile * P
            cat = len(bins) - int(bin_idx)  # bin 0 = worst (cat5), bin 4 = best (cat1)

            name = f"CH_RES_Wind_Cd1_cat{cat}_{node}"

            out_row = {
                "Profile Number": profile_number,
                "Name": name,
                "Country": "CH",
                "year": year,
                "type": "WindGen",
                "resolution": 1,
                "unit": "MWh",
                "node": node,
                "P": P,
                "turbine_type": TURBINE_FOLDER_NAME,
            }
            out_row.update({i + 1: v for i, v in enumerate(scaled_profile)})
            out_row.update(
                {
                    "": "",
                    "SUM": np.nansum(scaled_profile),
                    "MAX": np.nanmax(scaled_profile),
                    "MIN": np.nanmin(scaled_profile),
                    "AVG": np.nanmean(scaled_profile),
                    "Std Dev": np.nanstd(scaled_profile),
                }
            )
            new_profiles.append(out_row)
            profile_number += 1

    df_profiles = pd.DataFrame(new_profiles)
    if not df_profiles.empty:
        df_profiles = df_profiles.sort_values(["Profile Number"]).reset_index(drop=True)

    return df_profiles, starting_id + len(df_profiles)


def generate_new_gens_rows(
    df_profiles: pd.DataFrame,
    node_info_lookup: dict,
    template_values: dict,
    starting_gen_num: int,
    year_config: dict,
    year_pairs: list[tuple[int, int]],
) -> tuple[pd.DataFrame, int]:
    """Return one gens row per profile and start year, and the last GenNum used.

    GenNum counts on from starting_gen_num, the last number used by the previous batch
    (0 for the first one).
    """
    new_rows = []
    current_id = starting_gen_num + 1

    for _, row in df_profiles.iterrows():
        node_id = row["node"]
        if node_id not in node_info_lookup:
            logging.warning(f"Node {node_id} not found in node lookup; skipping.")
            continue

        turbine_type = row.get("turbine_type", "")

        for start_year, end_year in year_pairs:
            gen_num = current_id
            current_id += 1

            year_cfg = year_config[start_year]
            gen_row = {
                "GenNum": gen_num,
                "name": row["Name"],
                "Gen_ID": row["Name"],
                "AfemNodeNum": node_info_lookup[node_id]["AfemNodeNum"],
                "NodeCode": node_info_lookup[node_id]["NodeCode"],
                "NodeName": node_info_lookup[node_id]["NodeName"],
                "NodeId": node_id,
                "Canton": node_info_lookup[node_id]["Canton"],
                "CantonCode": node_info_lookup[node_id]["CantonCode"],
                "start_year": start_year,
                "end_year (50yrNucl)": end_year,
                "P_gen_max in 2015 (MW)": row["P"],
                "idProfile": row["Profile Number"],
                "Fixed O&M Costs (Euro/MW/yr)": year_cfg["Fixed O&M Costs (Euro/MW/yr)"],
                "Investment Cost (Euro/MWel/yr)": year_cfg["Investment Cost (Euro/MWel/yr)"],
                "turbine_type": turbine_type,
                **template_values,
            }
            new_rows.append(gen_row)

    return pd.DataFrame(new_rows), current_id - 1


def _write_nexuse_csvs_for_nc(
    nc_path: Path,
    config: dict,
    nexus_csv_dir: str,
    node_info_lookup: dict,
    template_values: dict,
    year_config: dict,
    year_pairs: list[tuple[int, int]],
    cols_order: list[str],
) -> None:
    """Process one .nc file and write gens.csv and profiles.csv to a subfolder."""
    nc_name = nc_path.stem.removeprefix(NODE_NC_PREFIX)

    nc_output_dir = os.path.join(nexus_csv_dir, nc_name)
    os.makedirs(nc_output_dir, exist_ok=True)

    logging.info(f"\n{'='*60}")
    logging.info(f"Processing: {nc_path.name}")
    logging.info(f"  Output folder: {nc_output_dir}")

    profile_start_id = 1
    gen_start_id = 0
    all_profiles = []
    all_gens = []

    for year in _parse_years(config["years"]):
        logging.info("Loading node.nc for year %s...", year)
        ds = xr.open_dataset(nc_path, decode_timedelta=False)

        logging.info("Generating profiles for year %s...", year)
        df_profiles, profile_start_id = generate_new_profiles_from_nc(
            ds,
            starting_id=profile_start_id,
            year=year,
        )

        logging.info("Generating gens for year %s...", year)
        df_gens, gen_start_id = generate_new_gens_rows(
            df_profiles,
            node_info_lookup,
            template_values,
            gen_start_id,
            year_config,
            year_pairs=[pair for pair in year_pairs if pair[0] == year],
        )
        all_profiles.append(df_profiles)
        all_gens.append(df_gens)

    profiles_path = os.path.join(nc_output_dir, "profiles.csv")
    gens_path = os.path.join(nc_output_dir, "gens.csv")

    logging.info("Writing %s", profiles_path)
    df_profiles_out = pd.concat(all_profiles, ignore_index=True).drop(
        columns=["node", "P", "turbine_type"], errors="ignore"
    )
    df_profiles_out.to_csv(profiles_path, index=False, encoding="utf-8-sig", chunksize=100000)

    logging.info("Writing %s", gens_path)
    gens_df = pd.concat(all_gens, ignore_index=True)
    final_cols = [c for c in cols_order if c in gens_df.columns]
    extra = [c for c in gens_df.columns if c not in cols_order and c not in ("node", "P")]
    gens_out = gens_df[final_cols + extra]
    gens_out.to_csv(gens_path, index=False, encoding="utf-8-sig")

    logging.info(f"Done processing: {nc_path.name}")


def _read_templates(templates_cfg: dict) -> tuple[dict, pd.DataFrame]:
    """Return the node lookup (from the node codes Excel) and the gens template table."""
    template_file_node_codes = templates_cfg["template_file_node_codes"]
    template_file_gensTemplate = templates_cfg["template_file_gensTemplate"]
    if not Path(template_file_node_codes).exists():
        raise FileNotFoundError(f"Template file not found: {template_file_node_codes}")
    if not Path(template_file_gensTemplate).exists():
        raise FileNotFoundError(f"Template file not found: {template_file_gensTemplate}")

    logging.info("Loading templates...")
    df_node_codes = pd.read_excel(template_file_node_codes, sheet_name="Sheet1")
    df_gens_template = pd.read_csv(template_file_gensTemplate, delimiter=";")
    return build_node_info_lookup(df_node_codes), df_gens_template


def _build_cost_years(config: dict) -> tuple[list[tuple[int, int]], dict]:
    """Return the (start year, end year) pairs and the cost columns of the gens per start year."""
    costs_cfg = config["costs"]
    year_pairs = _build_year_pairs(_parse_years(config["years"]), config["end_years"])
    year_config = _build_year_config_from_cost_data(
        COST_DATA_DIR,
        technology=costs_cfg["technology"],
        scenario=costs_cfg["scenario"],
        size=costs_cfg["size"],
        years=tuple({year for year, _ in year_pairs}),
    )
    return year_pairs, year_config


def main(config: dict) -> None:
    """Run step 7 with the given config dict."""
    configure_step_logging(config["processing"]["log_level"])

    nc_folder = config["node_nc"]["nc_folder"]
    nc_files = _find_nc_files(nc_folder)
    if not nc_files:
        raise ValueError(f"No .nc files found in: {nc_folder}")

    nexus_csv_dir = config["output"]["nexus_csv_dir"]
    os.makedirs(nexus_csv_dir, exist_ok=True)

    node_info_lookup, df_gens_template = _read_templates(config["templates"])
    year_pairs, year_config = _build_cost_years(config)

    template_values, cols_order = extract_template_values(df_gens_template)

    logging.info(f"Processing {len(nc_files)} .nc files...")
    for idx, nc_path in enumerate(nc_files, 1):
        logging.info(f"\n[{idx}/{len(nc_files)}]")
        _write_nexuse_csvs_for_nc(
            nc_path,
            config,
            nexus_csv_dir,
            node_info_lookup,
            template_values,
            year_config,
            year_pairs,
            cols_order,
        )

    logging.info(f"\nAll done! Processed {len(nc_files)} .nc files.")
