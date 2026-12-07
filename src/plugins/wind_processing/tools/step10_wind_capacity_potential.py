"""
Module: step10_wind_capacity_potential
Author: Jara Späte

Description:
Step 10 of the wind processing. Reads all turbine_placement_*.geojson files of a folder, assigns
each turbine to a canton via a spatial join with a KANTONSGEBIET shapefile and to a CF category
(wind_cf.get_cf_category of the cf_placement column), and writes one CSV with the potential wind
capacity per (mask, category, canton, municipality), the input of the municipality and canton plots.
The potential is the sum of the capacity_mw column of the turbines.

Output CSV schema:
  mask | category | canton | municipality | turbine_count | potential_mw

Invoked by WindDataProcessor._run_capacity_potential() when run_capacity_potential = true.
"""

import logging
from pathlib import Path

import geopandas as gpd
import pandas as pd

from src.plugins.wind_processing.common.wind_cf import get_cf_category
from src.plugins.wind_processing.common.wind_constants import TURBINE_PLACEMENT_PREFIX
from src.plugins.wind_processing.common.wind_step_logging import configure_step_logging

logger = logging.getLogger(__name__)

CF_COLUMN = "cf_placement"
CAPACITY_COLUMN = "capacity_mw"


def _read_geojsons(geojson_folder: str) -> gpd.GeoDataFrame:
    """Return the turbines of all placement GeoJSONs in the folder, each with its mask.

    A GeoJSON without a mask column gets its file name without the prefix as mask.
    Raises FileNotFoundError if the folder holds no placement GeoJSON.
    """
    folder = Path(geojson_folder)
    pattern = f"{TURBINE_PLACEMENT_PREFIX}*.geojson"
    files = sorted(folder.glob(pattern))
    if not files:
        raise FileNotFoundError(f"No {pattern} files found in: {folder}")
    gdfs = []
    for f in files:
        gdf = gpd.read_file(f)
        if "mask" not in gdf.columns:
            gdf["mask"] = f.stem.removeprefix(TURBINE_PLACEMENT_PREFIX)
        gdfs.append(gdf)
        logger.info("Loaded %d turbines from %s", len(gdf), f.name)
    combined = pd.concat(gdfs, ignore_index=True)
    logger.info("Total turbines across all masks: %d", len(combined))
    return combined


def _read_cantons(cantons_path: str) -> gpd.GeoDataFrame:
    gdf = gpd.read_file(cantons_path)
    if "NAME" not in gdf.columns:
        raise ValueError(
            f"Canton shapefile missing 'NAME' column. Found: {gdf.columns.tolist()}"
        )
    return gdf[["NAME", "geometry"]].rename(columns={"NAME": "canton"})


def _municipality_cantons(municipalities_path: str, cantons_gdf: gpd.GeoDataFrame) -> pd.DataFrame:
    """Return the canton of each municipality in municipalities_path.

    Joins the municipality polygons to the canton polygon containing them (same shapefile
    step 5 uses to assign each turbine its municipality), so the result merges onto the
    turbines by name without a second geometric join. A municipality outside every canton
    polygon gets canton = NaN.
    """
    gdf = gpd.read_file(municipalities_path)
    if "NAME" not in gdf.columns:
        raise ValueError(
            f"Municipality shapefile missing 'NAME' column. Found: {gdf.columns.tolist()}"
        )
    gdf = gdf[["NAME", "geometry"]].to_crs(cantons_gdf.crs)
    joined = gpd.sjoin(gdf, cantons_gdf, how="left", predicate="within")
    return joined.rename(columns={"NAME": "municipality"})[["municipality", "canton"]]


def write_capacity_potential(
    geojson_folder: str,
    cantons_path: str,
    municipalities_path: str,
    capacity_potential_dir: str,
) -> str:
    """Write wind_capacity_potential.csv: turbines and capacity per mask, CF category, municipality.

    Args:
        geojson_folder: Folder containing turbine_placement_*.geojson files (step 5 output).
        cantons_path: Path to the swissBOUNDARIES3D KANTONSGEBIET shapefile.
        municipalities_path: Path to the municipality shapefile step 5 used to assign each
            turbine's `municipality` column; used here to look up each municipality's canton.
        capacity_potential_dir: Folder to write wind_capacity_potential.csv.

    Returns:
        Path of the written CSV.

    Raises:
        ValueError: If the GeoJSONs have no cf_placement or capacity_mw column.
    """
    logger.info("Loading turbine GeoJSONs from: %s", geojson_folder)
    gdf = _read_geojsons(geojson_folder)
    for column in (CF_COLUMN, CAPACITY_COLUMN):
        if column not in gdf.columns:
            raise ValueError(
                f"Column '{column}' not in the turbine GeoJSONs. Found: {gdf.columns.tolist()}"
            )

    logger.info("Loading canton shapefile from: %s", cantons_path)
    cantons_gdf = _read_cantons(cantons_path)

    logger.info("Assigning cantons via the municipality boundaries from: %s", municipalities_path)
    municipality_cantons = _municipality_cantons(municipalities_path, cantons_gdf)
    gdf = gdf.merge(municipality_cantons, on="municipality", how="left")

    unmatched = gdf["canton"].isna().sum()
    if unmatched > 0:
        logger.warning(
            "%d turbines could not be assigned to a canton "
            "(coordinates outside all canton polygons)",
            unmatched,
        )

    logger.info("Assigning CF categories...")
    gdf["category"] = get_cf_category(gdf[CF_COLUMN])

    logger.info("Aggregating by mask / category / canton / municipality...")
    agg = (
        gdf.groupby(
            ["mask", "category", "canton", "municipality"], observed=True
        )
        .agg(
            turbine_count=(CF_COLUMN, "count"),
            potential_mw=(CAPACITY_COLUMN, "sum"),
        )
        .reset_index()
    )
    agg = agg.sort_values(
        ["mask", "category", "canton", "municipality"]
    ).reset_index(drop=True)

    Path(capacity_potential_dir).mkdir(parents=True, exist_ok=True)
    out_path = Path(capacity_potential_dir) / "wind_capacity_potential.csv"
    agg.to_csv(out_path, index=False, encoding="utf-8-sig")
    logger.info("Written: %s  (%d rows, %d masks)", out_path, len(agg), agg["mask"].nunique())
    return str(out_path)


def main(config: dict) -> None:
    """Run the step with the given config dict.

    Reads the GeoJSONs of paths.geojson_dir and the canton shapefile paths.cantons_path and writes
    wind_capacity_potential.csv to paths.output_dir.
    """
    configure_step_logging(
        config["processing"]["log_level"], "%(asctime)s - %(levelname)s - %(message)s"
    )
    write_capacity_potential(
        geojson_folder=config["paths"]["geojson_dir"],
        cantons_path=config["paths"]["cantons_path"],
        municipalities_path=config["paths"]["municipalities_path"],
        capacity_potential_dir=config["paths"]["output_dir"],
    )
