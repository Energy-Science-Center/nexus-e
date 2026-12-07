"""
Module: step01_wind_masks
Author: Jara Späte
Created: 14.07.2025

Description:
Step 1 of the wind processing pipeline. Aligns biodiversity raster layers spatially with
an existing wind exclusion mask. The wind model needs this mask to exclude areas where wind
turbines cannot be installed, such as buildings or airport zones. The module reprojects the
biodiversity raster to the resolution and extent of the wind mask, changes its values based
on the wind mask, and saves the result as a TIFF with the dimensions of the wind mask.

Biodiversity Maps:
- 1: Areas of no biodiversity protection in that scenario (included)
- 2: Official GIS dataset of biodiversity protection areas (excluded)
- 3: Biodiversity mapped with the CH3Div layers of the biodiversity scenario (excluded)

Wind Mask:
- 1: Areas where wind turbines can be installed (potential)
- 0: Areas where wind turbines cannot be installed (excluded)

Alignment of biodiversity and wind mask is done by:
- Resampling the biodiversity raster to match the wind mask's resolution and extent,
- Reprojecting the biodiversity raster to match the wind mask's CRS,
- Applying value changes to the biodiversity raster based on the wind mask,
    - BIO 1 -> 1 (included),
    - BIO 2 and 3 -> 0 (excluded),
    - Wind Mask 0 -> 0 (excluded), (general exclusion for example, buildings, airport zones),
    - NaN values in the reprojected mask are set to 1 if the wind mask indicates potential (value 1).

Each (biodiversity, landscape) pair in processing.combined_masks_pairs is written to
paths.masks_combined_path as <name>.tif.

Called by the orchestrator wind_data_processor with a config dict built from the playlist
(see modules_playlists/wind_data_processor.toml).
"""

import logging
from pathlib import Path

import numpy as np
import rasterio
from rasterio.crs import CRS
from rasterio.warp import Resampling, calculate_default_transform, reproject

from src.plugins.wind_processing.common.wind_constants import BIO_CLASSES_EXCLUDED
from src.plugins.wind_processing.common.wind_step_logging import configure_step_logging

logger = logging.getLogger(__name__)


# =============================================================================
# Core processing
# =============================================================================

def remap_excluded_classes(band: np.ndarray) -> np.ndarray:
    """Return a copy of the biodiversity band with the values in BIO_CLASSES_EXCLUDED set to 0."""
    return np.where(np.isin(band, BIO_CLASSES_EXCLUDED), 0, band)


def apply_landscape_mask(reprojected: np.ndarray, ref_band: np.ndarray) -> np.ndarray:
    """Set the biodiversity band to 0 where the landscape band is 0 and NaNs to 1 where it is 1.

    Both bands share one grid. The input band is modified in place and returned.
    """
    reprojected[ref_band == 0] = 0
    reprojected[np.isnan(reprojected) & (ref_band == 1)] = 1
    return reprojected


def write_wind_mask(
    bio_path: str,
    landscape_path: str,
    output_path: str,
    dst_crs_str: str | None = None,
) -> None:
    """
    Write the wind mask of one biodiversity raster combined with a landscape mask.

    This function:
    - Converts biodiversity values in BIO_CLASSES_EXCLUDED (2, 3) to 0 (excluded),
    - Resamples and reprojects the biodiversity raster to the grid of the landscape (wind
      exclusion) mask, enforces the mask's zeros and sets NaNs to 1 where the mask is 1.

    Parameters:
        bio_path (str): Path to the source biodiversity raster (.tif).
        landscape_path (str): Path to the landscape mask raster (.tif).
        output_path (str): Path where the output raster will be saved.
        dst_crs_str (str | None): Target CRS string (e.g. "EPSG:4326"). If None,
            the CRS of the landscape mask is kept.
    """
    logger.info(f"  src : {bio_path}")
    logger.info(f"  ref : {landscape_path}")
    logger.info(f"  out : {output_path}")

    with rasterio.open(bio_path) as src, rasterio.open(landscape_path) as ref:

        # Calculate output grid: if the CRS differs from the landscape mask, derive a new
        # transform and dimensions that cover the same spatial extent.
        dst_crs = CRS.from_string(dst_crs_str) if dst_crs_str else ref.crs
        if dst_crs != ref.crs:
            transform, width, height = calculate_default_transform(
                ref.crs, dst_crs, ref.width, ref.height, *ref.bounds
            )
            logger.info(f"  CRS conversion: {ref.crs} -> {dst_crs}")
        else:
            transform = ref.transform
            width, height = ref.width, ref.height

        logger.info(f"  src CRS: {src.crs}  |  landscape CRS: {ref.crs}  |  dst CRS: {dst_crs}")
        logger.info(f"  output grid: {height}px x {width}px  |  src shape: {src.height}px x {src.width}px")

        # Prepare output metadata
        kwargs = src.meta.copy()
        kwargs.update({
            'crs': dst_crs,
            'transform': transform,
            'width': width,
            'height': height,
        })

        with rasterio.open(output_path, 'w', **kwargs) as dst:
            for i in range(1, src.count + 1):
                logger.info(f"  band {i}/{src.count}: reading source")
                band = src.read(i)
                logger.info(f"  band {i}: unique values before remap: {np.unique(band)}")

                band = remap_excluded_classes(band)
                logger.info(
                    f"  band {i}: unique values after remap ({BIO_CLASSES_EXCLUDED} -> 0): "
                    f"{np.unique(band)}"
                )

                # Reproject bio band to output grid
                logger.info(f"  band {i}: reprojecting bio {src.crs} -> {dst_crs}")
                reprojected = np.empty((height, width), dtype=band.dtype)
                reproject(
                    source=band,
                    destination=reprojected,
                    src_transform=src.transform,
                    src_crs=src.crs,
                    dst_transform=transform,
                    dst_crs=dst_crs,
                    resampling=Resampling.nearest,
                )

                # Reproject reference band to the same output grid
                ref_src_band = ref.read(i) if ref.count >= i else ref.read(1)
                ref_band = np.empty((height, width), dtype=ref_src_band.dtype)
                reproject(
                    source=ref_src_band,
                    destination=ref_band,
                    src_transform=ref.transform,
                    src_crs=ref.crs,
                    dst_transform=transform,
                    dst_crs=dst_crs,
                    resampling=Resampling.nearest,
                )

                n_ref_zeros = int(np.sum(ref_band == 0))
                n_nan_fixed = int(np.sum(np.isnan(reprojected) & (ref_band == 1)))
                reprojected = apply_landscape_mask(reprojected, ref_band)
                logger.info(f"  band {i}: enforced {n_ref_zeros} ref-zero pixels")
                logger.info(f"  band {i}: fixed {n_nan_fixed} NaN pixels where ref==1")

                logger.info(f"  band {i}: unique values in output: {np.unique(reprojected)}")
                dst.write(reprojected, i)
                logger.info(f"  band {i}: written")


def build_mask_jobs(
    masks_biodiversity_path: str, masks_landscape_path: str, combined_masks_pairs: list[dict]
) -> list[tuple[Path, Path, str]]:
    """Return (biodiversity TIF, landscape TIF, output file name) for every pair, named <name>.tif.

    Raises ValueError if there are no pairs and FileNotFoundError if a TIF is missing.
    """
    if not combined_masks_pairs:
        raise ValueError("combined_masks_pairs is empty: no mask to write")
    jobs = []
    for pair in combined_masks_pairs:
        name = pair["name"]
        bio_tif = Path(masks_biodiversity_path) / f"{pair['biodiversity']}.tif"
        landscape_tif = Path(masks_landscape_path) / f"{pair['landscape']}.tif"
        if not bio_tif.exists():
            raise FileNotFoundError(f"combined_masks_pairs['{name}']: biodiversity TIFF not found: {bio_tif}")
        if not landscape_tif.exists():
            raise FileNotFoundError(f"combined_masks_pairs['{name}']: landscape TIFF not found: {landscape_tif}")
        jobs.append((bio_tif, landscape_tif, f"{name}.tif"))
    return jobs


# =============================================================================
# Main
# =============================================================================

def main(config: dict) -> None:
    """Run step 1 with the given config dict: write one mask per pair."""
    configure_step_logging(config["processing"]["log_level"])

    logger.info("=" * 60)
    logger.info("step01_wind_masks: starting")
    logger.info("=" * 60)

    paths = config["paths"]
    processing = config["processing"]

    masks_biodiversity_path = paths["masks_biodiversity_path"]
    if not Path(masks_biodiversity_path).exists():
        raise FileNotFoundError(f"Biodiversity scenarios folder not found: {masks_biodiversity_path}")
    masks_landscape_path = paths["masks_landscape_path"]
    output_dir = Path(paths["masks_combined_path"])
    epsg = processing["epsg"]

    logger.info(f"masks_biodiversity_path : {masks_biodiversity_path}")
    logger.info(f"masks_landscape_path    : {masks_landscape_path}")
    logger.info(f"masks_combined_path     : {output_dir}")
    logger.info(f"epsg                    : {epsg}")

    output_dir.mkdir(parents=True, exist_ok=True)

    jobs = build_mask_jobs(
        masks_biodiversity_path, masks_landscape_path, processing["combined_masks_pairs"]
    )
    total = len(jobs)
    logger.info(f"Writing {total} mask(s)")
    for idx, (bio_tif, landscape_tif, output_name) in enumerate(jobs, start=1):
        output_path = output_dir / output_name
        logger.info(f"[{idx}/{total}] {bio_tif.name} + {landscape_tif.name} -> {output_name}")
        write_wind_mask(
            bio_path=str(bio_tif),
            landscape_path=str(landscape_tif),
            output_path=str(output_path),
            dst_crs_str=epsg,
        )
        logger.info(f"[{idx}/{total}] Saved: {output_path}")

    logger.info("=" * 60)
    logger.info(f"step01_wind_masks: done - {total} mask(s) saved to {output_dir}")
    logger.info("=" * 60)
