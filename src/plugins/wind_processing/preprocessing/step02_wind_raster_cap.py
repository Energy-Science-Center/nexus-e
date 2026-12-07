"""
Module: step02_wind_raster_cap
Author: Jara Späte

Description:
Step 2 of the wind processing pipeline. Writes copies of the high-spatial-resolution WIND-TOPO
CF rasters with the CFs capped at cf_cap (wind_cf.asymptotic_cap_cf), then the raster of 2018
and 2019 from the two capped files (compute_mean_min_tif): per turbine band the mean CF
(bands 1 to 3) and the minimum CF over the two years (bands 4 to 6).
The files are the entries of wind_raster_files in the wind_data_processor playlist: read from
wind_raster_uncapped_dir, written under the same names to wind_raster_capped_dir. The input
files stay unchanged. Every band of a raster must be a CF (0-1).
"""

import logging
from pathlib import Path

import numpy as np
import rasterio

from src.plugins.wind_processing.common.wind_constants import (
    CF_CAP_THRESHOLD,
    N_TURBINE_BANDS,
)
from src.plugins.wind_processing.common.wind_cf import asymptotic_cap_cf
from src.plugins.wind_processing.common.wind_step_logging import configure_step_logging

logger = logging.getLogger(__name__)

N_BANDS = N_TURBINE_BANDS


def cap_cf_tif(path_in: Path, path_out: Path, cap: float) -> Path:
    """Write path_in with the CF of every band capped at cap; return the resolved output path.

    Nodata pixels are kept and the cap and threshold are stored as tags of the output.
    Raises FileNotFoundError if path_in is missing and ValueError if path_out is path_in.
    """
    if not path_in.exists():
        raise FileNotFoundError(f"Input raster not found: {path_in}")
    if path_out.resolve() == path_in.resolve():
        raise ValueError(f"The output must differ from the input raster: {path_in}")

    with rasterio.open(path_in) as src:
        profile = src.profile.copy()
        nodata = src.nodata
        bands = []
        for band_index in range(1, src.count + 1):
            values = src.read(band_index).astype(np.float64)
            is_nodata = np.isnan(values) if nodata is None else values == nodata
            capped = np.where(is_nodata, values, asymptotic_cap_cf(values, cap))
            logger.info(
                "  Band %d: max CF %.4f before, %.4f after",
                band_index,
                np.nanmax(values[~is_nodata]),
                np.nanmax(capped[~is_nodata]),
            )
            bands.append(capped.astype(profile["dtype"]))

    path_out.parent.mkdir(parents=True, exist_ok=True)
    with rasterio.open(path_out, "w", **profile) as dst:
        for band_index, band in enumerate(bands, start=1):
            dst.write(band, band_index)
        dst.update_tags(
            cf_cap=str(cap), cf_cap_threshold=str(CF_CAP_THRESHOLD)
        )
    logger.info("Written: %s", path_out)
    return path_out.resolve()


def compute_mean_min_tif(path_a: Path, path_b: Path, path_out: Path) -> Path:
    """Write the mean and the minimum of two TIF files, per band and pixel.

    The output has 2 * N_BANDS bands: bands 1 to N_BANDS hold the mean CF of the two inputs and
    bands N_BANDS + 1 to 2 * N_BANDS their minimum CF, each in the band order of the inputs. The
    band descriptions and the tag band_layout of the file say so. A pixel that is nodata in one
    raster takes the value of the other; nodata in both stays nodata.

    Args:
        path_a: First input raster, with N_BANDS bands.
        path_b: Second input raster, with the same shape, CRS and transform as path_a.
        path_out: Destination TIF path (created or overwritten).

    Returns:
        Resolved path of the written output file.

    Raises:
        FileNotFoundError: If an input raster does not exist.
        ValueError: If a raster does not have N_BANDS bands or the shapes differ.
    """
    for p in (path_a, path_b):
        if not p.exists():
            raise FileNotFoundError(f"Input raster not found: {p}")

    logger.info("Opening input rasters")
    logger.info("  %s", path_a)
    logger.info("  %s", path_b)

    with rasterio.open(path_a) as src_a, rasterio.open(path_b) as src_b:
        if src_a.count != N_BANDS or src_b.count != N_BANDS:
            raise ValueError(
                f"Expected {N_BANDS} bands; got {src_a.count} and {src_b.count}"
            )
        if src_a.shape != src_b.shape:
            raise ValueError(
                f"Raster shapes differ: {src_a.shape} vs {src_b.shape}"
            )

        profile = src_a.profile.copy()
        nodata = profile.get("nodata")

        mean_bands = []
        min_bands = []
        for band_idx in range(1, N_BANDS + 1):
            cf_band_a = src_a.read(band_idx).astype(np.float64)
            cf_band_b = src_b.read(band_idx).astype(np.float64)

            # Build nodata masks
            if nodata is not None:
                nodata_a = cf_band_a == nodata
                nodata_b = cf_band_b == nodata
            else:
                nodata_a = np.isnan(cf_band_a)
                nodata_b = np.isnan(cf_band_b)

            # Replace nodata with NaN for arithmetic
            cf_band_a = np.where(nodata_a, np.nan, cf_band_a)
            cf_band_b = np.where(nodata_b, np.nan, cf_band_b)

            # Pixel-wise mean and minimum ignoring NaN (one valid value is taken as it is)
            stacked = np.stack([cf_band_a, cf_band_b], axis=0)
            mean = np.nanmean(stacked, axis=0)
            minimum = np.nanmin(stacked, axis=0)

            # Restore nodata where both inputs were nodata
            both_nodata = nodata_a & nodata_b
            fill = nodata if nodata is not None else np.nan
            mean = np.where(both_nodata, fill, mean)
            minimum = np.where(both_nodata, fill, minimum)

            mean_bands.append(mean)
            min_bands.append(minimum)
            logger.info(
                "  Band %d: mean CF range [%.4f, %.4f], minimum CF range [%.4f, %.4f]",
                band_idx,
                float(np.nanmin(mean[~both_nodata])),
                float(np.nanmax(mean[~both_nodata])),
                float(np.nanmin(minimum[~both_nodata])),
                float(np.nanmax(minimum[~both_nodata])),
            )

    # Write output
    path_out.parent.mkdir(parents=True, exist_ok=True)
    profile.update(dtype=rasterio.float64, count=2 * N_BANDS)

    with rasterio.open(path_out, "w", **profile) as dst:
        for i, band_arr in enumerate(mean_bands + min_bands, start=1):
            dst.write(band_arr, i)
        for i in range(1, N_BANDS + 1):
            dst.set_band_description(i, f"mean CF of the input years, input band {i}")
            dst.set_band_description(N_BANDS + i, f"minimum CF of the input years, input band {i}")
        dst.update_tags(
            band_layout=(
                f"bands 1-{N_BANDS}: mean CF of the input files; "
                f"bands {N_BANDS + 1}-{2 * N_BANDS}: minimum CF of the input files; "
                "each in the band order of the inputs"
            ),
            input_files=f"{path_a.name}, {path_b.name}",
        )

    logger.info("Written: %s", path_out)
    return path_out.resolve()


def main(config: dict) -> None:
    """Run the step with the given config dict.

    Writes the capped rasters of processing.raster_files from paths.input_dir to
    paths.output_dir, then processing.mean as the mean of its two capped inputs.
    Raises ValueError if the two folders are the same.
    """
    processing = config["processing"]
    configure_step_logging(processing["log_level"])

    input_dir = Path(config["paths"]["input_dir"])
    output_dir = Path(config["paths"]["output_dir"])
    if input_dir.resolve() == output_dir.resolve():
        raise ValueError(f"The input folder must differ from the output folder: {output_dir}")

    for name in processing["raster_files"]:
        cap_cf_tif(input_dir / name, output_dir / name, processing["cf_cap"])
    mean = processing.get("mean")
    if mean:
        path_a, path_b = (output_dir / name for name in mean["inputs"])
        compute_mean_min_tif(path_a, path_b, output_dir / mean["output"])
