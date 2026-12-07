"""
Module: step05_wind_turbine_placement
Author: Jara Späte
Created: 12.02.26

Description:
Step 5 of the wind processing pipeline. Places wind turbines on land-use masks without
target constraints and writes one GeoJSON per mask (TURBINE_PLACEMENT_FILE_NAME).
The turbine type of each pixel comes from the landscape types raster; a composite CF raster
is used for the placement and each placed turbine receives a turbine_type attribute derived from
the landscape zone at its location.
An error is raised if any placed turbine falls on a zone 0 / nodata pixel.
"""

import os
from collections import defaultdict
import logging
import numpy as np
import pandas as pd
import geopandas as gpd
import xarray as xr
import rioxarray as rxr
from pathlib import Path
from shapely.geometry import Point
from scipy.ndimage import distance_transform_edt
from datetime import datetime
from rasterio.enums import Resampling

from src.plugins.wind_processing.common.wind_config import Turbine
from src.plugins.wind_processing.common.wind_constants import (
    HOURS_PER_YEAR,
    N_TURBINE_BANDS,
    SWISS_CRS,
    TURBINE_PLACEMENT_FILE_NAME,
    TURBINE_SPACING_ROTOR_DIAMETERS,
)
from src.plugins.wind_processing.nexus_input.wind_placement_municipality_summary import (
    calculate_municipality_statistics,
    write_combined_summary,
)
from src.plugins.wind_processing.common.wind_step_logging import configure_step_logging


# =============================================================================
# Main Processing Class
# =============================================================================

def _has_turbine_closer_than(
    turbines_by_bucket: dict[tuple[int, int], list[tuple[float, float]]],
    bucket: tuple[int, int],
    x: float,
    y: float,
    min_dist: float,
) -> bool:
    """Return True if a turbine in the bucket or its eight neighbours is closer than min_dist."""
    bucket_x, bucket_y = bucket
    return any(
        np.sqrt((x - other_x) ** 2 + (y - other_y) ** 2) < min_dist
        for dx in (-1, 0, 1)
        for dy in (-1, 0, 1)
        for other_x, other_y in turbines_by_bucket.get((bucket_x + dx, bucket_y + dy), ())
    )


class WindTurbinePlacement:
    """Place wind turbines on land-use masks and validate placement results."""

    def __init__(self, config: dict):
        self.config = config

        self.gdf_municipalities: gpd.GeoDataFrame | None = None
        self.wind_raster: xr.DataArray | None = None
        # Minimum CF over the years per pixel; None when the wind raster has no minimum bands.
        self.cf_min_raster: xr.DataArray | None = None
        self.landscape_da: xr.DataArray | None = None  # aligned landscape zones

        self.all_gdfs: list[gpd.GeoDataFrame] = []
        self.all_summaries: list[pd.DataFrame] = []

        turbines = [Turbine.from_dict(entry) for entry in self.config['turbines']]
        self._capacity_map: dict[str, float] = {t.name: t.capacity_mw for t in turbines}
        self._band_map: dict[str, int] = {t.name: t.band for t in turbines if t.band is not None}
        self._zone_to_turbine: dict[int, str] = {
            t.landscape_zone: t.name for t in turbines if t.landscape_zone is not None
        }
        self._rotor_diameter_map: dict[str, float] = {t.name: t.rotor_diameter_m for t in turbines}

        processing_cfg = self.config['processing']
        self.year: int = processing_cfg['wind_data_year']
        self.placement_id = str(processing_cfg['placement_id'])
        self.cf_lookup_rasters: dict[str, str] = self.config['paths']['cf_lookup_rasters']

        logging.info("Initialized WindTurbinePlacement processor")

    def place_turbines(self) -> None:
        """Place turbines on the selected masks; write the GeoJSONs and the municipality summary."""
        logging.info("=" * 70)
        logging.info("Starting wind turbine placement processing")
        logging.info("=" * 70)

        self._create_output_directories()
        self._read_input_data()
        self._validate_mask_configuration()
        self._place_turbines_on_all_masks()
        self._save_municipality_summary()

        logging.info("=" * 70)
        logging.info("Processing complete!")
        logging.info("=" * 70)

    # =========================================================================
    # Setup Methods
    # =========================================================================

    def _create_output_directories(self) -> None:
        paths_cfg = self.config['paths']
        Path(paths_cfg['output_geojson_dir']).mkdir(parents=True, exist_ok=True)
        Path(paths_cfg['output_validation_dir']).mkdir(parents=True, exist_ok=True)
        logging.info("Output directories ready")

    def _read_input_data(self) -> None:
        """Load the municipalities and the CF raster used for placement.

        The CF raster is a composite of the turbine type of each landscape zone (from the atlas
        TIFs in atlas mode).
        """
        paths_cfg = self.config['paths']

        # Load municipalities
        gdf_path = paths_cfg['gdf_municipalities']
        if not Path(gdf_path).exists():
            raise FileNotFoundError(f"Municipality shapefile not found: {gdf_path}")
        self.gdf_municipalities = gpd.read_file(gdf_path)
        logging.info(f"Loaded municipalities: {len(self.gdf_municipalities)}")

        # CF source: per-turbine wind atlas TIFs, or one historical high-spatial-resolution
        # TIF with one band per turbine type.
        use_wind_atlas = self.config['processing']['use_wind_atlas']
        if use_wind_atlas:
            wind_atlas_cf_tif_paths = paths_cfg['wind_atlas_cf_tif_paths']
            if not wind_atlas_cf_tif_paths:
                raise ValueError(
                    "use_wind_atlas=True but wind_atlas_turbine_map is empty"
                )
        else:
            wind_path = paths_cfg['wind_high_spatial']
            if not Path(wind_path).exists():
                raise FileNotFoundError(f"Wind raster not found: {wind_path}")

        landscape_tif = paths_cfg['landscape_types_tif']
        if not Path(landscape_tif).exists():
            raise FileNotFoundError(f"landscape_types_tif not found: {landscape_tif}")
        if use_wind_atlas:
            self.wind_raster = self._build_atlas_composite_raster(
                landscape_tif, wind_atlas_cf_tif_paths
            )
        else:
            self.wind_raster = self._build_composite_raster(wind_path, landscape_tif)

    def _validate_mask_configuration(self) -> None:
        """Find the mask TIFs to process; raise ValueError if the folder or a mask is missing."""
        masks_cfg = self.config['masks']
        folder_mask = masks_cfg['folder_mask']
        folder_path = Path(folder_mask)
        if not folder_path.exists() or not folder_path.is_dir():
            raise ValueError(f"folder_mask is not a valid directory: {folder_mask}")

        tif_files = list(folder_path.glob("*.tif")) + list(folder_path.glob("*.tiff"))
        if not tif_files:
            raise ValueError(f"No .tif files found in folder_mask: {folder_mask}")

        placement_masks = masks_cfg['placement_masks']
        if placement_masks:
            tif_files = [f for f in tif_files if f.stem in placement_masks]
            if not tif_files:
                raise ValueError(
                    f"None of the placement_masks found in {folder_mask}: {placement_masks}"
                )

        self._tif_files = tif_files
        logging.info(f"Masks to process: {[f.stem for f in tif_files]}")

    # =========================================================================
    # Data Loading Methods
    # =========================================================================

    @staticmethod
    def _read_wind_raster(
        tif_path: str, dst_crs: str = SWISS_CRS, band: int = 1
    ) -> xr.DataArray:
        """Return one band of a CF raster in dst_crs; raise ValueError if it has no CRS."""
        da_full = rxr.open_rasterio(tif_path, masked=True)
        if da_full.sizes.get("band", 1) > 1:
            logging.info(
                f"  Raster has {da_full.sizes['band']} bands, selecting band {band}"
            )
            da = da_full.sel(band=band, drop=True)
        else:
            da = da_full.squeeze("band", drop=True)
        if da.rio.crs is None:
            raise ValueError(f"Raster {tif_path} has no CRS")
        if da.rio.crs.to_string() != dst_crs:
            da = da.rio.reproject(dst_crs)
        logging.info(f"Loaded wind raster: {tif_path}")
        logging.info(f"  Shape: {da.shape}, CRS: {da.rio.crs}")
        return da

    def _build_composite_raster(
        self, wind_path: str, landscape_tif: str, dst_crs: str = SWISS_CRS
    ) -> xr.DataArray:
        """Load all wind bands, load landscape TIF, build per-pixel composite CF raster."""
        logging.info("Building composite CF raster from landscape zones...")

        # Load full multi-band wind raster
        da_full = rxr.open_rasterio(wind_path, masked=True)
        if da_full.rio.crs is None:
            raise ValueError(f"Wind raster {wind_path} has no CRS")
        if da_full.rio.crs.to_string() != dst_crs:
            da_full = da_full.rio.reproject(dst_crs)

        # Extract one band per turbine type keyed by landscape zone
        zone_bands: dict[int, xr.DataArray] = {
            zone: da_full.sel(band=self._band_map[name], drop=True)
            for zone, name in self._zone_to_turbine.items()
        }
        first_band = next(iter(zone_bands.values()))

        landscape_da = self._fill_unknown_zones(
            self._read_landscape_raster(landscape_tif, first_band)
        )
        composite = self._build_zone_composite(landscape_da, zone_bands)
        self.cf_min_raster = self._build_min_composite_raster(da_full, landscape_da, first_band)
        logging.info("Composite CF raster built successfully")
        logging.info(f"  Shape: {composite.shape}, CRS: {composite.rio.crs}")
        return composite

    def _build_atlas_composite_raster(
        self, landscape_tif: str, wind_atlas_cf_tif_paths: dict[str, str], dst_crs: str = SWISS_CRS
    ) -> xr.DataArray:
        """Build composite CF raster from per-turbine wind atlas TIF files.

        The landscape TIF is used as the reference grid. Each atlas TIF is
        reprojected (bilinear) to match it, then pixels are assigned the atlas
        CF value of their landscape zone's turbine.
        """
        logging.info("Building composite CF raster from wind atlas TIFs...")

        # Landscape TIF is the reference grid
        landscape_raw = rxr.open_rasterio(landscape_tif, masked=False).squeeze("band", drop=True)
        if landscape_raw.rio.crs is None or landscape_raw.rio.crs.to_string() != dst_crs:
            landscape_raw = landscape_raw.rio.reproject(dst_crs)

        landscape_raw = self._fill_unknown_zones(landscape_raw)

        # Load each atlas TIF, reproject to the landscape grid
        zone_das: dict[int, xr.DataArray] = {}
        for zone, turbine_name in self._zone_to_turbine.items():
            atlas_path = wind_atlas_cf_tif_paths.get(turbine_name)
            if not atlas_path or not Path(atlas_path).exists():
                raise FileNotFoundError(
                    f"Wind atlas TIF not found for turbine '{turbine_name}': {atlas_path}"
                )
            da = rxr.open_rasterio(atlas_path, masked=True).squeeze("band", drop=True)
            if da.rio.crs is None or da.rio.crs.to_string() != dst_crs:
                da = da.rio.reproject(dst_crs)
            da = da.rio.reproject_match(landscape_raw, resampling=Resampling.bilinear)
            zone_das[zone] = da
            logging.info(f"  Zone {zone} ({turbine_name}): {Path(atlas_path).name}")

        if not zone_das:
            raise ValueError("No atlas TIFs loaded for any landscape zone")

        composite = self._build_zone_composite(landscape_raw, zone_das)
        logging.info(f"Wind atlas composite built: shape={composite.shape}, CRS={composite.rio.crs}")
        return composite

    def _build_min_composite_raster(
        self, da_full: xr.DataArray, landscape_da: xr.DataArray, template: xr.DataArray
    ) -> xr.DataArray | None:
        """Return the zone composite of the minimum CF bands of the wind raster, or None.

        The minimum band of a turbine is its band + N_TURBINE_BANDS (see the raster cap step);
        a raster with fewer bands (a single year) has none.
        """
        if da_full.sizes["band"] < 2 * N_TURBINE_BANDS:
            logging.info("  Wind raster has no minimum bands: only its own CF is filtered")
            return None
        min_by_zone = {
            zone: da_full.sel(band=self._band_map[name] + N_TURBINE_BANDS, drop=True)
            for zone, name in self._zone_to_turbine.items()
        }
        composite = self._compose_by_zone(landscape_da, min_by_zone, template)
        return composite.rio.write_crs(template.rio.crs).rio.write_transform()

    def _fill_unknown_zones(self, landscape_da: xr.DataArray) -> xr.DataArray:
        """Return the landscape zones with every pixel of an unknown zone set to the nearest known zone.

        Unknown zones (0, nodata) occur at the edges of the landscape raster.
        """
        landscape_vals = landscape_da.values
        gap_mask = ~np.isin(landscape_vals, list(self._zone_to_turbine))
        if not gap_mask.any():
            return landscape_da
        logging.info(f"Filling {int(gap_mask.sum())} edge pixel(s) with nearest valid zone...")
        _, idx = distance_transform_edt(gap_mask, return_indices=True)
        return landscape_da.copy(data=landscape_vals[idx[0], idx[1]])

    @staticmethod
    def _compose_by_zone(
        landscape_da: xr.DataArray,
        values_by_zone: dict[int, xr.DataArray | float],
        template: xr.DataArray,
    ) -> xr.DataArray:
        """Return a raster on the grid of template that has, at each pixel, the value of its zone.

        Pixels of a zone without a value are NaN.
        """
        composite = xr.full_like(template, fill_value=np.nan)
        for zone, value in values_by_zone.items():
            composite = xr.where(landscape_da == zone, value, composite)
        return composite

    def _build_rotor_diameter_raster(
        self, landscape_da: xr.DataArray, template: xr.DataArray
    ) -> xr.DataArray:
        """Return the rotor diameter of each pixel's turbine type, from its landscape zone."""
        rotor_diameter_by_zone = {
            zone: self._rotor_diameter_map[name] for zone, name in self._zone_to_turbine.items()
        }
        return self._compose_by_zone(landscape_da, rotor_diameter_by_zone, template)

    def _build_zone_composite(
        self, landscape_da: xr.DataArray, cf_by_zone: dict[int, xr.DataArray]
    ) -> xr.DataArray:
        """Return the CF raster that takes each pixel from the CF raster of its zone's turbine.

        The CF rasters must lie on the grid of landscape_da. Also stores the landscape zones
        and the rotor diameter raster for the placement.
        """
        template = next(iter(cf_by_zone.values()))
        self.landscape_da = landscape_da
        self.rotor_diameter_da = self._build_rotor_diameter_raster(landscape_da, template)
        composite = self._compose_by_zone(landscape_da, cf_by_zone, template)
        composite = composite.rio.write_crs(template.rio.crs)
        return composite.rio.write_transform()

    @staticmethod
    def _read_landscape_raster(
        landscape_path: str, wind_raster: xr.DataArray
    ) -> xr.DataArray:
        if not Path(landscape_path).exists():
            raise FileNotFoundError(f"Landscape TIF not found: {landscape_path}")
        da = rxr.open_rasterio(landscape_path, masked=False).squeeze("band", drop=True)
        if da.rio.crs != wind_raster.rio.crs:
            da = da.rio.reproject(wind_raster.rio.crs, resampling=Resampling.nearest)
        da = da.rio.reproject_match(wind_raster, resampling=Resampling.nearest)
        return da

    @staticmethod
    def _read_mask_raster(
        mask_path: str, wind_raster: xr.DataArray
    ) -> xr.DataArray:
        if not Path(mask_path).exists():
            raise FileNotFoundError(f"Mask TIFF not found: {mask_path}")
        mask_da = rxr.open_rasterio(mask_path, masked=True).squeeze("band", drop=True)
        if mask_da.rio.crs != wind_raster.rio.crs:
            mask_da = mask_da.rio.reproject(wind_raster.rio.crs)
        mask_da = mask_da.rio.reproject_match(wind_raster)
        return mask_da

    # =========================================================================
    # Turbine Placement Methods
    # =========================================================================

    @staticmethod
    def _place_turbines_greedy(
        grid_cells: np.ndarray,
        cf_values: np.ndarray,
        min_distances: np.ndarray,
    ) -> list[tuple[float, float, float]]:
        """Return (x, y, CF) of the turbines placed greedily from the highest CF downwards.

        A cell is taken only if it keeps its minimum distance to every turbine placed before.
        Placed turbines are kept in square buckets of the largest minimum distance, so a cell
        only has to be compared with the turbines in its own and the eight neighbouring buckets.
        """
        if len(grid_cells) == 0:
            return []

        sorted_idx = np.argsort(cf_values)[::-1]
        grid_cells = grid_cells[sorted_idx]
        cf_values = cf_values[sorted_idx]
        min_distances = min_distances[sorted_idx]

        bucket_size = max(float(np.max(min_distances)), 1.0)
        turbines_by_bucket: dict[tuple[int, int], list[tuple[float, float]]] = defaultdict(list)
        placed = []

        for point, cf, min_dist in zip(grid_cells, cf_values, min_distances):
            x, y = point
            bucket = (int(x // bucket_size), int(y // bucket_size))
            too_close = min_dist > 0 and _has_turbine_closer_than(
                turbines_by_bucket, bucket, x, y, min_dist
            )
            if too_close:
                continue
            placed.append((point[0], point[1], cf))
            turbines_by_bucket[bucket].append((x, y))

        return placed

    # =========================================================================
    # Mask Processing Methods
    # =========================================================================

    def _place_turbines_on_all_masks(self) -> None:
        for tif_file in self._tif_files:
            mask_name = tif_file.stem
            gdf_placed, df_summary = self._place_turbines_on_mask(mask_name, str(tif_file))
            if gdf_placed is not None:
                self.all_gdfs.append(gdf_placed)
                self.all_summaries.append(df_summary)
                self._save_geojson(mask_name, gdf_placed)

    def _place_turbines_on_mask(
        self, mask_name: str, mask_path: str
    ) -> tuple[gpd.GeoDataFrame | None, pd.DataFrame | None]:
        """Return the placed turbines of a mask and their municipality summary, or None, None."""
        logging.info("\n" + "=" * 70)
        logging.info(f"Processing mask: {mask_name}")
        logging.info("=" * 70)

        mask_da = self._read_mask_raster(mask_path, self.wind_raster)
        grid_cells, cf_values, min_distances = self._extract_valid_cells(mask_da)

        if len(grid_cells) == 0:
            logging.warning(f"No valid grid cells found for mask {mask_name}")
            return None, None

        logging.info(
            f"Placing turbines with per-type distance "
            f"({TURBINE_SPACING_ROTOR_DIAMETERS}x rotor diameter)..."
        )
        placed_turbines = self._place_turbines_greedy(grid_cells, cf_values, min_distances)
        logging.info(f"Turbines placed: {len(placed_turbines)}")
        self._report_annual_generation(placed_turbines, mask_name)

        if not placed_turbines:
            logging.warning(f"No turbines placed for mask {mask_name}")
            return None, None

        gdf_placed = self._create_placement_geodataframe(placed_turbines)
        gdf_placed, df_summary = self._assign_municipalities(gdf_placed, mask_name)

        return gdf_placed, df_summary

    def _extract_valid_cells(
        self, mask_da: xr.DataArray
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """Return coordinates, CF and minimum distance of the mask cells with CF >= CF_threshold.

        When the wind raster has minimum bands, the minimum CF over the years must reach the
        threshold too, so a cell below it in any year is excluded.
        """
        wind_filtered = self.wind_raster.where(mask_da == 1)

        y_coords, x_coords = np.where(~np.isnan(wind_filtered.values))
        cf_values = wind_filtered.values[y_coords, x_coords]
        xs = wind_filtered.x.values[x_coords]
        ys = wind_filtered.y.values[y_coords]
        points = np.column_stack([xs, ys])

        logging.info(f"Valid grid cells (before CF filter): {len(points)}")

        cf_threshold = self.config['processing']['CF_threshold']
        valid_cf_mask = cf_values >= cf_threshold
        if self.cf_min_raster is not None:
            valid_cf_mask &= self.cf_min_raster.values[y_coords, x_coords] >= cf_threshold
        points = points[valid_cf_mask]
        cf_values = cf_values[valid_cf_mask]

        rotor_diameters = self.rotor_diameter_da.values[y_coords, x_coords][valid_cf_mask]
        min_distances = TURBINE_SPACING_ROTOR_DIAMETERS * rotor_diameters

        logging.info(f"Valid grid cells (after CF >= {cf_threshold} filter): {len(points)}")
        return points, cf_values, min_distances

    def _report_annual_generation(
        self, placed_turbines: list[tuple[float, float, float]], mask_name: str
    ) -> None:
        placed_cf = np.array([cf for x, y, cf in placed_turbines])
        avg_capacity = np.mean(list(self._capacity_map.values()))
        annual_twh = np.sum(placed_cf * avg_capacity * HOURS_PER_YEAR) / 1e6
        logging.info(
            f"Estimated annual generation for '{mask_name}': {annual_twh:.3f} TWh"
        )

    def _create_placement_geodataframe(
        self, placed_turbines: list[tuple[float, float, float]]
    ) -> gpd.GeoDataFrame:
        """Return the placed turbines with turbine type, capacity and the CF of each lookup year."""
        geometries = [Point(x, y) for x, y, cf in placed_turbines]
        cf_vals = [cf for x, y, cf in placed_turbines]
        xs = np.array([x for x, y, cf in placed_turbines])
        ys = np.array([y for x, y, cf in placed_turbines])

        turbine_types = self._lookup_turbine_types(xs, ys)

        capacities = [self._capacity_map[t] for t in turbine_types]

        gdf_placed = gpd.GeoDataFrame(
            {
                'cf_placement': cf_vals,
                'turbine_type': turbine_types,
                'capacity_mw': capacities,
            },
            geometry=geometries,
            crs=self.wind_raster.rio.crs,
        )
        for year_str, raster_path in self.cf_lookup_rasters.items():
            gdf_placed[f'cf_{year_str}'] = self._lookup_cf_from_raster(
                raster_path, xs, ys, turbine_types
            )
        return gdf_placed

    def _lookup_turbine_types(
        self, xs: np.ndarray, ys: np.ndarray
    ) -> list[str]:
        """Derive turbine_type for each placed turbine from landscape zone raster."""
        if self.landscape_da is None:
            raise RuntimeError("landscape_da not loaded; cannot look up turbine types")

        zones = self.landscape_da.sel(
            x=xr.DataArray(xs, dims="points"),
            y=xr.DataArray(ys, dims="points"),
        ).values.astype(int)

        return [self._zone_to_turbine[zone] for zone in zones]

    def _lookup_cf_from_raster(
        self, raster_path: str, xs: np.ndarray, ys: np.ndarray, turbine_types: list[str]
    ) -> list[float]:
        """Look up CF values from a raster at placed turbine locations using the correct band per turbine type."""
        da = rxr.open_rasterio(raster_path, masked=True)
        if da.rio.crs is None or da.rio.crs.to_string() != self.wind_raster.rio.crs.to_string():
            da = da.rio.reproject(self.wind_raster.rio.crs)
        cf_vals = np.full(len(xs), np.nan)
        turbine_types_arr = np.array(turbine_types)
        for turbine_type, band in self._band_map.items():
            mask = turbine_types_arr == turbine_type
            if not mask.any():
                continue
            band_da = da.sel(band=band, drop=True)
            vals = band_da.sel(
                x=xr.DataArray(xs[mask], dims="points"),
                y=xr.DataArray(ys[mask], dims="points"),
                method="nearest",
            ).values
            cf_vals[mask] = vals
        return cf_vals.tolist()

    # =========================================================================
    # Validation Methods
    # =========================================================================

    def _assign_municipalities(
        self, gdf_placed: gpd.GeoDataFrame, mask_name: str
    ) -> tuple[gpd.GeoDataFrame, pd.DataFrame]:
        """Add municipality and mask to each turbine; return them with the municipality summary."""
        logging.info("\nAssigning turbines to municipalities...")

        gdf_muni_reproj = self.gdf_municipalities.to_crs(self.wind_raster.rio.crs)
        gdf_placed = gpd.sjoin(
            gdf_placed,
            gdf_muni_reproj[['NAME', 'geometry']],
            how='left',
            predicate='within',
        )
        gdf_placed.rename(columns={'NAME': 'municipality'}, inplace=True)
        gdf_placed.drop(columns=['index_right'], inplace=True)
        gdf_placed['mask'] = mask_name

        df_summary = calculate_municipality_statistics(gdf_placed, mask_name)
        logging.info(f"{len(df_summary)} municipalities with turbines")
        return gdf_placed, df_summary

    # =========================================================================
    # Output Methods
    # =========================================================================

    def _save_geojson(self, mask_name: str, gdf_placed: gpd.GeoDataFrame) -> None:
        paths_cfg = self.config['paths']
        output_path = os.path.join(
            paths_cfg['output_geojson_dir'],
            TURBINE_PLACEMENT_FILE_NAME.format(mask=mask_name, placement_id=self.placement_id),
        )
        gdf_placed.to_file(output_path, driver="GeoJSON")
        logging.info(f"Saved GeoJSON: {output_path}")

    def _save_municipality_summary(self) -> None:
        if not self.all_summaries:
            logging.warning("No summaries to save")
            return
        paths_cfg = self.config['paths']
        summary_path = os.path.join(
            paths_cfg['output_validation_dir'],
            f"validation_all_masks_{self.year}_{datetime.now().strftime('%Y-%m-%d')}.xlsx",
        )
        write_combined_summary(self.all_summaries, summary_path)


# =============================================================================
# Main Entry Point
# =============================================================================

def main(config: dict):
    """Run step 5 with the given config dict."""
    configure_step_logging(config['processing']['log_level'])

    processor = WindTurbinePlacement(config=config)
    processor.place_turbines()
