"""
Module: wind_data_processor
Author: Jara Späte
Created: 2026-03-12

Description:
Orchestrator for the wind processing. Module class that runs the actions enabled in the playlist
(run_* settings) in the order 1 to 11, calling each step's main() directly with a config dict
built from the playlist settings on top of the Config field defaults (common/wind_config.py).

Preprocessing (modules in wind_processing/preprocessing):
  1.  step01_wind_masks                   -- bio/landscape TIFFs -> combined wind masks
  2.  step02_wind_raster_cap              -- wind rasters   -> capped wind rasters + mean
  3.  step03_wind_municipality_csv_to_nc  -- CSV profiles   -> municipality NetCDF + summary Excel
  4.  step04_wind_municipality_cap        -- municipality NetCDF -> capped municipality NetCDF

Nexus-e input (modules in wind_processing/nexus_input):
  5.  step05_wind_turbine_placement       -- mask TIFFs     -> turbine GeoJSONs
  6.  step06_wind_node_nc                 -- GeoJSONs       -> node-level NetCDF
  7.  step07_wind_node_nc_to_nexuse       -- node NetCDF    -> Nexus-e gens/profiles CSV

Tools (modules in wind_processing/tools):
  8.  step08_wind_node_nc_summary         -- node NetCDF    -> summary Excel
  9.  step09_wind_node_nc_plots           -- summary Excel  -> stacked bar plots
  10. step10_wind_capacity_potential      -- GeoJSONs       -> capacity potential CSV
  11. step11_wind_node_nc_comparison      -- node NetCDF    -> WIND-TOPO vs wind atlas Excel

Usage (simulation framework):
    Add a [[modules]] entry in your playlist TOML (see wind_data_processor.toml
    in modules_playlists/ for the full parameter reference).
"""

import logging
from pathlib import Path

import calendar

import nexus_e_interface

from src.plugins.wind_processing.common.wind_config import (
    config_from_parameters, 
    Config
)
from src.plugins.wind_processing.common.wind_constants import (
    CF_CAP_THRESHOLD,
    DEBUG_FOLDER_NAME,
    HOURS_PER_LEAP_YEAR,
    HOURS_PER_YEAR,
    INPUT_RASTER_KEYS,
    MEAN_RASTER_KEY,
    MUNICIPALITY_NC_FILE_NAME,
    MUNICIPALITY_SUMMARY_FILE_NAME,
    STEP_LOG_LEVEL,
    TURBINE_FOLDER_NAME,
    WIND_ATLAS_FOLDER_NAME,
)
from src.plugins.wind_processing.preprocessing import (
    step01_wind_masks,
    step02_wind_raster_cap,
    step03_wind_municipality_csv_to_nc,
    step04_wind_municipality_cap,
)
from src.plugins.wind_processing.nexus_input import (
    step05_wind_turbine_placement,
    step06_wind_node_nc,
    step07_wind_node_nc_to_nexuse,
)
from src.plugins.wind_processing.tools import (
    step08_wind_node_nc_summary,
    step09_wind_node_nc_plots,
    step10_wind_capacity_potential,
    step11_wind_node_nc_comparison,
)

logger = logging.getLogger(__name__)

README_FIGURES_DIR = Path(__file__).parent / "figures"


# =============================================================================
# Module class
# =============================================================================

class WindDataProcessor(nexus_e_interface.Plugin):
    """Orchestrates the wind processing pipeline as a simulation.Module."""

    def __init__(self, parameters: dict, scenario: nexus_e_interface.Scenario = None):
        self.__settings = config_from_parameters(parameters)
        self._data_root = Path(self.__settings.path_to_data).resolve()
        self._capacity_map: dict[str, float] = {
            t.name: t.capacity_mw for t in self.__settings.turbines
        }
        self._validate_config()
        self._derive_paths()

    @classmethod
    def get_default_parameters(cls):
        return Config().__dict__

    # -------------------------------------------------------------------------
    # Validation
    # -------------------------------------------------------------------------

    def _validate_config(self) -> None:
        """Check run_tag, the folder settings and cf_cap; raise ValueError on a wrong one."""
        s = self.__settings
        for name in ("run_tag", "masks_version"):
            if not getattr(s, name).strip():
                raise ValueError(f"{name} must not be empty")
        if (self._data_root / s.wind_raster_uncapped_dir).resolve() == self._run_dir(
            s.wind_raster_capped_dir
        ).resolve():
            raise ValueError(
                "wind_raster_uncapped_dir must differ from wind_raster_capped_dir/<run_tag>, "
                "so the original rasters are never overwritten"
            )
        if (self._data_root / s.municipality_nc_uncapped_path).resolve() == self._run_dir(
            s.municipality_nc_capped_path
        ).resolve():
            raise ValueError(
                "municipality_nc_capped_path/<run_tag> must differ from "
                "municipality_nc_uncapped_path, so the uncapped NetCDFs are never overwritten"
            )
        if s.cf_cap <= CF_CAP_THRESHOLD:
            raise ValueError(
                f"cf_cap = {s.cf_cap} must be above the cap threshold "
                f"{CF_CAP_THRESHOLD}"
            )

    # -------------------------------------------------------------------------
    # Path derivation
    # -------------------------------------------------------------------------

    def _run_dir(self, base: str) -> Path:
        """Return <path_to_data>/<base>/<run_tag>, the folder of a run output below base."""
        return self._data_root / base / self.__settings.run_tag

    def _derive_paths(self) -> None:
        """Set the paths of the steps from the run tag, strgrid and the wind data year."""
        s = self.__settings
        strgrid = s.strgrid
        year = s.wind_data_year

        root = self._data_root
        strgrid_base = root / s.strgrid_path / strgrid

        # Step 1 -- combined masks (read by step 5)
        self._masks_combined_dir: Path = root / s.masks_combined_path / s.masks_version

        # Step 2 -- original and capped wind rasters
        self._raster_uncapped_dir: Path = root / s.wind_raster_uncapped_dir
        self._raster_capped_dir: Path = self._run_dir(s.wind_raster_capped_dir)

        # Steps 3 & 4 -- uncapped municipality NetCDF dir; steps 4 & 6 -- capped one
        self._muni_nc_dir: Path = root / s.municipality_nc_uncapped_path
        self._muni_nc_capped_dir: Path = self._run_dir(s.municipality_nc_capped_path)

        # Steps 5 & 6 -- placement GeoJSONs and validation folders
        self._geojson_dir: Path = self._run_dir(s.placement_geojson_path)
        self._placement_validation_dir: Path = self._run_dir(s.placement_validation_dir)
        self._node_validation_dir: Path = self._run_dir(s.node_nc_path_validation_dir)

        # Steps 3 & 6 -- node-mapping pickle
        self._node_mapping_pickle: Path = (
            strgrid_base / f"munis_to_nodes_{strgrid}.pickle"
        )

        # Step 7 -- nodeCodes xlsx
        self._node_codes_xlsx: Path = (
            strgrid_base / f"nodeCodes_{strgrid}.xlsx"
        )


        # Steps 6 & 7 -- node NetCDF
        self._node_nc_dir: Path = (
            self._run_dir(s.nexus_path_nc_folder) / strgrid / TURBINE_FOLDER_NAME
        )

        # Step 7 -- Nexus-e CSV output
        self._nexus_csv_dir: Path = (
            self._run_dir(s.nexus_csv_path) / strgrid / TURBINE_FOLDER_NAME
        )

        # Step 5 -- high-spatial wind raster
        self._wind_raster: Path = self._resolve_wind_raster(
            s.wind_placement_tif or str(year)
        )

        # Steps 8 to 11 -- analysis output
        self._analysis_dir: Path = self._run_dir(s.analysis_path)

    def _resolve_wind_raster(self, raster_key: str) -> Path:
        """Return the wind raster file of a year or label in wind_raster_files.

        Raises ValueError if raster_key is not in wind_raster_files.
        """
        s = self.__settings
        if raster_key not in s.wind_raster_files:
            raise ValueError(
                f"No wind raster for '{raster_key}' in wind_raster_files; "
                f"known: {', '.join(s.wind_raster_files)}"
            )
        return self._raster_capped_dir / s.wind_raster_files[raster_key]

    def _resolve_selected_masks(self) -> list[str]:
        s = self.__settings
        if s.selected_masks:
            return list(s.selected_masks)
        masks_dir = self._masks_combined_dir
        tifs = sorted(masks_dir.glob("*.tif"))
        if not tifs:
            raise FileNotFoundError(
                f"No .tif files found in masks_combined_path: {masks_dir}"
            )
        return [f.stem for f in tifs]

    # -------------------------------------------------------------------------
    # Helpers
    # -------------------------------------------------------------------------

    def _turbine_types(self) -> list[str]:
        """Return the names of the turbines with a landscape zone, the ones that are placed."""
        return [t.name for t in self.__settings.turbines if t.landscape_zone is not None]

    def _get_placement_id(self) -> str:
        """Return the suffix of the placement GeoJSON names (steps 5 and 6).

        "windatlas" in wind atlas mode, else the placement raster label or the wind data year.
        """
        s = self.__settings
        if s.use_wind_atlas:
            return WIND_ATLAS_FOLDER_NAME
        return s.wind_placement_tif or str(s.wind_data_year)

    def _get_nc_years(self) -> list[int]:
        """Return the profile years of the node NetCDF files: node_nc_years, else wind_data_year."""
        s = self.__settings
        return list(s.node_nc_years) if s.node_nc_years else [s.wind_data_year]

    def _get_mode_dir(self, base_dir: Path) -> Path:
        """Return base_dir, or its wind atlas sub-folder in wind atlas mode (steps 5 to 7)."""
        if self.__settings.use_wind_atlas:
            return base_dir / WIND_ATLAS_FOLDER_NAME
        return base_dir

    # -------------------------------------------------------------------------
    # Public entry point
    # -------------------------------------------------------------------------

    def run(self) -> None:
        """Run the actions whose run_* setting is true, in the order 1 to 11."""
        s = self.__settings
        logger.info("=" * 70)
        logger.info("WindDataProcessor: starting")
        logger.info("=" * 70)

        actions = [
            (1, "wind masks", s.run_masks, self._run_masks),
            (2, "capped wind rasters", s.run_raster_cap, self._run_raster_cap),
            (3, "municipality CSV -> NetCDF", s.run_municipality_csv, self._run_municipality_csv),
            (4, "cap the municipality NetCDFs", s.run_municipality_cap, self._run_municipality_cap),
            (5, "turbine placement", s.run_placement, self._run_placement),
            (6, "node NetCDF", s.run_node_nc, self._run_node_nc),
            (7, "node NetCDF -> Nexus-e CSV", s.run_node_nc_to_nexus, self._run_node_nc_to_nexus),
            (8, "node NetCDF summary", s.run_node_nc_summary, self._run_node_nc_summary),
            (9, "node NetCDF plots", s.run_node_nc_plots, self._run_node_nc_plots),
            (10, "capacity potential", s.run_capacity_potential, self._run_capacity_potential),
            (11, "node NetCDF comparison", s.run_node_nc_comparison, self._run_node_nc_comparison),
        ]
        for number, title, enabled, action in actions:
            if enabled:
                logger.info("--- Step %d: %s ---", number, title)
                action()

        logger.info("=" * 70)
        logger.info("WindDataProcessor: complete")
        logger.info("=" * 70)

    # -------------------------------------------------------------------------
    # Step implementations
    # -------------------------------------------------------------------------

    def _run_masks(self) -> None:
        """Step 1: write the combined masks of combined_masks_pairs."""
        s = self.__settings
        config_dict = {
            "paths": {
                "masks_biodiversity_path": str(self._data_root / s.masks_biodiversity_path),
                "masks_landscape_path": str(self._data_root / s.masks_landscape_path),
                "masks_combined_path": str(self._masks_combined_dir),
            },
            "processing": {
                "log_level": STEP_LOG_LEVEL,
                "epsg": s.masks_epsg,
                "combined_masks_pairs": s.combined_masks_pairs,
            },
        }
        step01_wind_masks.main(config_dict)

    def _run_raster_cap(self) -> None:
        """Step 2: write the capped wind rasters and the mean of the 2018 and 2019 ones."""
        s = self.__settings
        raster_files = s.wind_raster_files
        processing = {
            "log_level": STEP_LOG_LEVEL,
            "cf_cap": s.cf_cap,
            "raster_files": [
                name for key, name in raster_files.items() if key != MEAN_RASTER_KEY
            ],
        }
        if MEAN_RASTER_KEY in raster_files:
            processing["mean"] = {
                "inputs": [raster_files[key] for key in INPUT_RASTER_KEYS],
                "output": raster_files[MEAN_RASTER_KEY],
            }
        config_dict = {
            "paths": {
                "input_dir": str(self._raster_uncapped_dir),
                "output_dir": str(self._raster_capped_dir),
            },
            "processing": processing,
        }
        step02_wind_raster_cap.main(config_dict)

    def _run_municipality_csv(self) -> None:
        """Convert the municipality CSVs to one NetCDF and summary Excel per turbine type.

        A test run (test_municipality_csv) writes to the debug folder. An existing NetCDF
        is kept unless overwrite_municipality_nc is set; its summary Excel is rebuilt.
        """
        s = self.__settings
        year = s.wind_data_year
        n_hours = HOURS_PER_LEAP_YEAR if calendar.isleap(year) else HOURS_PER_YEAR
        turbine_types = self._turbine_types()
        if s.test_municipality_csv:
            municipality_nc_dir = self._muni_nc_dir / DEBUG_FOLDER_NAME
        else:
            municipality_nc_dir = self._muni_nc_dir

        for turbine_type in turbine_types:
            output_nc_file_name = MUNICIPALITY_NC_FILE_NAME.format(
                year=year, turbine_type=turbine_type
            )
            output_nc = municipality_nc_dir / output_nc_file_name

            if output_nc.exists() and not s.overwrite_municipality_nc:
                logger.info(
                    "Keeping existing %s (overwrite_municipality_nc = false); "
                    "rebuilding its summary Excel", output_nc
                )
                self._write_municipality_summary(output_nc, turbine_type, year)
                continue

            csv_base_dir = (
                self._data_root / s.municipality_csv_path
                / f"municipalities_{year}" / turbine_type
            )
            dataset_name = csv_base_dir.name
            capacity_mw = self._capacity_map[turbine_type]

            config_dict = {
                "turbine": {"capacity_MW": capacity_mw},
                "time": {"n_hours": n_hours, "year": year},
                "datasets": {"current": dataset_name},
                "paths": {
                    "csv_base_dir": str(csv_base_dir.parent),
                    "municipality_nc_dir": str(municipality_nc_dir),
                    "output_nc_filename": output_nc_file_name,
                    "node_mapping_file": str(self._node_mapping_pickle),
                },
                "processing": {
                    "log_level": STEP_LOG_LEVEL,
                    "test_municipality_csv": s.test_municipality_csv,
                },
            }
            step03_wind_municipality_csv_to_nc.main(config_dict)

    def _run_municipality_cap(self) -> None:
        """Step 4: write capped copies of the municipality NetCDFs of the node NetCDF years.

        WIND-TOPO mode only; step 6 reads these files.
        """
        s = self.__settings
        if s.use_wind_atlas:
            logger.info("Wind atlas mode: the municipality NetCDFs are not capped")
            return
        config_dict = {
            "time": {"years": self._get_nc_years()},
            "paths": {
                "input_dir": str(self._muni_nc_dir),
                "output_dir": str(self._muni_nc_capped_dir),
            },
            "processing": {
                "log_level": STEP_LOG_LEVEL,
                "cf_cap": s.cf_cap,
                "turbine_types": self._turbine_types(),
            },
        }
        step04_wind_municipality_cap.main(config_dict)

    @staticmethod
    def _write_municipality_summary(nc_path: Path, turbine_type: str, year: int) -> None:
        """Write the summary Excel of an existing municipality NetCDF next to it."""
        from src.plugins.wind_processing.preprocessing.step03_wind_municipality_csv_to_nc import (
            MunicipalityWindDataProcessor,
        )
        from src.plugins.wind_processing.common.wind_municipality_summary import (
            save_summary_excel,
        )

        processor = MunicipalityWindDataProcessor.from_netcdf_processor(str(nc_path))
        summary_name = MUNICIPALITY_SUMMARY_FILE_NAME.format(turbine_type=turbine_type, year=year)
        save_summary_excel(processor, str(nc_path.parent / summary_name))

    def _run_placement(self) -> None:
        """Step 5: place turbines on the selected masks and write one GeoJSON per mask."""
        s = self.__settings
        masks = self._resolve_selected_masks()
        cf_lookup_rasters = {
            str(y): str(self._resolve_wind_raster(str(y)))
            for y in self._get_nc_years()
        }
        geojson_out = self._get_mode_dir(self._geojson_dir)
        validation_out = self._get_mode_dir(self._placement_validation_dir)
        config_dict = {
            "turbines": [t.to_dict() for t in s.turbines],
            "masks": {
                "folder_mask": str(self._masks_combined_dir),
                "placement_masks": masks,
            },
            "paths": {
                "output_geojson_dir": str(geojson_out),
                "output_validation_dir": str(validation_out),
                "gdf_municipalities": str(
                    self._data_root / s.placement_path_gdf_municipalities
                ),
                "wind_high_spatial": str(self._wind_raster),
                "cf_lookup_rasters": cf_lookup_rasters,
            },
            "processing": {
                "CF_threshold": s.placement_cf_threshold,
                "wind_data_year": s.wind_data_year,
                "placement_id": self._get_placement_id(),
                "log_level": STEP_LOG_LEVEL,
                "use_wind_atlas": s.use_wind_atlas,
            },
        }
        config_dict["paths"]["wind_atlas_cf_tif_paths"] = {
            entry["turbine"]: str(Path(s.wind_atlas_cf_tif_dir) / entry["atlas_tif_name"])
            for entry in s.wind_atlas_turbine_map
        }
        config_dict["paths"]["landscape_types_tif"] = str(
            self._data_root / s.landscape_types_tif_path
        )
        step05_wind_turbine_placement.main(config_dict)

    def _get_node_nc_config(self, year: int, node_nc_dir: Path) -> dict:
        """Return the step06_wind_node_nc config of one profile year for a normal run (no plots-only)."""
        s = self.__settings
        turbine_types = self._turbine_types()
        geojson_dir = self._get_mode_dir(self._geojson_dir)
        return {
            "time": {"year": year},
            "processing": {
                "log_level": STEP_LOG_LEVEL,
                "turbine_capacity_map": {t: self._capacity_map[t] for t in turbine_types},
                "nc_files": [],
                "selected_masks": s.selected_masks,
                "placement_year": self._get_placement_id(),
                "use_wind_atlas": s.use_wind_atlas,
            },
            "paths": {
                "folder_placement": str(geojson_dir),
                "municipality_nc_base_dir": str(
                    self._muni_nc_dir if s.use_wind_atlas else self._muni_nc_capped_dir
                ),
                "node_mapping_file": str(self._node_mapping_pickle),
                "node_nc_dir": str(node_nc_dir),
                "validation_dir": str(self._node_validation_dir),
            },
        }

    def _run_node_nc(self) -> None:
        """Step 6: write the node NetCDF files of each profile year."""
        node_nc_dir = self._get_mode_dir(self._node_nc_dir)
        for year in self._get_nc_years():
            config_dict = self._get_node_nc_config(year, node_nc_dir)
            step06_wind_node_nc.main(config_dict)

    def _run_node_nc_to_nexus(self) -> None:
        """Step 7: write gens.csv and profiles.csv for Nexus-e from the node NetCDF files."""
        s = self.__settings
        config_dict = {
            "node_nc": {
                "nc_folder": str(self._get_mode_dir(self._node_nc_dir)),
            },
            "output": {
                "nexus_csv_dir": str(self._get_mode_dir(self._nexus_csv_dir)),
            },
            "costs": {
                "scenario": s.nexus_cost_scenario,
                "technology": s.nexus_cost_technology,
                "size": s.nexus_cost_size,
            },
            "templates": {
                "template_file_gensTemplate": str(
                    self._data_root / s.nexus_path_template_gens
                ),
                "template_file_node_codes": str(self._node_codes_xlsx),
            },
            "processing": {"log_level": STEP_LOG_LEVEL},
            "years": s.nexus_years,
            "end_years": {str(k): v for k, v in s.nexus_end_years.items()},
        }
        step07_wind_node_nc_to_nexuse.main(config_dict)

    def _run_node_nc_summary(self) -> None:
        """Step 8: write the summary Excel of the node NetCDF files of the run."""
        config_dict = {
            "paths": {
                "nc_dir": str(self._get_mode_dir(self._node_nc_dir)),
                "output_dir": str(self._analysis_dir),
            },
            "processing": {"log_level": STEP_LOG_LEVEL},
        }
        step08_wind_node_nc_summary.main(config_dict)

    def _run_node_nc_plots(self) -> None:
        """Step 9: plot the newest summary Excel of the analysis folder.

        The fixed-name copies for the README go to README_FIGURES_DIR when
        plots_update_readme_figures is set.
        """
        paths = {"analysis_dir": str(self._analysis_dir)}
        if self.__settings.plots_update_readme_figures:
            paths["readme_figures_dir"] = str(README_FIGURES_DIR)
        config_dict = {"paths": paths, "processing": {"log_level": STEP_LOG_LEVEL}}
        step09_wind_node_nc_plots.main(config_dict)

    def _run_capacity_potential(self) -> None:
        """Step 10: write the capacity potential CSV of the placement GeoJSONs of the run."""
        s = self.__settings
        config_dict = {
            "paths": {
                "geojson_dir": str(self._get_mode_dir(self._geojson_dir)),
                "cantons_path": str(self._data_root / s.cantons_shapefile_path),
                "municipalities_path": str(self._data_root / s.placement_path_gdf_municipalities),
                "output_dir": str(self._analysis_dir),
            },
            "processing": {"log_level": STEP_LOG_LEVEL},
        }
        step10_wind_capacity_potential.main(config_dict)

    def _run_node_nc_comparison(self) -> None:
        """Step 11: compare the WIND-TOPO node NetCDF files with those of the wind atlas run."""
        config_dict = {
            "paths": {
                "nc_dir": str(self._node_nc_dir),
                "output_dir": str(self._analysis_dir),
            },
            "processing": {"log_level": STEP_LOG_LEVEL},
        }
        step11_wind_node_nc_comparison.main(config_dict)
