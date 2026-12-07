"""
Module: wind_config
Author: Jara Späte

Description:
Settings of the wind processing pipeline: the Config dataclass of the wind_data_processor
module parameters (modules_playlists/wind_data_processor.toml, on top of the Config field
defaults below) and their loader.
"""

from dataclasses import MISSING, dataclass, field, fields


@dataclass(frozen=True)
class Turbine:
    """One turbine type of the `turbines` setting.

    band : int | None
        Band of the turbine in the wind raster; None when the raster has no band for it.
    landscape_zone : int | None
        Zone value in the landscape types raster; None when the turbine is not placed.
    """

    name: str
    capacity_mw: float
    rotor_diameter_m: float
    band: int | None = None
    landscape_zone: int | None = None

    @classmethod
    def from_dict(cls, entry: dict) -> "Turbine":
        """Return the Turbine of a TOML entry; raise ValueError naming the missing keys."""
        required = [f.name for f in fields(cls) if f.default is MISSING]
        missing = [key for key in required if key not in entry]
        if missing:
            raise ValueError(
                f"Turbine {entry.get('name', entry)!r} is missing: {', '.join(missing)}"
            )
        known = {f.name for f in fields(cls)}
        return cls(**{key: value for key, value in entry.items() if key in known})

    def to_dict(self) -> dict:
        """Return the TOML entry of the turbine; unset band and landscape_zone are left out."""
        return {key: value for key, value in vars(self).items() if value is not None}


@dataclass(kw_only=True)
class Config:
    """All parameters for the wind processing pipeline.

    Every field without a default must have a value in modules_playlists/wind_data_processor.toml
    (the settings of one run); every other field defaults to the value below it, which the
    playlist may override per key. Relative paths are resolved against path_to_data.
    """

    # ── Step flags (one per step, run in the order of the numbers) ───────────
    run_masks: bool
    """Combine biodiversity and landscape scenario TIFFs into combined wind masks (step 1).
    Usually run once manually."""

    run_raster_cap: bool
    """Write the capped wind rasters and their 2018/2019 mean (step 2)."""

    run_municipality_csv: bool
    """Convert municipality CSV profiles to NetCDF (step 3)."""

    run_municipality_cap: bool
    """Write capped copies of the municipality NetCDFs (step 4)."""

    run_placement: bool
    """Place turbines on mask TIFFs (step 5). Usually run once manually."""

    run_node_nc: bool
    """Aggregate turbine placements to node-level NetCDF (step 6)."""

    run_node_nc_to_nexus: bool
    """Export node NetCDF to Nexus-e gens/profiles CSV (step 7)."""

    run_node_nc_summary: bool
    """Write the summary Excel of the node NetCDF files (step 8)."""

    run_node_nc_plots: bool
    """Plot the newest summary Excel of analysis_path (step 9)."""

    run_capacity_potential: bool
    """Write the capacity potential CSV of the placement GeoJSONs (step 10)."""

    run_node_nc_comparison: bool
    """Compare the WIND-TOPO and wind atlas node NetCDF files (step 11)."""

    # ── Run ────────────────────────────────────────────────────────────────
    run_tag: str
    """Name of the run. Every output folder is <base>/<run_tag>, so a new tag keeps the
    outputs of earlier runs."""

    masks_version: str
    """Version of the combined masks: their folder is <masks_combined_path>/<masks_version>."""

    # ── Turbine definitions ───────────────────────────────────────────────────
    turbines: list[Turbine] = field(default_factory=lambda: [
        Turbine("enercon_e160_5500", 5.5, 160, band=2, landscape_zone=1),
        Turbine("enercon_e138_4200", 4.2, 138, band=3, landscape_zone=2),
        Turbine("leitwind_ltw90_2000", 2.0, 90, band=1, landscape_zone=3),
        Turbine("enercon_e92_2350kW_98m", 2.35, 92),
    ])
    """Turbine types placed and/or aggregated by the pipeline."""

    landscape_types_tif_path: str = (
        "landscape_types_wind_turbines/landscape_types_wind_turbines/landscape_types_50m_grid.tif"
    )
    """Landscape types raster; its zone values select the turbine type per pixel (the
    landscape_zone of the turbines)."""

    # ── Key parameters ───────────────────────────────────────────────────────
    strgrid: str
    """Strategic grid version. Options: "strgrid2017", "strgrid2040"."""

    wind_data_year: int
    """Year of wind data. Options: 2016, 2018, 2019."""

    cf_cap: float
    """Soft cap of the CF (annual mean CF, 0-1; above wind_constants.CF_CAP_THRESHOLD).
    Step 4 scales the municipality profiles with it; step02_wind_raster_cap writes the capped
    rasters."""

    selected_masks: list[str]
    """Stems of the combined masks that steps 5 and 6 process; empty: all in masks_combined_path."""

    combined_masks_pairs: list[dict] = field(default_factory=lambda: [
        {"name": "base", "biodiversity": "CH3Div_pa_current_adjusted", "landscape": "wind_base"},
        {"name": "forest_fff", "biodiversity": "CH3Div_pa_current_adjusted",
         "landscape": "wind_base_forest_fff"},
        {"name": "30land", "biodiversity": "CH3Div_pa_current_adjusted",
         "landscape": "wind_base_lsc30"},
        {"name": "30land_forest_fff", "biodiversity": "CH3Div_pa_current_adjusted",
         "landscape": "wind_base_lsc30_forest_fff"},
        {"name": "30bio", "biodiversity": "CH3Div_pa_target_adjusted", "landscape": "wind_base"},
        {"name": "30bio_30land", "biodiversity": "CH3Div_pa_target_adjusted",
         "landscape": "wind_base_lsc30"},
        {"name": "30bio_30land_forest_fff", "biodiversity": "CH3Div_pa_target_adjusted",
         "landscape": "wind_base_lsc30_forest_fff"},
    ])
    """The (biodiversity, landscape) pairs of step 1, each written as <name>.tif. Each entry
    is a dict with keys "name", "biodiversity", "landscape"."""

    node_nc_years: list[int]
    """Years of the profiles in the node NetCDF (steps 5/6); empty: wind_data_year."""

    wind_raster_uncapped_dir: str = "high-spatial-resolution"
    """Folder of the original wind rasters that step 2 caps; the capped copies go to
    <wind_raster_capped_dir>/<run_tag>. Must differ from it."""

    # ── Step 1: wind masks ───────────────────────────────────────────────────
    masks_biodiversity_path: str = "biodiversity_scenarios/CH3Div_pa_simulations_v1.1"
    """Base folder of the biodiversity scenario rasters of step 1."""

    masks_landscape_path: str = "landscape_scenarios/2026-11-16_szenarien_SSWE_v2"
    """Base folder of the landscape scenario rasters of step 1."""

    masks_epsg: str = "EPSG:4326"
    """CRS of the combined masks written by step 1."""

    # ── Paths ────────────────────────────────────────────────────────────────
    path_to_data: str
    """Base folder of the relative data paths (absolute, or relative to the repository root)."""

    # ── Steps 3 to 6 ─────────────────────────────────────────────────────────
    masks_combined_path: str = "combined_mask"
    """Base of the combined masks of step 1 (<base>/<masks_version>)."""

    municipality_csv_path: str = "municipality_csv"
    """Base folder for municipality CSV data. Sub-folder used:
    <municipality_csv_path>/municipalities_<year>/<turbine_type>."""

    municipality_nc_uncapped_path: str = "municipality_nc"
    """Base folder for the uncapped municipality NetCDFs of step 3 (input of step 4).
    Files: municipality_nc_<year>_<turbine_type>.nc."""

    municipality_nc_capped_path: str = "municipality_nc"
    """Base of the capped municipality NetCDFs of step 4, which step 6 reads in WIND-TOPO
    mode (the wind atlas mode reads municipality_nc_uncapped_path). Must differ from
    municipality_nc_uncapped_path."""

    test_municipality_csv: bool
    """A test run of step 3 writes to the debug folder instead of municipality_nc_uncapped_path."""

    overwrite_municipality_nc: bool
    """Step 3 overwrites an existing municipality NetCDF instead of only rebuilding its
    summary Excel."""

    strgrid_path: str = "strgrid"
    """Base folder of the strategic grid files (node-mapping pickle, nodeCodes Excel)."""

    placement_geojson_path: str = "turbine_placement/geojson"
    """Base of the turbine GeoJSONs of step 5."""

    placement_validation_dir: str = "validation/turbine_placement"
    """Base of the validation Excel of step 5."""

    placement_path_gdf_municipalities: str = "municipality_shp/municipality_shp.shp"
    """Municipality shapefile used by step 5 for per-municipality placement statistics."""

    wind_raster_capped_dir: str = "high-spatial-resolution"
    """Base of the capped wind rasters of step 2."""

    wind_raster_files: dict[str, str] = field(default_factory=lambda: {
        "2016": "wind_high_spatial_jerome_dujardin_mask_2016_cf_1turbines.tif",
        "2018": "wind_high_spatial_marc_reusser_mask_2018_cf_3turbines.tif",
        "2019": "wind_high_spatial_marc_reusser_mask_2019_cf_3turbines.tif",
        "mean_2018_2019": "wind_high_spatial_marc_reusser_mask_mean_2018_2019_cf_3turbines.tif",
    })
    """Wind raster file in <wind_raster_capped_dir>/<run_tag> per year or label
    (e.g. "2019", "mean_2018_2019")."""

    placement_cf_threshold: float
    """Smallest CF of a cell that can hold a turbine (CF >= threshold). With a raster that has
    minimum bands (mean_2018_2019) the minimum CF over the years must reach it too."""

    nexus_path_nc_folder: str = "node_nc"
    """Base of the node NetCDF of step 6. Output folder:
    <nexus_path_nc_folder>/<run_tag>/<strgrid>/combined_turbines/."""

    node_nc_path_validation_dir: str = "validation/node_nc"
    """Base of the matching validation Excel of step 6."""

    # ── Steps 8 to 11: analysis ──────────────────────────────────────────────
    cantons_shapefile_path: str = "canton_shp/swissBOUNDARIES3D_1_5_TLM_KANTONSGEBIET.shp"
    """swissBOUNDARIES3D KANTONSGEBIET shapefile of the capacity potential (step 10)."""

    analysis_path: str = "analysis"
    """Base of the Excel and CSV files and the plots of steps 8 to 11."""

    plots_update_readme_figures: bool = False
    """Also write the fixed-name copies (*_latest.png) of the step 9 plots to the figures folder
    of the module, for the README."""

    # ── Step 7: node NetCDF to Nexus-e CSV ───────────────────────────────────
    nexus_csv_path: str = "nexuse_output_csv"
    """Base of the Nexus-e CSV output of step 7 (same sub-folders as the node NetCDF)."""

    nexus_path_template_gens: str = "nexuse_templates/gensTemplate.csv"
    """Template of the gens.csv written by step 7."""

    nexus_years: list[int]
    """Years written to the Nexus-e gens/profiles CSV of step 7."""

    nexus_end_years: dict[str, int]
    """End year of each start year of nexus_years, as {"<start_year>": end_year}."""

    nexus_cost_scenario: str
    """Investment cost scenario of step 7. Options: "Low", "Reference", "High"."""

    nexus_cost_technology: str = "WindOn"
    """Technology key of the investment cost rows in update_inv_costs/cost_data."""

    nexus_cost_size: str = ""
    """Size key of the investment cost rows in update_inv_costs/cost_data."""

    # ── Wind Atlas mode ──────────────────────────────────────────────────────
    use_wind_atlas: bool
    """Use the wind atlas CF rasters instead of WIND-TOPO for steps 5 to 7."""

    wind_atlas_cf_tif_dir: str = "path_to_windatlas_file"
    """Folder of the wind atlas CF rasters named in wind_atlas_turbine_map."""

    wind_atlas_turbine_map: list[dict] = field(default_factory=lambda: [
        {"turbine": "enercon_e160_5500", "atlas_tif_name": "wind_atlas_cf_enercon_e141_4200.tif"},
        {"turbine": "enercon_e138_4200", "atlas_tif_name": "wind_atlas_cf_enercon_e141_4200.tif"},
        {"turbine": "leitwind_ltw90_2000",
         "atlas_tif_name": "wind_atlas_cf_leitwind_ltw90_2000.tif"},
        {"turbine": "enercon_e92_2350kW_98m", "atlas_tif_name": "wind_atlas_cf_enercon_e92_2350.tif"},
    ])
    """Wind atlas CF raster file (in wind_atlas_cf_tif_dir) per turbine name."""

    # ── Optional settings (None when absent from the playlist) ───────────────
    wind_placement_tif: str | None = None
    """Key in wind_raster_files of the raster used for placement (e.g. "mean_2018_2019");
    None: the raster of wind_data_year."""


def config_from_parameters(parameters: dict) -> Config:
    """Return the Config of the playlist parameters on top of the Config field defaults.

    A key of the parameters overrides the default of the matching field; unknown keys are
    ignored. An overridden `turbines` entry's dicts become Turbine objects. Raises ValueError
    naming every setting without a default that is missing from parameters, or every required
    turbine key missing from an overridden entry.
    """
    config_fields = fields(Config)
    missing = [
        f.name for f in config_fields
        if f.default is MISSING and f.default_factory is MISSING and f.name not in parameters
    ]
    if missing:
        raise ValueError(
            f"Missing settings for wind_data_processor: {', '.join(missing)}. Set them in "
            f"modules_playlists/wind_data_processor.toml."
        )
    known = {f.name for f in config_fields}
    values = {key: value for key, value in parameters.items() if key in known}
    if "turbines" in values:
        values["turbines"] = [Turbine.from_dict(entry) for entry in values["turbines"]]
    return Config(**values)
