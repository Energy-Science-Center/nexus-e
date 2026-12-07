# wind_data_processor

Orchestrates the wind processing — from raw spatial masks and municipal CSV profiles to Nexus-e-ready `gens.csv` and `profiles.csv` files, and the analysis of the results.
**Input settings**: `modules_playlists/wind_data_processor.toml`

---

## 1. Quick Start (1 min)

Set the playlist in `config.toml`:

```toml
[modules]
playlist_name = "wind_data_processor"
```

Then run from the project root:

```bash
python .\nexus_e\app.py
```

**Settings.** `modules_playlists/wind_data_processor.toml` holds what changes per run. Everything else (turbines, mask pairs, wind raster files, wind atlas files, folder names, cost technology) defaults to the value declared on the matching field of `Config` in `common/wind_config.py`, which the playlist may override per key; a key without a default that is missing from the playlist stops the run with an error naming it. Only `wind_placement_tif` may be left out. `Config`'s fields and their docstrings describe every key.

**Keys of the playlist:**

```toml
path_to_data  = "..."            # base folder of all relative paths
run_tag       = "your-run-tag"     # every output folder is <base>/<run_tag>
masks_version = "your-mask-tag"     # the combined masks lie in combined_mask/<masks_version>
strgrid        = "strgrid2017"   # options: strgrid2017 | strgrid2040
wind_data_year = 2019            # options: 2016 | 2018 | 2019
```

Further per-run keys: `wind_placement_tif`, `node_nc_years`, `selected_masks`, `cf_cap`, `placement_cf_threshold`, `use_wind_atlas`, `nexus_years`, `nexus_end_years`, `nexus_cost_scenario` (`Low`, `Reference` or `High`), `overwrite_municipality_nc`, `test_municipality_csv`.

**Enable the actions you want to run** (one flag per action, all 11 are listed in section 4; the orchestrator starts the enabled ones in the order of their numbers):

```toml
run_masks              = false  # Step 1  – combine bio + landscape TIFFs
run_raster_cap         = false  # Step 2  – capped wind rasters + 2018/2019 mean
run_municipality_csv   = false  # Step 3  – CSV profiles -> municipality NetCDF
run_municipality_cap   = false  # Step 4  – capped copies of the municipality NetCDFs
run_placement          = false  # Step 5  – place turbines on mask TIFFs
run_node_nc            = true   # Step 6  – aggregate to node-level NetCDF
run_node_nc_to_nexus   = true   # Step 7  – export gens.csv + profiles.csv
run_node_nc_summary    = false  # Step 8  – summary Excel of the node NetCDF files
run_node_nc_plots      = false  # Step 9  – plots of the newest summary Excel
run_capacity_potential = false  # Step 10 – capacity potential CSV
run_node_nc_comparison = false  # Step 11 – WIND-TOPO vs wind atlas Excel
```

Steps 1 to 5 are usually run **once** (data preparation). Steps 6 and 7 are run regularly for each scenario combination, steps 8 to 11 after them.

**Mask filtering** — these lists control which masks are processed at each stage.

| Parameter | Stage | Effect |
|---|---|---|
| `combined_masks_pairs = [...]` | Step 1 | The (biodiversity, landscape) pairs, each written as `<name>.tif` |
| `selected_masks = [...]` | Steps 5 and 6 | Process only these combined masks; `[]` = all `.tif` files in `masks_combined_path` |

`combined_masks_pairs` takes an array of `{ name, biodiversity, landscape }` tables, e.g.:

```toml
combined_masks_pairs = [
    { name = "base",   biodiversity = "CH3Div_pa_current_adjusted", landscape = "Wind_Base" },
    { name = "30_bio", biodiversity = "CH3Div_pa_target_adjusted",  landscape = "Wind_Base" },
]
```

---

## 2. Input Datasets

All input datasets were produced externally and are used here without modification. This section covers:

1. **Landscape exclusion masks** — binary masks encoding which areas are excluded based on legal, technical, and landscape protection criteria (roads, infrastructure, UNESCO, BLN, etc.)
2. **Biodiversity exclusion masks** — binary masks encoding biodiversity-protected areas under current and target protection scenarios
3. **Wind data (WIND-TOPO)** — high-spatial-resolution CF rasters and hourly capacity factor profiles per municipality, for years 2016, 2018, and 2019, produced by Jérôme Dujardin

### Landscape exclusion masks

Produced by Marc Reusser within the Speed2Zero project. Define areas where wind installations are excluded based on legal, technical, and landscape protection criteria. Files: `data/landscape_scenarios/2026-11-16_szenarien_SSWE_v2/` (`wind_base`, `wind_base_lsc30`, `wind_base_forest_fff`, `wind_base_lsc30_forest_fff`).

All scenarios start from a **BASE** layer that excludes:
- Roads and grid infrastructure (3D distance > 5 km)
- Unsuitable terrain (SSWE classification, moderate-to-steep slopes)
- Biodiversity-protected areas
- Sites with a mean capacity factor below 0.1

Three additional scenarios progressively add landscape protection zones on top of the BASE. 


> The landscape masks are used as-is by the wind processing. The logic for combining them with the biodiversity masks into a single binary exclusion raster is described in **Step 1** of the Pipeline section.

### Biodiversity exclusion masks

The biodiversity masks are based on Adde et al. (2025, bioRxiv, [DOI: 10.1101/2025.06.10.657334](https://doi.org/10.1101/2025.06.10.657334)), which develops spatial biodiversity indicators for Switzerland using three metrics: **Complementarity**, **Extinction Risk**, and **Ecological Connectivity**.

The dataset comes in two variants — **unadjusted** and **adjusted** — and we use the **adjusted** version. The adjustment corrects for observation bias: species occurrence data tends to over-represent areas with high human activity (cities, roads, recreational areas) as more people are present to record sightings, not because biodiversity is genuinely higher there. The adjusted dataset accounts for this detection bias to produce a more accurate spatial representation of actual biodiversity.

Two protection scenarios are available:

| Scenario | Protected area (% CH) | Description |
|---|---|---|
| `CH3Div_pa_current_adjusted` | 13.6 % | Current official protection status |
| `CH3Div_pa_target_adjusted` | 30 % | UN 30×30 biodiversity target |

Wind turbines are excluded from all biodiversity-protected pixels. Files: `data/biodiversity_scenarios/`.

### Wind data (WIND-TOPO)

Both the high-spatial-resolution rasters and the municipal capacity factor profiles were produced by Jérôme Dujardin (EPFL) using the [WIND-TOPO](https://code.wsl.ch/dujardin/wind-topo) model ([Dujardin et al. 2021](https://doi.org/10.1016/j.apenergy.2021.117303)). The municipality CSV files were computed privately by Jérôme Dujardin for this project. Data are available for three meteorological years: **2016, 2018, and 2019**.


**High-spatial-resolution rasters.** Gridded CF maps across Switzerland, used in Step 5 to locate and rank turbine placement pixels.

- **2016** — 1 band. File: `wind_high_spatial_jerome_dujardin_mask_2016_cf_1turbines.tif`
- **2018/2019** — 3 bands, one per turbine type (`band` in `turbines`). File: `wind_high_spatial_marc_reusser_mask_{year}_cf_3turbines.tif`
- **Mean of 2018 and 2019** — written by step 2 (`step02_wind_raster_cap`), 6 bands: bands 1 to 3 the mean CF of the two years, bands 4 to 6 their minimum CF, each in the turbine order of the yearly files (see step 2). Select it with `wind_placement_tif = "mean_2018_2019"`.

The 2016 dataset was produced with stricter wind exclusion zones especially related to distance of houses, resulting in more areas with no data coverage. The 2018/2019 datasets use a less restrictive exclusion approach, opening up many previously excluded areas.

**Municipal CF profiles.** Hourly capacity factor profiles and installed capacity estimates per Swiss municipality, stratified into 5 cumulative bins ordered from best (bin 0, top 20% sites) to all sites (bin 4, 100%). Each municipality is provided in two optimisation perspectives:

- `annual_opti` — bins ranked by annual CF (maximises annual yield)
- `winter_opti` — bins ranked by winter CF (maximises Jan–Mar + Oct–Dec yield)

Together, these two perspectives represent the full potential of a municipality. In the processing, both are used as a combined pool of candidate profiles, and the one whose mean CF is closest to a placed turbine's raster CF is selected — without distinguishing which optimisation direction it came from.

For both datasets, the available turbine types per year are:

| Year | Turbine (`name` in `turbines`) | Capacity | Raster band |
|---|---|---|---|
| 2016 | `enercon_e92_2350kW_98m` | 2,350 kW (98 m hub height) | 1 (single) |
| 2018, 2019 | `leitwind_ltw90_2000` | 2,000 kW | 1 |
| 2018, 2019 | `enercon_e160_5500` | 5,500 kW | 2 |
| 2018, 2019 | `enercon_e138_4200` | 4,200 kW | 3 |

Folder structure: `data/municipality_csv/municipalities_{year}/{turbine_type}/`

---

## 3. Turbines

The `turbines` list in the TOML defines every turbine type once: `name`, `capacity_mw`, `rotor_diameter_m`, `band` (band in the wind raster) and `landscape_zone` (zone value in the landscape types raster, `landscape_types_tif_path`). Each pixel gets the turbine type of its landscape zone; only turbines with a `landscape_zone` are placed. The node NetCDF and Nexus-e outputs hold all turbine types of a mask in one file and go to the folder `combined_turbines`. (Provided by Marc Reusser)

---

## 4. Actions (5 min)

| Step | Flag | Module | Input | Output |
|---|---|---|---|---|
| 1 | `run_masks` | `preprocessing/step01_wind_masks` | bio TIFFs + landscape TIFFs | combined mask TIFFs |
| 2 | `run_raster_cap` | `preprocessing/step02_wind_raster_cap` | wind rasters (originals) | capped rasters + 2018/2019 mean |
| 3 | `run_municipality_csv` | `preprocessing/step03_wind_municipality_csv_to_nc` | municipal CSV profiles | municipality NetCDF + summary Excel |
| 4 | `run_municipality_cap` | `preprocessing/step04_wind_municipality_cap` | municipality NetCDF | capped municipality NetCDF + summary Excel |
| 5 | `run_placement` | `nexus_input/step05_wind_turbine_placement` | combined mask TIFFs | turbine GeoJSONs |
| 6 | `run_node_nc` | `nexus_input/step06_wind_node_nc` | GeoJSONs + capped municipality NetCDF | node-level NetCDF |
| 7 | `run_node_nc_to_nexus` | `nexus_input/step07_wind_node_nc_to_nexuse` | node NetCDF | `gens.csv` + `profiles.csv` |
| 8 | `run_node_nc_summary` | `tools/step08_wind_node_nc_summary` | node NetCDF | summary Excel |
| 9 | `run_node_nc_plots` | `tools/step09_wind_node_nc_plots` | newest summary Excel | stacked bar plots |
| 10 | `run_capacity_potential` | `tools/step10_wind_capacity_potential` | GeoJSONs + canton shapefile | capacity potential CSV |
| 11 | `run_node_nc_comparison` | `tools/step11_wind_node_nc_comparison` | node NetCDF (WIND-TOPO and wind atlas) | comparison Excel |

Each action's `main(config)` is called directly with a config dict built from the playlist settings. The folders group the actions by purpose: `preprocessing/` prepares the data (run once per data or cap change), `nexus_input/` produces the Nexus-e input, `tools/` analyses the results.

**Code layout.** The orchestrator `wind_data_processor.py` starts the actions of `preprocessing/`, `nexus_input/` and `tools/`; `common/` holds the code shared by them:

```
wind_processing/
  wind_data_processor.py         orchestrator
  common/
    wind_config.py               playlist settings (Config, Turbine)
    wind_constants.py            constants
    wind_cf.py                   CF categories and the CF cap
    wind_step_logging.py         logging setup of the step scripts
    wind_municipality_nc.py      NetCDF format of the municipality data (steps 3, 4, 6)
    wind_municipality_summary.py summary Excel of the municipality data (steps 3, 4)
  preprocessing/                 step01_wind_masks, step02_wind_raster_cap,
                                 step03_wind_municipality_csv_to_nc, step04_wind_municipality_cap
  nexus_input/                   step05_wind_turbine_placement, step06_wind_node_nc,
                                 step07_wind_node_nc_to_nexuse, plus
                                 wind_placement_municipality_summary.py  (step 5)
                                 wind_matching_validation.py             (step 6)
  tools/                         step08_wind_node_nc_summary, step09_wind_node_nc_plots,
                                 step10_wind_capacity_potential, step11_wind_node_nc_comparison
```


### Step 1 — `step01_wind_masks`

Combines biodiversity protection TIFFs (`masks_biodiversity_path`) with landscape/wind exclusion TIFFs (`masks_landscape_path`) into merged binary masks saved to `masks_combined_path`.

**Raster value conventions:**

| Layer | Value | Meaning |
|---|---|---|
| Biodiversity | 1 | No protection — turbines allowed |
| Biodiversity | 2 | Official protection area (excluded) |
| Biodiversity | 3 | CH3Div-mapped biodiversity area (excluded) |
| Landscape/wind | 1 | Potential area (buildings, airports etc. already removed) |
| Landscape/wind | 0 | Hard exclusion |

**Combination logic.** The biodiversity raster is reprojected and resampled to exactly match the landscape raster's CRS, resolution, and extent. Values 2 and 3 are remapped to 0. Any pixel where the landscape raster is 0 is forced to 0 in the output. Pixels that are NaN after reprojection (coverage gaps or edge effects) but where the landscape raster is 1 are filled with 1 — the biodiversity dataset has no information there, so no exclusion is applied. The output is a binary 0/1 TIFF in the CRS `masks_epsg`.

One mask is written per entry of `combined_masks_pairs`, named `<name>.tif`. The default pairs (`Config.combined_masks_pairs` in `common/wind_config.py`) write `base`, `forest_fff`, `30land`, `30land_forest_fff`, `30_bio`, `30bio_30land` and `30bio_30land_forest_fff` (`30bio` = target scenario with 30 % biodiversity protection) from the landscape scenarios of 2026-11-16. The masks in `combined_mask/2026-09-02` come from the older `Wind_scenarios_v2` rasters.


### Step 2 — `step02_wind_raster_cap`

As areas with high wind speeds are overestimated in Wind-topo, it was decided after a conversation with Michael Lehning, to cap all capacity factors, which are above 30%. Those grid-points are compressed to reach only an anual capacity factor of 30% and above. Writes the capped copies of the rasters in `wind_raster_files` and then `mean_2018_2019` as the mean of the capped 2018 and 2019 rasters (see "CF cap" below). Input folder: `wind_raster_uncapped_dir`; output folder: `wind_raster_capped_dir`, with the same file names. The two folders must differ, so the original rasters are never overwritten. The cap is stored as a tag of each output file.

**Bands of `mean_2018_2019`.** The mean file has twice the bands of a yearly file. Band `b` (1 to 3, the `band` of a turbine in `turbines`) is the mean CF of the 2018 and 2019 files; band `b + 3` is the minimum CF of the two files in the same pixel. The file says so itself: each band has a description (`mean CF of the input years, input band b`, `minimum CF of the input years, input band b`) and the file tag `band_layout` lists the layout (`gdalinfo` or `rasterio.open(...).descriptions` show them). A pixel that has no value in one year takes the value of the other. Step 5 uses the minimum bands to exclude cells below `placement_cf_threshold` in any year (this decision, 2026-11-11: the mean alone let cells pass that are far too weak in one of the years). A wind raster without minimum bands (a single year) is filtered by its own CF only.

### Step 3 — `step03_wind_municipality_csv_to_nc`

Converts hourly WIND-TOPO capacity factor CSVs (one CSV per municipality) into a compact NetCDF, one per turbine type of the mode.
Input folder: `municipality_csv_path/municipalities_{year}/{turbine_type}/`.
Output: `municipality_nc_{year}_{turbine_type}.nc` and `municipality_summary_{turbine_type}_{year}.xlsx` in `municipality_nc_uncapped_path/`. These files are uncapped; step 4 caps them.

- An existing NetCDF is kept and only its summary Excel is rebuilt (no CSV processing); set `overwrite_municipality_nc = true` to replace the NetCDF.
- `test_municipality_csv = true` processes only the first 4 municipalities and writes all outputs to `municipality_nc_uncapped_path/debug/`, so a test run never replaces the full file.

### Step 4 — `step04_wind_municipality_cap`

Reads the uncapped municipality NetCDFs of step 3 (`municipality_nc_uncapped_path`) for every year in `node_nc_years` and every turbine type of the mode, and writes capped copies and their summary Excel to `municipality_nc_capped_path` (see "CF cap" below). The input files stay unchanged and the two folders must differ. A NetCDF that already has the attribute `cf_cap` is refused, so nothing is capped twice. The output is always rewritten, so a new `cf_cap` only needs this step. In wind atlas mode the step does nothing.

**Bins.** WIND-TOPO provides 5 cumulative bins (0–4) per municipality, ordered from highest to lowest capacity factor. Bin 0 holds the best turbine 20% sites; bin 1 the best 40% sites; bin 2 the best 60% sites; bin 3 the best 80% sites and bin 4 all sites (100%).

**Cumulative → incremental conversion.** The raw CSV data is *cumulative*: bin `i` already includes all turbines from bins 0 through `i`. The script converts this to *incremental* values so each bin describes only the turbines added at that step:

```
N_incr[i]  = N_cum[i]  − N_cum[i−1]
CF_incr[i] = (CF_cum[i] × N_cum[i] − CF_cum[i−1] × N_cum[i−1]) / N_incr[i]
where
N_incr: number of turbines counted by incremental expression
N_cum:  number of turbines counted by cumulative expression
CF_incr: capacity factor counted by incremental expression
CF_cum:  capacity factor counted by cumulative expression
```

This matters downstream: node aggregation (step 6) works with incremental bins so that adding a new expansion step does not double-count capacity already installed.

**Variables stored in the NetCDF** (dims: `municipality × bin`, profiles also `× time`):

| Variable suffix | Unit | Description |
|---|---|---|
| `_N` | count | Number of turbines |
| `_P` | MW | Installed capacity |
| `_CF_mean` | – | Mean capacity factor |
| `_E_ann` | GWh | Annual energy production |
| `_cf_profiles` | – | Hourly CF time series (8760 h, 8784 h for the leap year 2016) |
| `_cf_mean` *(incr only)* | – | Time-averaged incremental CF |

Each variable exists in four variants: `annual_cum_*`, `annual_incr_*`, `winter_cum_*`, `winter_incr_*`.
A `node_name` variable stores the mapped strategic grid node per municipality.


### Step 5 — `step05_wind_turbine_placement`

Places turbines on each combined mask TIFF using the high-spatial wind capacity factor raster. The wind raster file is taken from the TOML table `wind_raster_files` (file name in `wind_raster_capped_dir` per year or label):
- `wind_placement_tif` set → the entry of that label (e.g. `mean_2018_2019`)
- otherwise → the entry of `wind_data_year`

The CF lookup rasters of `node_nc_years` come from the same table. A missing entry stops the run with an error listing the known entries.

**Placement algorithm.** Candidate pixels are taken from the mask (value = 1) intersected with the wind raster. Pixels below `placement_cf_threshold` (CF `>=` the threshold stays) are discarded, and so are pixels whose minimum CF over the years (the minimum bands of the wind raster, see step 2) is below it. The remaining pixels are sorted by CF descending and placed greedily: a turbine is accepted only if it is at least 5 rotor diameters of its turbine type away from all already-placed turbines. Placed turbines are kept in square buckets of the largest minimum distance, so each pixel is only compared with the turbines in its own and the eight neighbouring buckets.

**Output per mask.** A GeoJSON file `turbine_placement_{mask}_{placement_id}.geojson` (`placement_id` = `wind_placement_tif`, else `wind_data_year`) with one point per placed turbine (coordinates in EPSG:2056), containing:
- `geometry` — point location
- `cf_placement` — capacity factor used for the placement
- `cf_{year}` — capacity factor at that pixel in the raster of each year in `node_nc_years` (used for profile matching in step 6)
- `turbine_type`, `capacity_mw`
- `municipality` — name of the Swiss municipality (via spatial join)
- `mask` — mask name

A validation Excel across all processed masks (`validation_all_masks_{year}_{date}.xlsx`) summarises N, cf_mean, cf_min, cf_max, P_MW and E_GWh per mask and municipality.

### Step 6 — `step06_wind_node_nc`

Aggregates turbine placements from step 5 into node-level NetCDF files that the Nexus-e model can consume. Runs once per year in `node_nc_years`.

**Profile matching.** For each placed turbine (identified by municipality and its `cf_{year}` value from the GeoJSON), the script searches all incremental bin profiles in that municipality — from both the annual and winter optimisation directions — and finds the one whose mean CF is closest to the turbine's CF value.

If the closest match has a CF that is **more than 0.025 above** the turbine's own CF, the script switches strategy: it looks for the closest profile whose CF is at or below the target. This prevents assigning an over-optimistic (too high) profile to a turbine that only sits in a moderate-wind location. If no lower profile exists at all, the original closest match is kept.

The matched hourly profile is then trimmed to 8760 hours (Feb 29 removed if the source year is a leap year) and attributed to that turbine. Turbines without a node mapping are left out and reported as a warning.

**Aggregation.** Turbines are grouped by (node, CF bin), where bins are defined by these CF edges (a CF on an edge belongs to the lower bin, e.g. 0.2 is in cat4):

```
[0, 0.15, 0.2, 0.25, 0.3, 1]  →  cat5 | cat4 | cat3 | cat2 | cat1
```

Within each (node, bin) group, hourly profiles are averaged with capacity weights, and total capacity (MW) is summed.

The node assignment uses the `munis_to_nodes_{strgrid}.pickle` mapping file. A validation Excel `validation_matching_{placement}.xlsx` is written to `node_nc_path_validation_dir`.

**Summary.** The summary Excel and the plots of the node NetCDF files are written by the tools `step08_wind_node_nc_summary` and `step09_wind_node_nc_plots` (section 6).

Output in `nexus_path_nc_folder/{strgrid}/combined_turbines/`: `node_nc_{mask}_{year}.nc`

The dataset itself is built by `build_node_dataset` (no file access); `_save_node_dict_netcdf` only adds the creation time and writes. After this split (2026-10-27) the node NetCDF of `30bio_30land` (combined mode, 2019) was compared with one from the code before the split: identical (the attribute `created` is not compared).

### Step 7 — `step07_wind_node_nc_to_nexuse`

Converts all node-level NetCDF files of the folder `combined_turbines` into the two CSV files Nexus-e needs: `gens.csv` (generator metadata) and `profiles.csv` (hourly generation time series).

**profiles.csv.** One profile per (node, bin) combination with non-zero capacity. Each profile is scaled by the installed capacity in MW, so values are in MWh. Profile names follow the pattern `CH_RES_Wind_Cd1_cat{cat}_{node}`.

**gens.csv.** One row per generator per start year in `nexus_years` (e.g. `[2050]`). `nexus_end_years` maps each start year to its end year (e.g. `{"2050" = 2100}`), setting the generator's active period in the model. Generator metadata is populated from `gensTemplate.csv`. Node codes (AfemNodeNum, NodeCode, NodeName, etc.) are looked up from `nodeCodes_{strgrid}.xlsx` — derived automatically from `strgrid`.

**Costs.** Annualised investment costs and fixed O&M costs are computed from the tables in `nexus_e/core_modules/update_inv_costs/cost_data/`, selected by `nexus_cost_scenario`, `nexus_cost_technology` and `nexus_cost_size` (empty: rows without a size). The `IC lookup` column of the template is left out, as `upload_res_data` never uploads it. A missing WACC, lifetime or CHF→EUR rate stops the run with an error.

The CSVs keep the column names of `gensTemplate.csv`. Before the upload, the rename tool of `upload_res_data` (`rename_all_csv_files`) converts them to the database column names.

Output: one sub-folder per NetCDF file, `nexus_csv_path/{strgrid}/combined_turbines/{mask}_{year}/`, containing `gens.csv` and `profiles.csv`.

### CF cap

WIND-TOPO gives implausibly high CFs on a few exposed ridge cells. `cf_cap` (annual mean CF, 0-1; in the playlist 0.30) caps them: CFs up to `CF_CAP_THRESHOLD` (0.25) stay unchanged, higher ones follow `thr + (cap - thr) * (1 - exp(-(cf - thr) / (cap - thr)))`, which keeps their order and stays below `cf_cap`. It applies to the WIND-TOPO data only, in two places:

- **Wind rasters** (step 2): every band, so the placement (step 5) and the CF lookup of step 6 read capped CFs.
- **Municipality profiles** (step 4): the hourly profile of each bin is scaled so that its mean CF equals the capped bin mean. The cap acts on the mean CF of a bin, not of a single pixel, so it removes slightly less energy than a per-pixel cap.

Both must use the same `cf_cap`. The capped NetCDF stores it as the attribute `cf_cap`. Step 6 reads the capped NetCDFs in WIND-TOPO mode; the wind atlas mode does not use the cap and reads the uncapped ones (`municipality_nc_uncapped_path`). Because no WIND-TOPO CF exceeds `cf_cap`, the category `cat1` (CF > 0.3) stays empty.

### Wind atlas mode

`use_wind_atlas = true` places turbines with the Swiss Wind Atlas annual CFs (`wind_atlas_cf_tif_dir`, `wind_atlas_turbine_map`) and scales each matched profile to the atlas CF. Steps 5 to 7 then write to a `windatlas` subfolder. Setting `selected_masks` to a single mask limits the run time. This mode only serves as a comparison with the WIND-TOPO results (see `step11_wind_node_nc_comparison`, section 6).

---

## 5. Output Structure

```
data/
  combined_mask/{masks_version}/
    {mask}.tif

  high-spatial-resolution/{run_tag}/
    capped wind rasters

  municipality_nc/
    municipality_nc_{year}_{turbine_type}.nc
    municipality_summary_*.xlsx
    {run_tag}/                   (capped copies)
    debug/                       (test runs, test_municipality_csv = true)

  turbine_placement/geojson/{run_tag}/
    turbine_placement_{mask}_{placement_id}.geojson

  node_nc/{run_tag}/{strgrid}/combined_turbines/
    node_nc_{mask}_{year}.nc

  nexuse_output_csv/{run_tag}/{strgrid}/combined_turbines/
    {mask}_{year}/
      gens.csv
      profiles.csv

  validation/
    turbine_placement/{run_tag}/ validation_all_masks_{year}_{date}.xlsx
    node_nc/{run_tag}/           validation_matching_{mask}_{placement_id}.xlsx

  analysis/{run_tag}/          steps 8 to 11
    summary_all_datasets_{timestamp}.xlsx, stacked_bar_*_{timestamp}.png,
    wind_capacity_potential.csv, comparison_windatlas_windtopo_{timestamp}.xlsx
```

The `/{strgrid}/` and mode sub-folders and the `_{year}` suffix are added **automatically** — never set them manually. In wind atlas mode a `windatlas/` sub-folder is added below the GeoJSON, node NetCDF and CSV folders.

---

## 6. Analysis tools (steps 8 to 11)

The tools read the outputs of a run and write to the analysis folder `analysis_path`. Their inputs follow from the run settings, so they need no settings of their own.

**`step08_wind_node_nc_summary`** (`run_node_nc_summary`) writes one Excel for all node NetCDF files of the run (the folder of step 6, with the `windatlas` subfolder in wind atlas mode): per file (mask and year) and CF range the number of turbines `N`, the installed capacity `P_MW`, the annual energy `E_ann_TWh` and the capacity-weighted `CF_mean`, plus a `total` row per file (sheets `summary` and `summary_pivot`). The file is named `summary_all_datasets_{timestamp}.xlsx`.

**`step09_wind_node_nc_plots`** (`run_node_nc_plots`) draws the stacked bar plots of capacity and annual energy per CF range from the newest `summary_all_datasets_*.xlsx` of the analysis folder; without one it stops with an error. With `plots_update_readme_figures = true` it also writes the fixed-name copies (`*_latest.png`) to the `figures/` folder of the module, which section 9 embeds.

**`step10_wind_capacity_potential`** (`run_capacity_potential`) reads all `turbine_placement_*.geojson` files of the placement output, assigns each turbine to a canton (swissBOUNDARIES3D KANTONSGEBIET shapefile `cantons_shapefile_path`) and to a CF category (same bins as step 6, from `cf_placement`) and writes `wind_capacity_potential.csv` with one row per mask, category, canton and municipality. `potential_mw` is the sum of the `capacity_mw` column of the turbines; a GeoJSON without that column stops the run with an error. The CSV is the input of the municipality and canton plots:

```
mask | category | canton | municipality | turbine_count | potential_mw
```

**`step11_wind_node_nc_comparison`** (`run_node_nc_comparison`) compares the node NetCDF files of the WIND-TOPO run (the folder of step 6) with those of the wind atlas run (its `windatlas/` subfolder) and writes one Excel sheet with per-CF-bin metrics for every file, `comparison_windatlas_windtopo_{timestamp}.xlsx`.

---

## 7. Derived Paths (reference)

Never set these manually — they are computed from `run_tag`, `masks_version`, `strgrid`, `wind_data_year` and the turbine types. The folder names (`<base>` below) default to the matching fields of `Config` in `common/wind_config.py`.

| What | Derived from |
|---|---|
| CSV input folder | `municipality_csv_path / municipalities_{year} / {turbine_type}` |
| Municipality NC file (uncapped) | `municipality_nc_uncapped_path / municipality_nc_{year}_{turbine_type}.nc` |
| Municipality NC file (capped) | `municipality_nc_capped_path / {run_tag} / municipality_nc_{year}_{turbine_type}.nc` |
| Node mapping pickle | `strgrid_path / {strgrid} / munis_to_nodes_{strgrid}.pickle` |
| nodeCodes xlsx | `strgrid_path / {strgrid} / nodeCodes_{strgrid}.xlsx` |
| Combined masks | `masks_combined_path / {masks_version}` |
| Capped wind rasters | `wind_raster_capped_dir / {run_tag}` |
| Wind raster file | `wind_raster_capped_dir / {run_tag} / wind_raster_files[wind_placement_tif or year]` |
| Placement GeoJSONs, validation Excel | `placement_geojson_path / {run_tag}`, `placement_validation_dir / {run_tag}` |
| Matching validation Excel | `node_nc_path_validation_dir / {run_tag}` |
| Node NC output folder | `nexus_path_nc_folder / {run_tag} / {strgrid} / combined_turbines` |
| Nexus CSV output folder | `nexus_csv_path / {run_tag} / {strgrid} / combined_turbines` |
| Tool input: node NetCDF (steps 8, 11) | the node NC output folder (step 8 in wind atlas mode: its `windatlas` subfolder) |
| Tool input: GeoJSONs (step 10) | the GeoJSON folder (in wind atlas mode: its `windatlas` subfolder) |
| Tool input: summary Excel (step 9) | newest `summary_all_datasets_*.xlsx` in the analysis folder |
| Tool output (steps 8 to 11) | `analysis_path / {run_tag}` |

Relative paths in the TOML are resolved against `path_to_data` (absolute, or relative to the repository root).

---

## 8. Data Sources

All inputs lie below `path_to_data` of the playlist; the data folder is not part of the git repository. The folders below are the default values of the matching `Config` fields (relative to `path_to_data`); a cell with "not documented yet" still needs the storage location or producer.

| Input | Folder (playlist key) | Content | Produced by | Used in | Where to get it |
|---|---|---|---|---|---|
| Biodiversity scenarios | `biodiversity_scenarios/CH3Div_pa_simulations_v1.1` (`masks_biodiversity_path`) | CH3Div protection rasters `CH3Div_pa_current_adjusted`, `CH3Div_pa_target_adjusted` | Speed2Zero project, [Adde et al. 2025](https://doi.org/10.1101/2025.06.10.657334) | step 1 | not documented yet |
| Landscape scenarios | `landscape_scenarios/2026-11-16_szenarien_SSWE_v2` (`masks_landscape_path`) | Wind exclusion rasters `wind_base`, `wind_base_lsc30`, `wind_base_forest_fff`, `wind_base_lsc30_forest_fff` | Marc Reusser, Speed2Zero project | step 1 | not documented yet |
| Wind rasters (WIND-TOPO) | `high-spatial-resolution` (`wind_raster_uncapped_dir`) | CF rasters 2016 (1 band), 2018 and 2019 (3 bands) | Jérôme Dujardin with WIND-TOPO ([Dujardin et al. 2021](https://doi.org/10.1016/j.apenergy.2021.117303), [GitHub](https://code.wsl.ch/dujardin/wind-topo)); the 2018 and 2019 file names carry the name Marc Reusser | step 2 | not documented yet |
| Municipality profiles (WIND-TOPO) | `municipality_csv/municipalities_{year}/{turbine_type}` (`municipality_csv_path`) | Hourly CF profiles and capacities per municipality and turbine type | Jérôme Dujardin, computed privately for this project | step 3 | not documented yet |
| Node mapping | `strgrid/{strgrid}/munis_to_nodes_{strgrid}.pickle` (`strgrid_path`) | Municipality to grid node | not documented yet | steps 3 and 6 | not documented yet |
| Node codes | `strgrid/{strgrid}/nodeCodes_{strgrid}.xlsx` (`strgrid_path`) | Node codes of the grid | not documented yet | step 7 | not documented yet |
| Municipality boundaries | `municipality_shp/municipality_shp.shp` (`placement_path_gdf_municipalities`) | Municipality polygons, column `NAME` | Swiss Federal Office (product and year not documented yet) | step 5 | not documented yet |
| Landscape types | `landscape_types_wind_turbines/.../landscape_types_50m_grid.tif` (`landscape_types_tif_path`) | Turbine zone (1 to 3) per 50 m cell | not documented yet | step 5 | not documented yet |
| Wind atlas CFs (only with `use_wind_atlas`) | `wind_atlas_cf_tif_dir` (absolute path) | `wind_atlas_cf_<turbine>.tif`, annual CF per turbine type | Script `wind_capacity_factor_atlas.py` of the repository `s2z_climate_to_nexus` | step 5 | output of that script |
| Generator template | `nexuse_templates/gensTemplate.csv` (`nexus_path_template_gens`) | Column template of `gens.csv` | not documented yet | step 7 | not documented yet |
| Cost data | `nexus_e/core_modules/update_inv_costs/cost_data` | Investment and fixed O&M cost tables | This repository | step 7 | in the repository |
| Canton boundaries | swissBOUNDARIES3D KANTONSGEBIET shapefile (`cantons_shapefile_path`) | Canton polygons | swisstopo | tool `step10_wind_capacity_potential` | not documented yet |

Written by the steps, not an input: the combined masks (step 1), the capped rasters (step 2), the municipality NetCDFs (steps 3 and 4), the turbine GeoJSONs (step 5), the node NetCDFs (step 6) and the Nexus-e CSVs (step 7).

| Input data | Source |
|---|---|
| Wind data (rasters + municipal profiles) | Jérôme Dujardin (EPFL) — WIND-TOPO ([Dujardin et al. 2021](https://doi.org/10.1016/j.apenergy.2021.117303), [GitHub](https://code.wsl.ch/dujardin/wind-topo)) |
| Landscape scenarios | Marc Reusser (Speed2Zero project) |
| Biodiversity masks | Speed2Zero project — [Adde et al. 2025](https://doi.org/10.1101/2025.06.10.657334) |
| Municipality shapefile | Swiss Federal Office |
| Canton boundaries (tool `step10_wind_capacity_potential`) | swissBOUNDARIES3D, swisstopo |

---

## 9. Scenario Summary (auto-generated)

Run steps 8 and 9 with `plots_update_readme_figures = true` (section 6) to regenerate. Fixed-name copies are saved to `figures/` for embedding here.

**Installed capacity by scenario and CF bin:**

![Installed capacity](figures/stacked_bar_P_GW_latest.png)

**Annual energy by scenario and CF bin:**

![Annual energy](figures/stacked_bar_E_ann_TWh_latest.png)

---

## Author

Jara Späte, ETH Zurich / Speed2Zero
