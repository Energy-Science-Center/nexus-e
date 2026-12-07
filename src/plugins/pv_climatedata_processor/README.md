# pv_climatedata_processor

Turns climate-model PV output into Nexus-e gens and profiles tables for
future years. The climate grid is aggregated onto substations, calibrated
against a historic reference file, downscaled from three-hour blocks to hourly
profiles, and exported as the gens and profiles tables Nexus-e reads, or in
ZenGarden's format instead.

The module reads and writes files only. It does not connect to a database.

## Steps

| Step | Name in the playlist | What it does |
|------|----------------------|--------------|
| 01 | `meteogrid` | Aggregates the climate grid onto the bus voronois, per scenario. |
| 02 | `filter` | Keeps the orientations the historic reference file has installed, bias-corrects their level against it, and extracts one climate year per target year. |
| 03 | `downscaling` | Rebuilds hourly profiles from the three-hour blocks, using the historic reference's hourly shapes. |
| 04 | `nexus_gen` | Writes the gens table and the profiles table, in ZenGarden's format if asked. |
| 05 | `validation` | Checks that the exported tables agree with each other. |

A run executes every step from `first_step` to `last_step`. Starting after
`meteogrid` resumes from what an earlier run wrote in the output folder.

Each technology in `technologies` runs steps 02 to 05 into its own folders, so
several can share one run.

| Technology | Historic reference file |
|------------|----------------|
| `rooftop` | `historic_pv_data/2016_flat_ew_optimized.nc` in this folder, unless `path_technology_references` names another |
| `openfield`, `agri`, `alpine` | the one `path_technology_references` names |

None of these files is in the repository (Data sources).

The installations of `openfield`, `agri` and `alpine` are read from their
historic reference files. The files the module was checked against hold:

- `openfield`: 549 installations, 170,941 MW, the generators
  `pv_data_nc_to_csv_converter` exports,
- `agri` (`agri_pv.nc`): 427 installations, 104,385 MW, likewise,
- `alpine` (`s5_node.nc`): 65 installations, one per strgrid2040 bus, 49,907 MW.

## Terms

Each of these words has one meaning, in the code, the docstrings and this
README.

**Grid**

- **bus**: a bus of a grid, named like `CH_Aathal_220`. Steps 01 to 03 work
  per strgrid2017 bus: each has one climate file and one hourly profile file,
  both named `<bus>.nc`. The gens are exported at the buses of `grid`.
- **substation shapefile**: the shapefile of `path_gis_data`. It holds every
  strgrid2017 bus's substation, with its coordinates and its bus voronoi.
- **bus voronoi**: the area around a bus, its Voronoi cell: in the substation
  shapefile for a strgrid2017 bus, in `voronoi_<grid>.shp` of `path_grid_data`
  for a bus of another grid. Step 01 averages the climate grid points inside
  each strgrid2017 bus voronoi.
- **grid**: the transmission grid the gens are exported to (`grid`).
- **input bus**: the strgrid2017 bus an installation's input data names. On
  strgrid2017 it is the bus itself. On another grid, step 04 attaches it to a
  bus of that grid (Methods, Grids).

**Installations**

- **technology**: a kind of PV: `rooftop`, `openfield`, `agri` or `alpine`.
  Each is defined by a `TechnologyProfile` in `technologies/`.
- **installation**: one built PV system: its generator name, bus, tilt,
  azimuth, class and capacity (`P_built`, in MW).
- **tilt**: the panel's angle from horizontal, in degrees.
- **azimuth**: the direction the panel faces, in degrees (0 north, 90 east,
  180 south).
- **compass label**: the azimuth as letters (`S`, `SE`), as `AZIMUTH_MAP`
  gives it.
- **orientation**: one (tilt, azimuth) pair.
- **installed orientation**: an orientation with capacity (`Wp > 0`) at a
  unit of the historic reference file. Only installed orientations are
  processed.
- **class**: the group an installation is priced and aggregated by: rooftop's
  size classes (`1-10kW`, ...), agri's types (`T1` to `T4`), and one class
  each for open-field and alpine.
- **gen**: one generator step 04 exports, a row of the gens table. It is
  aggregated from installations: one per bus and class, one per installation,
  or one for the whole country in the ZenGarden export. Nexus-e takes each as
  one candidate unit.

**Input data**

- **historic reference file**: a technology's NetCDF file with the hourly PV
  output of `REFERENCE_YEAR` (2016) per unit and orientation
  (`specificPower`, W/Wp) and the installed capacity (`Wp`). It gives the
  installed orientations, the historic side of the bias correction and the
  hourly shapes of step 03. For open-field, agri and alpine it also lists the
  installations, while rooftop reads those from `NewUnits.xlsx`. In the code,
  `historic_reference_path` is the file and `historic_reference_data` the
  opened dataset.
- **unit**: one position on the `unit` axis of a historic reference file.
  Each technology says which bus a unit is at (`get_unit_buses`).
- **data source scenario**: the Nexus-e run whose `NewUnits.xlsx` rooftop
  reads (`data_source_scenario`, default `2009`).
- **climate file**: a climate model's PV output for one climate scenario, on the
  climate grid, in blocks, with one climate variable per orientation.
- **climate grid**: the climate file's 0.1-degree latitude-longitude grid, made
  of climate grid points. "Grid" alone always means a transmission grid.
- **climate scenario**: the emission scenario of a climate file: `RCP26`,
  `RCP45` or `RCP85`.
- **climate variable**: one variable of the climate file. Step 01 names it
  like a profile column (`tilt-35_S`).

**Calculation**

- **profile column**: the name of one orientation's series:
  `tilt-<tilt>_<compass label>`, as in `tilt-35_S`.
- **climate weights**: which climate variables one profile column is made of,
  at one bus, as `{climate variable: weight}`. Mostly the column's own
  variable at weight 1. Exceptions: a flat roof (tilt 0) reads tilt 3, which
  the climate file has instead. Agri's type T2 adds its back side at 0.85. An
  alpine bus mixes five aspects (Methods).
- **block**: one three-hour time step of the climate series, labelled at its
  centre (01:30 for 00:00 to 03:00).
- **model year**: a year Nexus-e models: 2020, 2030, 2040 or 2050.
- **target year**: a model year this run exports (`years`).
- **source year**: the year of the climate file that stands for a target year
  (`climate_source_years`).
- **calibration years**: the climate years the bias correction and the winter
  shares are computed over: the source years inside `calibration_years`, as
  step 01 keeps only the source years.
- **bias correction factor**: the historic reference file's mean annual yield
  divided by the climate file's, one number per climate scenario (Methods).
- **climate year**: one year of a bus's bias-corrected climate series, in
  blocks: a target year's source year, so a future year of the climate
  scenario. Step 02 writes one per target year. The historic reference's year
  is 2016, not a climate year.
- **hourly profile**: step 03's hourly series of a bus, one profile column per
  installed orientation, in W/Wp, dated in 2016.
- **winter share**: the share of a year's PV energy produced from October to
  March.
- **run folder**: `<technology>/<historic reference file name>`. Every step
  from 02 on writes under it, so two technologies or two historic reference
  files never share an output.
- **export**: the gens table and the profiles table step 04 writes for
  Nexus-e.
- **diagnostic**: an output for people to check a run, which no step reads
  back: step 02's `winter_shares.csv` and step 04's workbooks.

## Configuration

Every parameter is a field of `Config` in `climate_data_processor.py`. An
unknown key in the playlist stops the run. Relative paths are resolved against
this module's folder, and an empty path means the default shown.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `first_step` | str | `"meteogrid"` | First step to run: `meteogrid`, `filter`, `downscaling`, `nexus_gen` or `validation`. |
| `last_step` | str | `"validation"` | Last step to run. |
| `export_to_zengarden` | bool | `false` | Write the export in ZenGarden's format instead of the standard one (step 04), and validate it (step 05). Needs `last_step` `nexus_gen` or `validation`. |
| `rcp_scenarios` | list of str | `["RCP26"]` | Climate scenarios to process. Each must be a key of `climate_source_years`. |
| `years` | list of int | `[2030, 2040, 2050]` | Target years. |
| `technologies` | list of str | `["rooftop"]` | Technologies to process: `rooftop`, `openfield`, `agri`, `alpine`. |
| `grid` | str | `"strgrid2017"` | Grid the gens attach to: a folder of `path_grid_data` (`strgrid2017` or `strgrid2040`). |
| `price_variant` | str | `"Reference"` | Investment-cost variant: `Low`, `Reference` or `High`. |
| `aggregate_pv_generators` | bool, or table of bool | `true` | Aggregate each bus's installations into one gen per class, or keep one gen per installation, or set it per technology as `{ openfield = false }`. |
| `pv_optimization_folder` | str | `"winteropt"` | Which `NewUnits.xlsx` to read rooftop installations from, `winteropt` or `ewopt`. Also names the export folder. |
| `data_source_scenario` | str | `"2009"` | The Nexus-e run whose `NewUnits.xlsx` is read: `nexus_run_highresolution_dataset/<this>/<pv_optimization_folder>`. |
| `path_climate_data` | str | `pv_climate_data/` | Folder holding the climate NetCDF files. |
| `climate_file_template` | str | `pv_CNRM-ALADIN63_CNRM-CERFACS-CNRM-CM5_r1i1p1_{scenario}_all_tilts_azimuths.nc` | Climate file name inside `path_climate_data`. `{scenario}` becomes the lower-case RCP name. |
| `climate_source_years` | table | `RCP26 = [2018, 2030, 2039, 2052]`, `RCP45 = [2018, 2029, 2039, 2051]`, `RCP85 = [2018, 2032, 2039, 2051]` | Source years the climate file provides per scenario, read in order as the model years 2020, 2030, 2040 and 2050. A different climate file usually needs its own. |
| `calibration_years` | list of int | `[2000, 2020]` | First and last climate year, both included, of the bias correction and the winter shares. Step 01 keeps only the source years, so only those inside count: 2018 for every default scenario. A window without a source year stops the run. |
| `path_gis_data` | str | `gis_data/Voronoi_2050_revised_clipped.shp` | strgrid2017 substations and their bus voronois: step 01 aggregates onto them, and every technology and step 04 place their units and buses with them. |
| `path_technology_references` | table of str | `{}` | Historic reference file per technology, or a folder holding only it, e.g. `{ agri = "/data/agri.nc" }`. Required for a technology without a default. Only for the technologies the run processes, and rooftop when alpine runs, as alpine's aspect mixes are fitted against rooftop's file. |
| `path_grid_data` | str | `grid_data/` | Folder holding `<grid>/nodeCodes_<grid>.xlsx` for each grid. |
| `path_input_data` | str | see `data_source_scenario` | Folder holding `NewUnits.xlsx`. |
| `path_output` | str | `output/` | Where every step writes, and the later steps read. |
| `export_substation_csv` | bool | `false` | Step 01 also writes each substation's climate series as a CSV, beside its NetCDF file. |
| `use_dask` | bool | `true` | Step 01 reads the climate file lazily, in chunks. Off means the whole array must fit in memory. |
| `n_workers` | int | `10` | Workers for step 01's dask and step 03's process pool. `1` runs step 03 in-process. |
| `chunk_size` | table of int | `{ time = 2000 }` | Chunk shape for reading the climate file. |

## Data sources

What the module reads, and where it comes from. No licence is stated for any of
these inputs.

| Input | In the repository | Content | Origin |
|-------|-------------------|---------|--------|
| climate files | no: `path_climate_data` | PV output per climate scenario, on the climate grid | the EURO-CORDEX run CNRM-ALADIN63, driven by CNRM-CERFACS-CNRM-CM5, r1i1p1 |
| `historic_pv_data/2016_flat_ew_optimized.nc` | no (165 MB): put it in `historic_pv_data/`, or name it in `path_technology_references` | rooftop's historic reference: hourly 2016 output of the 135 strgrid2017 buses, per orientation and size class | the rooftop PV simulation of `pv_data_nc_to_csv_converter`'s rooftop files, for 2016 |
| open-field, agri and alpine historic reference files | no: `path_technology_references` | each technology's historic reference | open-field and agri: the files `pv_data_nc_to_csv_converter` reads; alpine: CH-ALPV300, by Frischholz, Cintas, Reusser and Lehning (EPFL, ETHZ) |
| `gis_data/` | yes | the substation shapefile | built from strgrid2017's bus coordinates |
| `grid_data/` | yes | each grid's bus table; strgrid2040's bus voronois and alias table | the Nexus-e grid model |
| `nexus_run_highresolution_dataset/2009/` | yes | rooftop's `NewUnits.xlsx`, for `winteropt` and `ewopt` | the output of a Nexus-e run |
| `configuration_data/` | yes | investment costs, financial parameters, gen and profile defaults | the Nexus-e investment-cost data |

## Running it

Set the playlist in `config.toml` and run the framework from the repository
root:

```toml
[modules]
playlist_name = "climate_processor"
```

```bash
uv run nexus_e/app.py
```

The module needs no database, so `create_a_copy` and
`delete_copy_after_simulation` under `[scenario]` can both be `false`.

The committed playlist, `modules_playlists/climate_processor.toml`:

```toml
[[modules]]
name = "pv_climatedata_processor"
[modules.parameters]
first_step = "nexus_gen"
last_step = "nexus_gen"
export_to_zengarden = true
rcp_scenarios = ["RCP26"]
years = [2030, 2040, 2050]
technologies = ["rooftop"]
aggregate_pv_generators = true
price_variant = "Reference"
grid = "strgrid2017"
```

It resumes at step 04, so it needs step 03's output from an earlier run, and it
writes the ZenGarden export, not the standard one. For a full run, set
`first_step = "meteogrid"`, `last_step = "validation"`, and point
`path_climate_data` at the climate files. Rooftop with one scenario takes about
seven minutes on a laptop, most of it step 01 reading the climate file.

## Outputs

Everything goes under `path_output`, one folder per stage:

| Folder | Written by | Content |
|--------|-----------|---------|
| `01_substation_data/<scenario>/` | step 01 | one NetCDF per substation |
| `02_filter_and_scale/<technology>/<historic reference>/<scenario>/` | step 02 | climate years, and `winter_shares.csv`: each bus's winter share in its historic reference and in its climate series |
| `03_temporal_downscaling/<technology>/<historic reference>/<scenario>/` | step 03 | hourly profiles |
| `temp_processing/` | step 02 | scratch space, emptied after each scenario |
| `diagnostics/<grid>/<technology>/<historic reference>/<scenario>/` | step 04 | `installations.xlsx` and `gens.xlsx`, for checking a run: nothing reads them back, and the folder can be deleted |
| `final_results/<grid>/<technology>/<historic reference>/<scenario>/<years>/<pv_optimization_folder>/` | step 04 | the export |

`<historic reference>` is the historic reference file's name without its extension, and
`<years>` is `allyears` for 2030, 2040 and 2050. The export holds
`NexusInput_genstab_newPV.csv` (the gens table) and
`NexusInput_profiles_newPV_mv.csv` (the profiles table, 8,760 hourly values per
gen and year). With `export_to_zengarden`, the export is in ZenGarden's format
instead: a `ZENGARDEN/` folder inside the export folder holds one gens table and
one profiles table per target year, named with `_<year>`, and a cost report per
year. With aggregation on, each year has one national gen rather than one per
bus and class.

## Methods

**Bias correction (step 02).** One factor per scenario, the historic mean
divided by the climate mean, multiplies every climate series. Both means are
annual yields in Wh/Wp over the same population: each installed orientation
once, whatever its size classes or capacity. The climate mean is taken over the
calibration years, which with the defaults is the one source year 2018, so the
factor also carries that year's weather. The factor corrects the annual level
only. Seasonal, spatial and per-orientation bias remain.

**Temporal downscaling (step 03).** Each three-hour climate block takes the
hourly shape of the historic block at the same month and clock position whose
mean is closest, rescaled so that the block keeps its mean. Step 02's
correction therefore passes through. A positive block with no historic block
with light is spread evenly over its three hours.

**Seasons.** The profiles carry the climate series' seasons, not the
historic reference's. Step 02 writes each bus's winter share (the fraction of its
yearly energy produced October to March) in both to `winter_shares.csv`.

**Flat roofs and empty orientations.** The projection has no tilt 0, so a flat
roof's climate is read from tilt 3, while its hourly shape and profile column
stay its own. An installed orientation with no data at all is read as the
nearest complete tilt at its unit and azimuth.

**Grids.** Steps 01 to 03 work on strgrid2017's buses. Step 04 attaches each
input bus to a bus of the configured grid: the bus of its own name, else the
grid's alias table, else the bus whose bus voronoi in `voronoi_<grid>.shp` holds
its substation. An input bus none of these place is refused.

**Alpine.** Each strgrid2040 bus of the alpine file is read at the strgrid2017
bus that holds it, and its climate weights are a non-negative mix of the
projection's five 60-degree aspects, fitted to its 2016 series against the
rooftop historic reference's.

## Adding a technology

A technology is one module in `technologies/` that defines its
`TechnologyProfile` (`technologies/profile.py`, each field described where it
is declared), listed in `TECHNOLOGIES` in `technologies/__init__.py`.
`tests/.../technologies/test_a_new_technology.py` registers a synthetic one and
runs steps 02 to 04 for it.
