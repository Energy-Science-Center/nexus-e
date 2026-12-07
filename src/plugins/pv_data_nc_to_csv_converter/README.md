# PV NetCDF to CSV converter

Converts PV potential data from NetCDF into the generator table and profiles CSVs for
`upload_res_data`. One PV type per run: rooftop, open-field, agri or alpine.

The CSVs are written directly in `upload_res_data`'s DB column names and schema, so they can be
passed to it without a rename step.

## Running it

Through the framework, with the playlist `modules_playlists/pv_data_nc_to_csv_converter.toml`.
The plug-in reads the NetCDF, builds one list of generators and writes the generator table and the
profiles from it, then checks that the two written files agree. With `aggregate_generators = true`
it writes and checks the NewUnits generators aggregated per bus and size class instead; set
`generator_number_reduction` as in the run that produced NewUnits, so a merged tilt is read as the
tilts merged into it only for a genred run. Any error stops the run.

Code layout: `pv_data_nc_to_csv_converter.py` (the plug-in), `input_data.py` (reading the inputs),
`rooftop.py` (the rooftop generators), `gens.py` (the other PV types' generators and the generator table),
`profiles.py` (the profiles), `aggregate_generators.py`, `generator_reduction.py`, `validation.py`,
`config.py` (the settings) and `constants.py`.

## Settings (playlist parameters)

| Parameter | Default | Meaning |
|---|---|---|
| `pv_type` | `"rooftop"` | `rooftop`, `openfield`, `agripv` or `alpine` |
| `nc_file` | required | NetCDF to convert, in `input_folder`; for rooftop PV it also names the output folder |
| `grid` | required | Grid, e.g. `strgrid2017` or `strgrid2040`: selects the bus table and is the subfolder searched first |
| `climate_year` | `2050` | Model year: investment-cost column, `StartYr` and profile `year` |
| `generator_number_reduction` | `false` | Rooftop: merge tilts (3/8/15 -> 15, 25/35 -> 30, 45/60/80 -> 60); with `aggregate_generators`, NewUnits comes from such a run |
| `aggregate_generators` | `false` | Rooftop: write the generators of a NewUnits result, aggregated per bus and size class |
| `aggregation_scenario` | `""` | Folder under `Aggregation_scenario/` that holds `NewUnits.xlsx` |
| `min_annual_energy_mwh` | `0.001` | Orientations and nodes producing no more than this per year become no generator |
| `base_folder` | the module folder | Folder that holds `Configuration data/`, `Bus_data/` and `Aggregation_scenario/` |
| `input_folder` | `NC_data_input/` in `base_folder` | Folder with the NetCDF inputs; must exist |
| `output_folder` | `CSV_data_output/` in `base_folder` | Base folder of the outputs |

The run stops when the playlist is read for:

- an unknown parameter or `pv_type`, or a value of the wrong type (e.g. `"false"` instead of `false`);
- a missing `grid` or `nc_file`;
- a rooftop or alpine `nc_file` whose name does not start with its year or scenario;
- `generator_number_reduction` or `aggregate_generators` for a PV type other than rooftop;
- `aggregate_generators` without `aggregation_scenario`.

Fixed values (file and folder names, name prefixes, size classes, the tilt merges and the AgriPV
technologies) are in `constants.py`.

## Inputs

- **NetCDF files** in `input_folder` (or its `grid` subfolder). They are not in git; get them from
  the Nexus-e network drive, `01_Data and Literature/16_PV_Data/pv_data`.
  A rooftop file name must start with its weather year (`profile_year`), and a `scenario_<label>` folder
  in `nc_file` gives its flat-roof label; other folders give none. So
  `profiles_grid_v2/scenario_FlatEW/2008_flat_ew_v2.nc` is 2008 with label `FlatEW`, and
  `2009_flat_ew_optimized_etasys16.nc` is 2009 without a label. An alpine file name must start with its
  scenario, which goes into the generator names: `s5_node.nc` is scenario 5.
- **`Bus_data/<grid>/`**: the bus table `nodeCodes_<grid>.xlsx` (`AfemNodeNum`, `NodeCode`, `Canton` and
  `CantonCode` per `NodeId`) and `busid_to_node_lookup.csv`, which maps the NC unit ids of open-field and
  agri PV (Voronoi `idIntBus`) to bus names. strgrid2040 has no such lookup yet. The strgrid2040 rooftop
  NetCDFs name a bus `Bus<AfemNodeNum>`, so a bus is found by its `NodeId` or by `Bus<AfemNodeNum>`;
  `BusName` in the generator table keeps the name used in the NetCDF.
- **`Configuration data/`**: costs and fixed generator parameters.
- **`Aggregation_scenario/<scenario>/NewUnits.xlsx`** for the aggregation step (not in git).

## Data sources

Where each input comes from. No licence is stated for any of them.

| Input | In git | Content | Source |
|---|---|---|---|
| rooftop NetCDFs, e.g. `2009_flat_ew_optimized_etasys16.nc` | no | hourly power and installed Wp per bus, orientation and size class for one weather year; flat roofs as bifacial east-west rows (file attributes `flat_roof_*`) | Samuel Renggli (ETH Zürich); on the network drive, `01_Data and Literature/16_PV_Data/pv_data` |
| open-field and agri NetCDFs (`unitAziTilt_WhWp_zlib1_open-field.nc`, `..._agri_pv.nc`, `..._scenario1.nc`, `..._agri_scenario2.nc`) | no | hourly power and installed Wp per Voronoi unit, azimuth and tilt, simulated on 625 m² pixels with the ground-cover ratio of Bao et al. (2022); agri: the four technologies of `AGRIPV_TECH_MAP` | Diego Andres Gonzalo Ghigo, master thesis "Integrating Agri-PV, Alpine PV and Open-Field Photovoltaics in Switzerland"; on the network drive, as above |
| alpine NetCDFs (`s<scenario>_node.nc`) | no | CH-ALPV300: hourly alpine PV per strgrid2040 node (run with `grid = "strgrid2040"`) for six site-selection scenarios, with irradiance from CH-POA300 (EnviDat) | `profiles_2016_v1.zip`, by Frischholz, Cintas, Reusser and Lehning (EPFL, ETHZ) |
| `Bus_data/<grid>/nodeCodes_<grid>.xlsx` | yes | the grid's bus table | the Nexus-e grid model |
| `Bus_data/strgrid2017/busid_to_node_lookup.csv` | yes | NC unit id -> bus name of open-field and agri PV | the attribute table of the strgrid2017 substation Voronoi shapefile `Voronoi_2050_revised_clipped.shp`, whose `# idIntBus` are the NC unit ids |
| `Configuration data/investment_costs.csv` | yes | investment cost per size class or technology and year | rooftop 2030-2050: CROSSDat (https://sweet-cross.ch/crossdat/), alpine 2030-2050: Axpo Powerswitcher, both as in `update_inv_costs/cost_data/investment_costs.csv`; open-field, agri and every 2020 value: Diego Andres Gonzalo Ghigo, master thesis "Integrating Agri-PV, Alpine PV and Open-Field Photovoltaics in Switzerland" |
| the other files in `Configuration data/` | yes | financial parameters, O&M share, total variable cost, generator defaults, technical parameters | the CHF-to-EUR rate and the O&M share as in `update_inv_costs/cost_data/` (`currency_conversion.csv`, PV-roof in `FOM_costs.csv`); the other values are the converter's own |
| `Aggregation_scenario/<scenario>/NewUnits.xlsx` | no | the PV-roof generators a Nexus-e run built | the output of that Nexus-e run |

## Outputs

In a subfolder of `output_folder`: `{grid}/{profile_year}/{flatroof_label}/{genred|full}/` for rooftop
(without the label level if there is none), `{pv_type}/{grid}/` otherwise. Rooftop writes
`NexusInput_genstab_newPV.csv` and `NexusInput_profiles_newPV_mv.csv`; the other types write `gens.csv` and
`profiles.csv`, the names `upload_res_data` reads. The aggregation writes the same two files to
`{grid}/{profile_year}/{flatroof_label}/aggregated/`, next to `genred/` and `full/`; each aggregated
generator takes the costs of its size class. Both input and output data folders are ignored by git.

## Missing or unmatched data

The converter stops instead of dropping data:

- a bus table without one of the columns `NodeId`, `AfemNodeNum`, `NodeCode`, `Canton` and `CantonCode`,
  with empty cells in them, or with a `NodeId` or `AfemNodeNum` that repeats;
- a Voronoi lookup in which a `bus_id` repeats;
- a generator, unit or alpine node with capacity whose bus is not in the bus table;
- an installed AgriPV (tilt, azimuth) without a technology in `AGRIPV_TECH_MAP`;
- a NetCDF whose time dimension has neither 8760 nor 8784 hours;
- a rooftop orientation with some hours missing, or an open-field, agri or alpine generator with hours
  without data;
- a run that produces no generators;
- in the aggregation: a NewUnits name that does not parse or is not in the NetCDF, a group without
  capacity, a bus that is not in the bus table, or, with `generator_number_reduction`, a tilt that it
  merges away (3, 8, 25, 35, 45 or 80).

One exception is filled on purpose: a rooftop orientation with no data in any hour takes the hourly
yield of the nearest installed tilt with complete data at the same unit and azimuth (the lower tilt on
a tie). The run logs each filled orientation. Leap-year NetCDFs lose 29 February when they are read,
so every profile, aggregated ones included, has 8760 hours.
