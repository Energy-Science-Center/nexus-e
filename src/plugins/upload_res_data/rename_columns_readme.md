# rename_columns_readme

Renames CSV column headers to the DB column names, resolves `Pmin`, fills `idProfile`, and rewrites files in-place. Run before calling `upload_res_data`.

Upload file column names historically differed from the DB schema because a different uploading process was used. Additional inconsistencies arose between hydro, wind, and PV files, as each was prepared by a different contributor. Ideally, all future upload files would adopt the DB column names from the start, making this step unnecessary.

> Read the **Before you start** section before running.

**Before you start:**
- **Backup folder:** Before processing, all files are copied to `<base_folder>/_backup/`. For folders that already have a backup, `overwrite_backup` decides whether the originals are restored first (`false`) or the backup is replaced with the current files (`true`).
- **`idProfile`:** The link between `gens.csv` and `profiles.csv` is `idProfile`. If `idProfile` is not present in `gens.csv`, it is matched based on `GenName`. The tool raises an error listing every unmatched `GenName`.
- **`Pmin`:** The original file can contain two `Pmin`-related columns (`Pmin (MW)` and `Pmin_database (MW)`). If both contain data, the script raises an error — clean up the source CSV first.
- **Processed subfolders:** With `folders = []`, every subfolder of `base_folder` that contains CSV files is processed; the CSV files of one folder are processed together. To restrict the run, list the subfolders in `folders`.

---

## Quick Start
1. Copy `rename_csv_example.toml` and set `base_folder`, `folders`, `dry_run` and `overwrite_backup` (every setting is required; the file explains each one).
2. Run from the repo root:
```
python -m src.plugins.upload_res_data.rename_all_csv_files path/to/rename.toml
```

With `dry_run = true`, the run lists the selected folders and logs the resulting column order per file without writing anything; for folders with a backup it previews the backed-up originals (unless `overwrite_backup = true`). Set `dry_run = false` to rename.

Messages go to the terminal and to a log file next to the TOML file (`rename.toml` -> `rename.log`).

---

## Important Notes

### Backup behaviour

The first time a folder is processed, every file in it is snapshotted to `<base_folder>/_backup/<subfolder>/` before any renaming. That snapshot is only replaced with `overwrite_backup = true`.

The backup only exists to restore the originals if a rename went wrong. Once you have checked the renamed files, you can delete `_backup/<subfolder>/` (or the whole `_backup/` folder). Inside `upload_res_data/` it is git-ignored.

If a folder already has a backup, `overwrite_backup` decides:
- `false` — keeps the backup, restores the originals from `_backup/<subfolder>/`, then renames from scratch (safe re-run)
- `true` — replaces the backup with the current files, then renames them. Use it when you put new input files into a folder that was renamed before; never on files that are already renamed, because the old originals are deleted.

### `idProfile` handling

- **profiles.csv** — if `idProfile` (or its source column `Profile Number`) is missing or entirely empty, rows are auto-numbered 1, 2, 3, …
- **gens.csv** — if `idProfile` is missing or entirely empty, it is derived by matching each `GenName` to the `name` column in `profiles.csv` (which must already be renamed or be included in the same call). The tool raises an error listing every unmatched `GenName`.
- The tool processes `profiles.csv` before `gens.csv` automatically.

### `Pmin` resolution

Whichever of `Pmin (MW)` / `Pmin_database (MW)` is non-empty becomes `Pmin`; the other keeps its original name and falls through as an extra (non-uploaded) column. If neither has data, `Pmin (MW)` becomes `Pmin` by default. If both have data, the tool raises an error.

### General processing

- Files are written with `utf-8-sig` encoding (BOM) so they open correctly in Excel.
- German umlauts/ß are transliterated (ü→ue, ö→oe, ä→ae, ß→ss); other accented characters have their diacritics stripped; anything still non-ASCII is dropped.
- An empty separator column followed by a `cols right not uploaded ->` column is inserted between the DB columns and any leftover extra-data columns, making it clear that everything to the right is not uploaded to the DB.
- Columns listed in `ALWAYS_DROP_GENS_COLS` (`column_map.py`) are removed unconditionally, even if they contain data — these are legacy or intermediate columns superseded by a canonical one (e.g. yearly cost projections superseded by `TotVarCost`).

---

## Column reference

All CSV files use DB column names as headers (no unit suffixes). Units are documented below.

### gens.csv

Column order follows `UPLOADED_GENS_COLS` in `column_map.py`. The `Table` column shows which DB table the column is inserted into; `—` marks identity/location columns kept in the CSV for readability but not uploaded.

| Column | Table | Description | Unit |
|---|---|---|---|
| `GenNum` | — | Generator row number | — |
| `GenName` | Gendata | Generator identifier | — |
| `GenType` | Gendata | Generator type category | — |
| `Technology` | Gendata | Sub-technology type | — |
| `UnitType` | Gendata | Unit configuration type | — |
| `AfemNodeNum` | — | AFEM node number | — |
| `SwissgridNodeCode` | Gendata | Swissgrid node identifier (join key to Busdata, see note) | — |
| `NodeName` | — | Node name | — |
| `BusName` | — | Bus name (renamed from `NodeId`) | — |
| `Country` | — | Country code | — |
| `Canton` | — | Swiss canton | — |
| `CantonCode` | — | Swiss canton code | — |
| `StartYr` | Gendata | Year the generator starts operation | yr |
| `EndYr` | Gendata | Year the generator is decommissioned | yr |
| `CandidateUnit` | GenConfiguration | Candidate unit flag | 0 / 1 |
| `idProfile` | GenConfiguration | Profile reference number (links to profiles.csv) | — |
| `Pmax` | GenConfiguration | Maximum active power output | MW |
| `Pmin` | GenConfiguration | Minimum active power for DB upload (see note) | MW |
| `Emax` | GenConfiguration | Maximum energy stored | MWh |
| `Emin` | GenConfiguration | Minimum energy stored | MWh |
| `E_ini` | GenConfiguration | Initial energy level | fraction of Emax |
| `eta_dis` | Gendata | Discharge efficiency | fraction |
| `eta_ch` | Gendata | Charging efficiency | fraction |
| `RU` | Gendata | Ramp rate up | MW / hr |
| `RD` | Gendata | Ramp rate down | MW / hr |
| `RU_start` | Gendata | Ramp rate up at start-up | MW / hr |
| `RD_shutd` | Gendata | Ramp rate down at shut-down | MW / hr |
| `UT` | Gendata | Minimum up time | hr |
| `DT` | Gendata | Minimum down time | hr |
| `Pini` | Gendata | Initial active power at T=0 | MW |
| `Tini` | Gendata | Initial up/down duration at T=0 | hr |
| `Qmax` | GenConfiguration | Maximum reactive power | MVAr |
| `Qmin` | GenConfiguration | Minimum reactive power | MVAr |
| `VOM_Cost` | GenConfiguration | Variable O&M cost (non-fuel) | EUR / MWh |
| `FOM_Cost` | GenConfiguration | Fixed O&M cost | EUR / MW / yr |
| `InvCost` | GenConfiguration | Investment cost (power capacity) | EUR / MW / yr |
| `InvCost_E` | GenConfiguration | Investment cost (energy capacity) | EUR / MWh / yr |
| `InvCost_Charge` | GenConfiguration | Investment cost (charging capacity) | EUR / MW / yr |
| `StartCost` | GenConfiguration | Start-up cost | EUR / MW / start |
| `TotVarCost` | GenConfiguration | Total variable cost (2018 reference year) | EUR / MWh_el |
| `Lifetime` | Gendata | Technical lifetime | yr |
| `meanErrorForecast24h` | Gendata | Mean 24 h forecast error | fraction |
| `sigmaErrorForecast24h` | Gendata | Sigma of 24 h forecast error | fraction |
| `HedgeRatio` | GenConfiguration | Hedge ratio | fraction |
| `status` | GenConfiguration | Unit status | — |
| `FuelType` | GenConfiguration | Fuel type category | — |
| `CO2Type` | GenConfiguration | CO2 price indicator category | — |
| `GenEffic` | Gendata | Generation efficiency / heat rate | MWh_el / MWh_th |
| `CO2Rate` | Gendata | CO2 emission rate | t_CO2 / MWh_el |
| `WASTA` | Gendata | Swiss water statistics ID (WASTA number) | — |
| `QT` | Gendata | Turbine flow rate | m³ / s |
| `QP` | Gendata | Pump flow rate | m³ / s |
| `idResUp` | Gendata | Upstream reservoir identifier | — |
| `idResLow` | Gendata | Downstream reservoir identifier | — |
| `idCasc` | Gendata | Hydro cascade identifier | — |
| `HydroCHAgg` | Gendata | Swiss hydro aggregate representation flag | 0 / 1 |
| `HydroCHCasc` | Gendata | Swiss hydro cascade representation flag | 0 / 1 |

> **`SwissgridNodeCode` note:** This column was renamed from `NodeCode` in `column_map.py`'s `GENS_RENAME`. `db_ops.py` (`build_lookup_maps` and `insert_genconfiguration`) reads the join key as `SwissgridNodeCode` to match.

> **`Pmin` note:** The rename tool resolves which source column becomes `Pmin` based on which one actually contains data: whichever of `Pmin (MW)` / `Pmin_database (MW)` is non-empty becomes `Pmin`; the other keeps its original name and falls through as an extra (non-uploaded) column. If neither has data, `Pmin (MW)` becomes `Pmin` by default. If both have data, the tool raises an error since it can't tell which one is authoritative.

### hydrores.csv — Hydrores table

| Column | Description | Unit |
|---|---|---|
| `resid` | Reservoir identifier | — |
| `resname` | Reservoir name | — |
| `stor_max` | Maximum storage volume | 1000 m³ |
| `elevation_m` | Reservoir elevation | m |
| `year` | Reference year | yr |
| `cascade_id` | Hydro cascade identifier | — |
| `prof_unit` | Profile unit | — |
| `timeSeries` | Inflow time series (JSON array, hourly) | — |

### profiles.csv — Profiledata table

| Column | Description | Unit |
|---|---|---|
| `idProfile` | Profile reference number | — |
| `name` | Profile name (matches generator name) | — |
| `Country` | Country code | — |
| `year` | Reference year | yr |
| `type` | Profile type | — |
| `resolution` | Time resolution | — |
| `unit` | Value unit | — |
| `1` … `8760` | Hourly values | per profile unit |
