# fix_installed_capacity

Fixes the installed capacity of chosen units in a database copy before CentIv
runs. Every selected unit, candidate or not, becomes existing
(`CandidateUnit = 0`): CentIv can no longer build any capacity of it. A fixed
technology has no capacity left to invest in.

Run it after `copy_database`; it refuses any database that `copy_database` did
not make. `modules_playlists/fix_installed_capacity.toml` shows the order. To
change a database built earlier in place, name it in the plugin's parameters as
`write_to_database = "<name>"`; it must be the database the run uses.

## Capacities file

One row per selection and year, in the format of
`src/plugins/fix_installed_capacity/example_capacities.csv`:

| Column | Meaning |
|---|---|
| `year` | Year of the generator configuration (`genconfiginfo.year`) |
| `GenName` | One unit, by its name in `genconfiguration.GenName`; leave `Country` and `Technology` empty |
| `Country`, `Technology` | Every unit of a technology in a country; leave `GenName` empty |
| `capacity_MW` | Total Pmax of the selection, 0 or more |
| `Emax_MWh` | Total storage of the selection: required for storage, empty otherwise |
| `citation` | Source of the values; required |

The capacity is spread pro rata over the current Pmax of the selected units,
so each unit is scaled by f = `capacity_MW` / current total Pmax.

## What changes per technology

| Technology | Changed |
|---|---|
| PV, wind | Pmax, Pmin x f; a scaled profile: the MWh profile x f |
| Run-of-river | Pmax, Pmin x f; the capacity-factor profile is kept |
| Dam, pump | Pmax, Pmin (pump power) x f; a scaled profile: the inflow profile / f, so the water stays the same; Emax, Emin by the storage rule |
| Battery | Pmax, Pmin (charge power) x f; Emax, Emin by the storage rule |
| Thermal, nuclear | Pmax, Pmin x f |
| NET, P2X | Not supported: the plugin raises |

Storage rule: Swiss daily pumps (Emax / Pmax below 48 h) keep their storage
hours. The rest of `Emax_MWh` is spread pro rata over the other storage units'
current Emax. Emin scales with each unit's Emax; E_ini, a fraction, is kept. A
selection of daily pumps only takes no `Emax_MWh`. A pump that would cross 48 h
raises, since CentIv would model it in another class.

A profile is never edited in place: other years and units may share it. The
plugin inserts a scaled profile named `<name>_fix<year>` and points the fixed
units to it; units that are not fixed keep the original.

## Energy targets

A fixed technology adds a constant to CentIv's RES and rooftop PV targets. When
no unit in a target can be built, CentIv skips the target if the fixed units
meet it and raises `TargetUnreachable` if they do not. Leaving one technology
in a target open lets CentIv invest in it to reach the target.

## Swiss hydro storage corrected towards BFE

`src/plugins/fix_installed_capacity/bfe_hydro_storage/swiss_hydro_storage_bfe.csv`
is a ready capacities file. It changes the storage (Emax) of 29 Swiss dam and
pumped-storage units of `base_3_26_pub`, so that each listed scheme matches
BFE's energy content. Pmax and inflow stay as they are.
[Issue #50](https://github.com/Energy-Science-Center/nexus-e/issues/50) explains
why the correction is needed and compares every scheme against BFE.

Source: BFE, *Energieinhalte der Schweizer Stauseen*, as of 31.08.2025 (v2),
<https://pubdb.bfe.admin.ch/de/publication/download/11377>. For each reservoir
the table gives the energy (GWh) its water yields in every plant stage below it,
plus a total per scheme.

### Use

```toml
[[modules]]
name = "fix_installed_capacity"
[modules.parameters]
capacities_file = "src/plugins/fix_installed_capacity/bfe_hydro_storage/swiss_hydro_storage_bfe.csv"
```

Each row selects one unit by `GenName`, with `capacity_MW` equal to its current
Pmax: f = 1, so Pmax and the inflow stay the same. The file covers every year of
`base_3_26_pub` (2018, 2020, 2030, 2040, 2050).

### Rule

- **Bergell** is set to BFE: the two Löbbia units get the Löbbia stage (107.72
  GWh), and Castasegna gets its stage (111.71 GWh). The database holds 2,414 GWh,
  11 times BFE's 219.42 GWh.
- **Schemes below BFE** are raised to BFE's scheme total. The shortfall goes to the
  units whose storage is below the BFE energy of the stage they represent, in
  proportion to that gap, and never past the stage energy. Within a stage, units
  keep their shares of its storage.
- **Poschiavo**: `Dam_Campocologno1` takes the whole shortfall.
  `Dam_CavagliaRobbia` has almost no inflow, and `Pump_Lagobianco` would stay
  below 48 h of storage, which CentIv models as a daily pump.
- **Not changed**:
    - schemes above BFE (Emosson, Grande Dixence, Linth-Limmern and others);
    - units with no BFE entry (mostly the planned Trift dam);
    - BFE storage with no unit to carry it (Wassen/Amsteg, Piottino/Biaschina,
      Hauterive and 36 small reservoirs);
    - `Dam_Tremorgio`, which already stores 2.3 years of its inflow.

`bfe_schemes.py` lists every scheme, stage and unit, with each stage energy
summed reservoir by reservoir from the BFE table.

### Result

| Year | Swiss storage now (GWh) | Corrected (GWh) |
|---|---:|---:|
| 2018, 2020 | 9,766 | 8,913 |
| 2030 | 10,020 | 9,020 |
| 2040, 2050 | 10,086 | 9,088 |

BFE's table sums to 8,377 GWh, and its weekly fill-level reports count 8,895 GWh
as 100% full. No changed unit stores more than 0.98 years of its annual inflow.
Grimsel and Poschiavo get different values by year because their units differ by
year; the CSV holds the value of every unit and year.

### Rebuild the file

The values depend on the units in the database, so rebuild the file after the
database changes. From the repository root, with `config.toml` naming the
database (it is only read):

```
python -m src.plugins.fix_installed_capacity.bfe_hydro_storage
```

`--config` and `--output` choose other paths.

## Report

`InstalledCapacityChanges.csv`, in the results folder, holds one row per
changed unit with its Pmax, Pmin, Emax, Emin and idProfile before and after. With
`dry_run = true` the plugin checks and reports everything, then rolls back.

::: src.plugins.fix_installed_capacity.nexus_e_plugin
    options:
        members:
            - NexusePlugin
            - Parameters
            - UnitChangeReportRow

::: src.plugins.fix_installed_capacity.errors
