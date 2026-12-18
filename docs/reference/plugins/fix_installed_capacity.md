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
| `GenName` | Every unit with this name in `genconfiguration.GenName`; leave `Country` and `Technology` empty |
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
| NET (negative-emission technologies, e.g. DAC), P2X (power-to-X, e.g. P2G2P) | Not supported: the plugin raises |

Storage rule: Swiss daily pumps (Emax / Pmax below 48 h) keep their storage
hours. The rest of `Emax_MWh` is spread pro rata over the other storage units'
current Emax. Emin scales with each unit's Emax; E_ini, a fraction, is kept. A
selection of daily pumps only takes no `Emax_MWh`. A pump that would cross 48 h
raises, since CentIv would model it in another class. CentIv has this daily
class only with `hydro_aggregation_level < 0` (the default); the plugin applies
the rule whatever the CentIv setting.

A profile is never edited in place: other years and units may share it. The
plugin inserts a scaled profile named `<name>_fix<year>` and points the fixed
units to it; units that are not fixed keep the original.

## Energy targets

A fixed technology adds a constant to CentIv's RES and rooftop PV targets. When
no unit in a target can be built, CentIv skips the target if the fixed units
meet it and raises `TargetUnreachable` if they do not. Leaving one technology
in a target open lets CentIv invest in it to reach the target.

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
            - CapacityConfigurationError

::: src.plugins.fix_installed_capacity.capacity_requests
    options:
        members:
            - FixInstalledCapacityError
            - CapacityFileError
            - CapacityDataError
