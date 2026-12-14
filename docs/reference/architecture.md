# Architecture

## Plugin architecture
Nexus-e is built with a plugin architecture where a plugin is a class that
implements the [`nexus-e-interface.Plugin`](interface/plugin.md) interface.
When executed, a plugin is given a set of customizable parameters and
access to a [Nexus-e scenario](interface/scenario.md).

Executing Nexus-e will go through a **plugin playlist** where a user can
compose the order of execution of any set of plugins and pass custom
parameters to them.

Whenever a feature needs to act on a Nexus-e scenario and is able to run
independently, it can be implemented as a Nexus-e plugin.

## Plugins parameters passing
Specific parameters can be given to plugins in the playlists. The **common
parameters** defined in the config file will be passed to every plugin (but
overwritten by the one defined in the running playlist).
Plugins can return a dictionary to update parameters in the **common
parameters** or in the **data context** (see [Config](nexus_e/config.md))

## Structure

```
nexus-e
  │
  ├── config.toml ──────────────── runtime configuration (logging, DB, playlist, commons)
  ├── modules_playlists/*.toml ─── ordered list of plugins to execute ("playlists")
  │
  └── src/
  │    ├── api/                      nexus-e-interface package (the plugin contract)
  │    │    └── nexus_e_interface/
  │    │         ├── plugin.py          abstract Plugin base class
  │    │         ├── scenario.py        Scenario — DB access layer
  │    │         ├── tables.py          ORM table definitions
  │    │         └── ontology.py
  │    │
  │    ├── nexus_e/                  core package
  │    │    ├── app.py                CLI entry point
  │    │    ├── config.py             TOML config load/write + playlist parsing
  │    │    ├── simulation.py         Plugin orchestrator and dynamic import
  │    │    ├── database.py
  │    │    └── execution_mode.py
  │    │
  │    ├── plugins/                  one directory per plugin
  │    │    ├── centiv/               the main CentIv module (CGEP optimisation via Pyomo/Gurobi)
  │    │    ├── upload_scenario/      load scenario data from Excel into the DB
  │    │    ├── copy_database/        snapshot/clone a database
  │    │    ├── upload_res_data/      ingest renewable energy source data
  │    │    ├── update_inv_costs/     update investment cost assumptions
  │    │    ├── update_investments/   feed results into the next year
  │    │    ├── postprocess/          results post-processing
  │    │    ├── export_results/       export results
  │    │    ├── wind_processing/      wind data pipeline
  │    │    ├── pv_climatedata_processor/
  │    │    ├── pv_data_nc_to_csv_converter/
  │    │    ├── delete_database_copies/
  │    │    └── template/             scaffold for new plugins
  │    │
  │    └── data/                     static input datasets (TYNDP24, demand profiles, etc.)
  |
  └── tests/
```

## Dependencies
Nexus-e codebase must respect the following internal dependencies:

| can import → | `src/api` | `src/nexus_e` | `src/plugins` | `tests` |
|---|---|---|---|---|
| **`src/api`** | — | | | |
| **`src/nexus_e`** | X | — | X (dynamic only) | |
| **`src/plugins`** | X | | * | |
| **`tests/`** | X | X | X | — |

`X` = allowed

`*`: a plugin cannot import from another plugin (a plugin shouldn't be aware of the existence of another plugin to work).

## Execution flow
```
nexus-e run
  → App.main()
    → config.load() from config.toml
    → Simulation.run()
      → for each module in playlist:
          CorePluginFactory.get_module(name)  →  dynamic import + instantiate
          module.run()                          →  execute plugin logic
          merge returned params into commons
      → results written to Results/<scenario>_<timestamp>/
```
