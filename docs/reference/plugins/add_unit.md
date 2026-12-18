# add_unit

Adds new existing units (`CandidateUnit = 0`) to a database before CentIv
runs. Each new unit is copied from a template unit that lives in a source
database on the same server, for example a candidate geothermal unit of
another scenario database.

Run it after `copy_database`; it refuses any database that `copy_database` did
not make. `modules_playlists/add_unit.toml` shows the order. To change a
database built earlier in place, name it in the plugin's parameters as
`write_to_database = "<name>"`; it must be the database the run uses.

## Units file

One row per new unit, in the format of
`src/plugins/add_unit/example_units.csv`. Every cell is required. The
example's `source_database` is the placeholder `<source_database>`: replace it
with a database of your server.

| Column | Meaning |
|---|---|
| `year` | Year of the generator configuration that gets the unit (`genconfiginfo.year`) |
| `source_database` | Database on the same server that holds the template |
| `template_GenName` | Template unit, by its name in `genconfiguration.GenName` of the source |
| `new_GenName` | Name of the new unit; not yet used in the target, and once per file |
| `BusName` | Bus of the new unit, by its name in `busdata.BusName` of the target |
| `Technology` | `gendata.Technology` of the new unit |
| `capacity_MW` | Pmax of the new unit, more than 0 |
| `citation` | Source of the values |

Each row adds its own unit, so a unit added in two years needs two names.

## What is copied

The template must match exactly one `idGen` in the source. Its `gendata` row
is copied, and so is its `genconfiguration` row of the latest year the
template is configured in. Every column is copied, including columns that
the ORM does not declare (e.g. `gendata.QT`); the source and target tables
must therefore have the same columns. The new unit gets:

| Table | Column | Value |
|---|---|---|
| `gendata` | `idGen` | Highest `idGen` of the target + 1 |
| `gendata` | `GenName`, `Technology` | From the row |
| `gendata` | `StartYr`, `EndYr` | The template's, widened to include `year` |
| `gendata` | `RU`, `RD`, `RU_start`, `RD_shutd`, `Pini` | Template value x r |
| `genconfiguration` | `idGenConfig` | The one configuration of `year` in the target |
| `genconfiguration` | `idBus` | The one target bus named `BusName` |
| `genconfiguration` | `GenName` | From the row |
| `genconfiguration` | `CandidateUnit` | 0 (existing) |
| `genconfiguration` | `Pmax` | `capacity_MW` |
| `genconfiguration` | `Pmin` | Template value x r |

with r = `capacity_MW` / template Pmax. All other columns keep the
template's value: costs per MW or per MWh (`VOM_Cost`, `FOM_Cost`, `InvCost`,
`TotVarCost`, `StartCost`), `GenType`, `UnitType`, efficiencies, `Qmax`,
`Qmin`, `FuelType`, `CO2Type` and `status`. An empty value stays empty.

CentIv reads units with the stored procedures `getGeneratorData` (`gendata`
joined to `genconfiguration`) and `getGeneratorData_Extra`
(`genconfiguration_extra`, P2X parameters). Only the first two tables get a
new row.

## What is refused

The plugin raises, and writes nothing, when:

- the database is neither a copy nor named in `write_to_database`,
  `write_to_database` names another database, or `units_file` or
  `results_path` is not set;
- the units file, a column or a cell is missing or malformed, `capacity_MW`
  is not above 0, or two rows add the same `new_GenName`;
- the source database does not exist, or its `gendata` or `genconfiguration`
  columns differ from the target's;
- the template matches no unit or several, or has several rows in its latest
  year;
- the template has a profile (`idProfile`): profiles belong to one database;
- the template stores energy (`Emax` or `Emin` set and not 0);
- the template has rows in `genconfiguration_extra`;
- the template has no Pmax above 0, or no `StartYr` or `EndYr`;
- `year` has no generator configuration, or several;
- `BusName` matches no target bus, or several;
- `new_GenName` is already used in the target's `gendata` or `genconfiguration`.

## Report

`AddedUnits.csv`, in the results folder, holds one row per new unit: its
ids, bus, configuration and Pmax, the template it was copied from, r, and
the citation. With `dry_run = true` the plugin checks and reports
everything, then rolls back.

::: src.plugins.add_unit.nexus_e_plugin
    options:
        members:
            - NexusePlugin
            - Parameters
            - AddedUnitReportRow
            - AddUnitConfigurationError

::: src.plugins.add_unit.unit_requests
    options:
        members:
            - AddUnitError
            - AddUnitFileError
            - AddUnitDataError
