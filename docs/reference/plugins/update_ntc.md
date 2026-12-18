# update_ntc

Sets the Swiss cross-border transfer capacities (NTC, net transfer capacity)
of a database before CentIv runs, from one scenario of an NTC CSV.

Run it after `copy_database`; it refuses any database that `copy_database` did
not make. `modules_playlists/update_ntc.toml` shows the order. To change a
database built earlier in place, name it in the plugin's parameters as
`write_to_database = "<name>"`; it must be the database the run uses.

## Border model

Each Swiss border with country XX is modelled as

```
CH buses --AC lines-- XX_X_380 --NTC line-- XX_380
```

`XX_X_380` is the Swiss-side border bus and `XX_380` the foreign bus. The AC
lines are rated far above the commercial exchange capacity, so the single line
`XX_X_380--XX_380` (`line_type = 'NTC'`) is what limits the exchange with XX.
CentIv constrains an NTC line as `-rateA2 <= flow <= rateA`, with the flow
positive from the From bus to the To bus. With the From bus on the Swiss side,
`rateA` is the CH export limit and `rateA2` the CH import limit.

## NTC file

One row per scenario, year and border. The shipped file,
`src/plugins/update_ntc/ntc_data/ecoplan_bfe_2025_stromabkommen_ntc.csv`,
holds the scenarios `ecoplan_market_coupling` and `ecoplan_no_cooperation`
of Ecoplan AG (2025) for 2030, 2040 and 2050. Another file with the same
columns can be named in `ntc_csv_path`.

| Column | Meaning |
|---|---|
| `scenario` | Name of the NTC scenario; the plugin applies the one in `ntc_scenario` |
| `year` | Year of the network configuration (`networkconfiginfo.year`) |
| `border` | Border label for messages, e.g. `CH-DE` |
| `line_name` | `XX_X_380--XX_380`, the `LineName` of the NTC line, From bus first |
| `export_MW` | CH export limit, written to `rateA`; more than 0 |
| `import_MW` | CH import limit, written to `rateA2`; more than 0 |
| `citation` | Source of the values |

## What is refused

The plugin raises, and writes nothing, when:

- `ntc_scenario` is not set or not in the file, `years` is empty, or a year
  has no rows in that scenario;
- the file or a required column is missing, or a capacity is blank or not
  above 0;
- the database is neither a copy nor named in `write_to_database`, or
  `write_to_database` names another database;
- a year has no network configuration, or several;
- `line_name` matches no line of that year's network configuration, or several;
- the line's `line_type` is not `NTC`;
- the line starts at the foreign bus, so `rateA` would not be the CH export
  limit;
- another network configuration uses the same line: `linedata` is keyed by
  `idLine` only, so writing it would change that year too.

Every line is written in one transaction. With `dry_run = true` the plugin
checks everything and logs each old and new value, then rolls back.

::: src.plugins.update_ntc.nexus_e_plugin
    options:
        members:
            - NexusePlugin
            - Parameters
            - read_border_ntcs
            - NtcUpdateError
            - NtcConfigurationError
            - NtcInputFileError
            - NtcDataError
