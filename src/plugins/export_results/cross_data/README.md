# Vendored CROSS data-model vocabulary

`dim_tech_generation.csv`, `dim_use_elec.csv` and `dim_tech_storage.csv` are
the controlled vocabularies of the CROSS data model. They are **copies of
somebody else's data** — do not edit them by hand.

| | |
|---|---|
| Source | <https://github.com/sweet-cross/data-model> (`data/dimensions/dimensions.xlsx`) |
| Bundle version | `0.2.3` (see `VERSION`) |
| Retrieved | 2026-09-04 (0.2.3 added scenario rows only; the three files are unchanged since 0.2.2) |
| Columns kept | `id`, `level`, `parent_id`, `label` (`description` and `color` dropped) |

## Why they are vendored rather than fetched

`export_results` validates every identifier it emits against these files.
Fetching them at run time would make a run fail whenever the CROSS site is
unreachable, and would let the vocabulary change under a run without anyone
noticing. Copying them makes the check reproducible; the cost is that the copy
goes stale.

## Refreshing

Re-download `dimensions.xlsx` from the source above, export the three sheets
keeping the four columns listed, and bump `VERSION`. The unit tests assert the
version recorded here matches `VERSION`, so a refresh that forgets to update
this file fails the tests.

## Which dimension means what

An identifier's dimension decides the CROSS `variable` it belongs to, so the
split matters:

- `dim_tech_generation` — electricity **supply** technologies, and the only
  identifiers valid for `installed_capacity`.
- `dim_use_elec` — electricity **consumption** end-uses.

Exactly one identifier, `other`, appears in both. Every other identifier belongs
to one dimension only, which is what lets `export_results` derive supply versus
consumption instead of hard-coding lists of technology names. `other` is
therefore rejected as a mapping target: it would make that derivation ambiguous.

- `dim_tech_storage` — the identifiers of `storage_installed_volume`. Kept
  apart from the two above (its `other` would collide) and used only by
  `storage_mapping.csv`.

## `storage_mapping.csv` — the side we own

One row per input-database technology (the `Technology` label of
`getGeneratorData`) whose volume is derived, with the `national_capacity_gw`
row that aggregates it and either a CROSS storage identifier or an empty one
plus a note saying why the volume is derived but not submitted. Reservoirs
(`Dam`) have no CROSS identifier of their own and are submitted as
`electricity_other`; say so when submitting. Technologies
sharing a capacity row must share the identifier. The volumes themselves are
derived by `storage_volumes.py` from the input database and the built
capacity, because the postprocess's `national_capacity_storage_ch` can be
all zero for Switzerland.

Not listed, hence not derived: the hydrogen store (`P2G2P`). Its energy
content is not in `getGeneratorData` at all (`Emax` is NULL there; it lives
in `getGeneratorData_Extra` as `Emax_h2stor`), and CROSS wants stored
hydrogen under its `h2_*` identifiers, not the electric equivalent Nexus-e
would report.

## `submission_contract.yaml`

The Frictionless contract of the submission file, as received from the CROSS
team on 2026-09-04 as `pathfinder_submission.yaml`. Its `tableschema` fixes
the columns of the long submission table that `export_results` writes; the
unit tests assert that `CROSS_SUBMISSION_COLUMNS` in `cross.py` matches those
fields in order. Its `extraction.targets` list the variables CROSS routes by
the `variable` column and the result contract each is validated against — a
variable absent from that list is not accepted. A copy of somebody else's
contract: replace the whole file when CROSS sends a new one.

## `value_bounds.csv`

Inclusive `minimum`/`maximum` per CROSS variable, transcribed from the
published Frictionless result contracts (`data/results/*.yaml` in the source
repository, same bundle). Covers the variables this exporter emits; extend it
when a new variable is added. CROSS's contract — never tune these to make a
run pass. When refreshing the dimension files, check the result contracts for
changed bounds too.

## `technology_mapping.csv` — the side we own

One row per Nexus-e technology. Either `cross_identifier` is set (the row is
translated) or `exclusion_kind` is set (the row is deliberately not submitted):

- `structural` — an aggregate or derived quantity that must never be submitted
  (it would double-count or restate other rows), or, exceptionally, a
  documented reporting decision — the HP Shift rows carry theirs in the note.
  Never checked against values.
- `expected_negligible` — a quantity that should be zero or should net out.
  Rows sharing a `negligible_group` are **netted with sign** before the check
  (the two halves of a shift pair cancel); if the group's net energy exceeds
  1 GWh, the module raises instead of dropping real energy.

Negligibility applies to energy tables only. For `installed_capacity` every
excluded technology is dropped structurally: a shift capability or a shedding
capacity is not an installed generation capacity and has no CROSS identifier.

## What CROSS cannot represent

**Charging capacity.** `installed_capacity` draws on `dim_tech_generation`,
which has `phs_out`, `battery_out` and `storage_elec_other` but **no
charging-side identifier** — `phs_in` and `battery_in` exist only in
`dim_use_elec`. A pumped-hydro plant's pump rating and turbine rating are
genuinely different numbers, and only the turbine rating survives the
translation. `export_results` therefore drops charging rows from
`installed_capacity` because the target vocabulary has nowhere to put them,
not because the two ratings are interchangeable.

**Fuel origin.** The methane branch splits by plant type and CCS status only,
so synthetic and fossil gas share an identifier.
