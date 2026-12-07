"""The CROSS data model implementation of the export_results plugin.

Everything specific to the CROSS submission format lives here: the published
contract (category columns, dimensions, value bounds), the technology mapping
with its exclusion kinds, the transformations from Nexus-e results tables to
CrossVariable records, and the CrossExporter that writes the submission
table. The format-neutral plugin shell is export_results.py; a future format
gets its own sibling module and data folder.
"""

import logging
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd

from .exporter import (
    Config,
    MappingError,
    ResultsExporter,
    Run,
    SourceTableError,
    SubmissionError,
    engine_for,
    read_table,
    write_table,
)
from .storage_volumes import (
    read_generator_units,
    storage_volumes,
)


CROSS_SUBMISSION_COLUMNS = [
    "model",
    "scenario_group",
    "scenario_name",
    "scenario_variant",
    "variable",
    "use_technology_fuel",
    "country",
    "time_resolution",
    "timestamp",
    "unit",
    "value",
]
"""The columns of a CROSS submission file, in the order of the tableschema
in cross_data/submission_contract.yaml. CROSS's contract."""

CROSS_CATEGORY_COLUMNS = [
    column
    for column in CROSS_SUBMISSION_COLUMNS
    if column not in ("timestamp", "value")
]
"""The columns that identify one series; a series has one value per timestamp."""

SUPPLY_DIMENSION = "dim_tech_generation"  # CROSS's contract
CONSUMPTION_DIMENSION = "dim_use_elec"  # CROSS's contract
STORAGE_DIMENSION = "dim_tech_storage"  # CROSS's contract
STORAGE_VOLUME_VARIABLE = "storage_installed_volume"  # CROSS's contract

# Our policy: the two exclusion_kind values technology_mapping.csv may use.
STRUCTURAL = "structural"
EXPECTED_NEGLIGIBLE = "expected_negligible"

MWH_PER_TWH = 1_000_000.0
GWH_PER_TWH = 1_000.0
CHF_PER_BCHF = 1_000_000_000.0

NEGLIGIBLE_NET_TWH = 1e-3
"""Net energy (1 GWh) above which an expected-negligible exclusion raises.
Our policy; deliberately a code constant rather than a playlist parameter,
so raising the alarm threshold is a reviewed change."""

TECHNOLOGY_COLUMN = "Row"
"""Column holding the Nexus-e technology name in every results table.
Nexus-e's own postprocess layout."""

DIMENSION_COLUMNS = ("id", "level", "parent_id", "label")
"""Columns of the vendored dimension files: CROSS's names, the subset we keep
(cross_data/README.md)."""

MAPPING_COLUMNS = (
    "nexus_technology", "cross_identifier", "exclusion_kind", "negligible_group", "note"
)
"""Columns of technology_mapping.csv. Our policy."""

BOUNDS_COLUMNS = ("variable", "minimum", "maximum")
"""Columns of value_bounds.csv. Our layout; the values are CROSS's contract."""

STORAGE_MAPPING_COLUMNS = ("input_technology", "capacity_row", "cross_identifier", "note")
"""Columns of storage_mapping.csv. Our layout."""

MAX_REPORTED_OFFENDERS = 10
"""Cap on the offending rows an error message lists."""

NON_TRANSIT_SUFFIXES = {"imports": " Imports_Non_Transit", "exports": " Exports_Non_Transit"}
"""Per-border columns of the monthly flows table holding the electricity
that starts or ends in the country. The postprocess takes the
smaller of imports and exports in each hour as transit and splits the rest
across the borders. Nexus-e's postprocess layout."""


@dataclass
class CrossVariable:
    """One row of a CROSS submission file.

    `timestamp` + `value` let a single record type carry annual ("2050") and
    monthly ("01.2050") values; time_resolution says which one a row is.
    """

    scenario_group: str
    scenario_name: str
    scenario_variant: str
    variable: str
    use_technology_fuel: str
    country: str
    unit: str
    time_resolution: str
    timestamp: str
    value: float
    model: str = "nexuse"

    def __post_init__(self):
        """Reject negative values; CROSS accepts positive magnitudes only."""
        if self.value < 0:
            raise SubmissionError(
                f"export_results: {self.variable}/{self.use_technology_fuel} "
                f"at {self.timestamp} is negative ({self.value}); the CROSS data "
                f"model accepts positive magnitudes only."
            )


@dataclass
class TechnologyMapping:
    """The Nexus-e side of the translation, from technology_mapping.csv."""

    to_cross: dict[str, str]
    """Nexus-e technology name -> CROSS identifier."""
    structural: set[str]
    """Excluded by definition (aggregates, derived quantities); never checked."""
    negligible_group: dict[str, str]
    """Excluded name -> group whose signed net energy must stay negligible."""

    def known(self) -> set[str]:
        """Every Nexus-e technology name the mapping accounts for."""
        return self.to_cross.keys() | self.structural | self.negligible_group.keys()


@dataclass
class StorageMapping:
    """The Nexus-e side of the storage translation, from storage_mapping.csv."""

    capacity_row_of: dict[str, str]
    """Input-database technology -> row of national_capacity_gw aggregating it."""
    to_cross: dict[str, str]
    """Capacity row -> CROSS storage identifier; excluded rows are absent."""


def load_storage_vocabulary(data_folder: Path) -> set[str]:
    """The published CROSS storage identifiers, from dim_tech_storage.csv."""
    dimension_file = data_folder / f"{STORAGE_DIMENSION}.csv"
    if not dimension_file.is_file():
        raise MappingError(
            f"export_results: vendored vocabulary {dimension_file} is "
            f"missing; see {data_folder / 'README.md'} to restore it."
        )
    dimension_table = pd.read_csv(dimension_file)
    _check_columns(dimension_table, DIMENSION_COLUMNS, dimension_file)
    return set(dimension_table["id"])


def load_storage_mapping(mapping_file: Path, storage_vocabulary: set[str]) -> StorageMapping:
    """Read storage_mapping.csv; the rows sharing a capacity row must agree."""
    if not mapping_file.is_file():
        raise MappingError(f"export_results: mapping file {mapping_file} is missing.")
    mapping_table = pd.read_csv(mapping_file)
    _check_columns(mapping_table, STORAGE_MAPPING_COLUMNS, mapping_file)
    blank_keys = mapping_table[["input_technology", "capacity_row"]].isna().any(axis=1)
    if blank_keys.any():
        raise MappingError(
            f"export_results: {mapping_file.name} has rows without an "
            f"input_technology or capacity_row: lines "
            f"{[index + 2 for index in mapping_table.index[blank_keys]]}."
        )
    optional = ["cross_identifier", "note"]
    mapping_table[optional] = mapping_table[optional].fillna("")
    capacity_row_of: dict[str, str] = {}
    identifier_of_row: dict[str, str] = {}  # "" marks an excluded row
    for row in mapping_table.itertuples(index=False):
        identifier = str(row.cross_identifier).strip()
        if identifier and identifier not in storage_vocabulary:
            raise MappingError(
                f"export_results: {mapping_file.name} maps {row.input_technology!r} "
                f"to {identifier!r}, which is not in the vendored "
                f"{STORAGE_DIMENSION}.csv."
            )
        if row.input_technology in capacity_row_of:
            raise MappingError(
                f"export_results: {mapping_file.name} lists "
                f"{row.input_technology!r} twice."
            )
        capacity_row_of[row.input_technology] = row.capacity_row
        earlier = identifier_of_row.setdefault(row.capacity_row, identifier)
        if earlier != identifier:
            raise MappingError(
                f"export_results: {mapping_file.name} maps capacity row "
                f"{row.capacity_row!r} to both {earlier!r} and {identifier!r}; "
                f"every technology aggregated into one row must share the "
                f"CROSS identifier, or all be excluded."
            )
    to_cross = {
        capacity_row: identifier
        for capacity_row, identifier in identifier_of_row.items()
        if identifier
    }
    return StorageMapping(capacity_row_of, to_cross)


def _check_columns(
    frame: pd.DataFrame, expected: tuple[str, ...], source_file: Path
) -> None:
    """Raise unless a vendored CSV has exactly the expected columns, in order."""
    if list(frame.columns) != list(expected):
        raise MappingError(
            f"export_results: {source_file} must have columns {list(expected)}; "
            f"found {list(frame.columns)}."
        )


def load_cross_vocabulary(data_folder: Path) -> tuple[dict[str, str], set[str]]:
    """Map every published CROSS identifier to its dimension.

    Also returns the identifiers appearing in both dimensions (exactly
    {"other"} in bundle 0.2.3), which are rejected as mapping targets.
    """
    vocabulary: dict[str, str] = {}
    ambiguous: set[str] = set()
    for dimension in (SUPPLY_DIMENSION, CONSUMPTION_DIMENSION):
        dimension_file = data_folder / f"{dimension}.csv"
        if not dimension_file.is_file():
            raise MappingError(
                f"export_results: vendored vocabulary {dimension_file} is "
                f"missing; see {data_folder / 'README.md'} to restore it."
            )
        dimension_table = pd.read_csv(dimension_file)
        _check_columns(dimension_table, DIMENSION_COLUMNS, dimension_file)
        for identifier in dimension_table["id"]:
            if identifier in vocabulary:
                ambiguous.add(identifier)
            vocabulary[identifier] = dimension
    return vocabulary, ambiguous


def load_technology_mapping(
    mapping_file: Path, vocabulary: dict[str, str], ambiguous: set[str]
) -> TechnologyMapping:
    """Read technology_mapping.csv, validating targets and exclusion kinds."""
    if not mapping_file.is_file():
        raise MappingError(
            f"export_results: mapping file {mapping_file} is missing."
        )
    mapping_table = pd.read_csv(mapping_file).fillna("")
    _check_columns(mapping_table, MAPPING_COLUMNS, mapping_file)
    to_cross: dict[str, str] = {}
    structural: set[str] = set()
    negligible_group: dict[str, str] = {}
    for row in mapping_table.itertuples(index=False):
        name = row.nexus_technology
        identifier = str(row.cross_identifier).strip()
        kind = str(row.exclusion_kind).strip()
        if identifier and kind:
            raise MappingError(
                f"export_results: {name!r} in {mapping_file.name} has both a "
                f"cross_identifier and an exclusion_kind; a technology is "
                f"either translated or excluded, not both."
            )
        if identifier:
            if identifier in ambiguous:
                raise MappingError(
                    f"export_results: {name!r} maps to {identifier!r}, which "
                    f"appears in more than one CROSS dimension, so supply "
                    f"versus consumption would be ambiguous. Pick a specific "
                    f"identifier."
                )
            if identifier not in vocabulary:
                raise MappingError(
                    f"export_results: {mapping_file.name} maps {name!r} to "
                    f"{identifier!r}, which is not in the vendored CROSS "
                    f"vocabulary. Valid identifiers are listed in the "
                    f"dimension files next to it."
                )
            if identifier in NON_TRANSIT_SUFFIXES:
                raise MappingError(
                    f"export_results: {mapping_file.name} maps {name!r} to "
                    f"{identifier!r}, which flow_records writes from the "
                    f"monthly flows table; mark {name!r} structural so each "
                    f"cell has one source."
                )
            to_cross[name] = identifier
        elif kind == STRUCTURAL:
            structural.add(name)
        elif kind == EXPECTED_NEGLIGIBLE:
            negligible_group[name] = str(row.negligible_group).strip() or name
        else:
            raise MappingError(
                f"export_results: {name!r} in {mapping_file.name} needs either "
                f"a cross_identifier or an exclusion_kind in "
                f"[{STRUCTURAL}, {EXPECTED_NEGLIGIBLE}]; got {kind!r}."
            )
    return TechnologyMapping(to_cross, structural, negligible_group)


def load_value_bounds(data_folder: Path) -> dict[str, tuple[float, float]]:
    """Read the per-variable value bounds vendored from the CROSS contracts."""
    bounds_file = data_folder / "value_bounds.csv"
    if not bounds_file.is_file():
        raise MappingError(
            f"export_results: vendored value_bounds.csv is missing from "
            f"{data_folder}; see {data_folder / 'README.md'} to restore it."
        )
    bounds_table = pd.read_csv(bounds_file)
    _check_columns(bounds_table, BOUNDS_COLUMNS, bounds_file)
    bounds: dict[str, tuple[float, float]] = {}
    for row in bounds_table.itertuples(index=False):
        low, high = float(row.minimum), float(row.maximum)
        if low > high:
            raise MappingError(
                f"export_results: {bounds_file} has minimum > maximum for "
                f"{row.variable!r} ({low} > {high})."
            )
        bounds[row.variable] = (low, high)
    return bounds


def cross_variable_name(dimension: str, unit: str, monthly: bool = False) -> str:
    """Derive the CROSS variable from the dimension an identifier belongs to."""
    if unit == "GW":
        if dimension != SUPPLY_DIMENSION:
            raise SubmissionError(
                f"export_results: installed_capacity accepts only "
                f"{SUPPLY_DIMENSION} identifiers, not {dimension}."
            )
        return "installed_capacity"
    side = "supply" if dimension == SUPPLY_DIMENSION else "consumption"
    return f"electricity_{side}_monthly" if monthly else f"electricity_{side}"


def _check_technologies_known(
    technologies: set[str],
    mapping: TechnologyMapping,
    run: Run,
    source_table: str,
) -> None:
    """Raise when a technology is neither mapped nor a declared exclusion."""
    unknown = sorted(technologies - mapping.known())
    if unknown:
        raise MappingError(
            f"export_results: {source_table} in {run.schema} contains "
            f"technologies missing from technology_mapping.csv: {unknown}. "
            f"Map each one, or list it as an exclusion."
        )


def annual_records(
    measurements: pd.DataFrame,
    run: Run,
    settings: Config,
    mapping: TechnologyMapping,
    vocabulary: dict[str, str],
    unit: str,
    divisor: float,
    source_table: str,
) -> list[CrossVariable]:
    """Translate one annual results table into CROSS records for one run."""
    if TECHNOLOGY_COLUMN not in measurements.columns:
        raise SourceTableError(
            f"export_results: {source_table} in {run.schema} has no "
            f"{TECHNOLOGY_COLUMN!r} column; found {list(measurements.columns)}."
        )
    year_column = str(run.year)
    if year_column not in measurements.columns:
        raise SourceTableError(
            f"export_results: {source_table} in {run.schema} has no column "
            f"{year_column!r}; found {list(measurements.columns)}. The run's "
            f"year must match the schema's own year label."
        )
    _check_technologies_known(
        set(measurements[TECHNOLOGY_COLUMN]), mapping, run, source_table
    )
    if measurements[year_column].isna().any():
        null_rows = measurements.loc[
            measurements[year_column].isna(), TECHNOLOGY_COLUMN
        ].tolist()
        raise SourceTableError(
            f"export_results: {source_table} in {run.schema} has NULL values "
            f"for {null_rows}."
        )
    if unit == "TWh":
        _check_negligible_net(
            measurements, run, mapping, divisor, source_table, year_column
        )

    translated = measurements[
        measurements[TECHNOLOGY_COLUMN].isin(mapping.to_cross)
    ]
    if unit == "GW":
        # Charging and consumption concepts have no capacity identifier in
        # CROSS (cross_data/README.md): dropped by design.
        supply_side = (
            translated[TECHNOLOGY_COLUMN].map(mapping.to_cross).map(vocabulary)
            == SUPPLY_DIMENSION
        )
        translated = translated[supply_side]
    summed: dict[str, float] = {}
    for name, raw_value in zip(
        translated[TECHNOLOGY_COLUMN], translated[year_column]
    ):
        identifier = mapping.to_cross[name]
        summed[identifier] = (
            summed.get(identifier, 0.0) + abs(float(raw_value)) / divisor
        )

    return [
        CrossVariable(
            scenario_group=settings.scenario_group,
            scenario_name=run.scenario_name,
            scenario_variant=run.scenario_variant,
            variable=cross_variable_name(vocabulary[identifier], unit),
            use_technology_fuel=identifier,
            country=settings.country,
            unit=unit,
            time_resolution="annual",
            timestamp=str(run.year),
            value=value,
            model=settings.model,
        )
        for identifier, value in summed.items()
    ]


def _check_negligible_net(
    measurements: pd.DataFrame,
    run: Run,
    mapping: TechnologyMapping,
    divisor: float,
    source_table: str,
    year_column: str,
) -> None:
    """Raise if an expected-negligible exclusion group carries real energy."""
    tracked = measurements[
        measurements[TECHNOLOGY_COLUMN].isin(mapping.negligible_group)
    ]
    nets: dict[str, float] = {}
    members: dict[str, list[str]] = {}
    for name, raw_value in zip(
        tracked[TECHNOLOGY_COLUMN], tracked[year_column]
    ):
        group = mapping.negligible_group[name]
        nets[group] = nets.get(group, 0.0) + float(raw_value) / divisor
        members.setdefault(group, []).append(name)
    offenders = {
        group: net for group, net in nets.items() if abs(net) > NEGLIGIBLE_NET_TWH
    }
    if offenders:
        details = "; ".join(
            f"{group} ({', '.join(members[group])}): net {net:+.4f} TWh"
            for group, net in sorted(offenders.items())
        )
        raise MappingError(
            f"export_results: expected-negligible exclusions in {source_table} "
            f"of {run.schema} carry real energy — {details}. Threshold: "
            f"{NEGLIGIBLE_NET_TWH} TWh. Map these technologies in "
            f"technology_mapping.csv, or revisit the exclusion "
            f"(cross_data/README.md explains the exclusion kinds)."
        )


def check_months_complete(
    measurements: pd.DataFrame, run: Run, source_table: str
) -> None:
    """Raise unless the Month column holds exactly the twelve months once."""
    if "Month" not in measurements.columns:
        raise SourceTableError(
            f"export_results: {source_table} in {run.schema} has no 'Month' "
            f"column; found {list(measurements.columns)}."
        )
    months = sorted(int(month) for month in measurements["Month"])
    if months != list(range(1, 13)):
        raise SourceTableError(
            f"export_results: {source_table} in {run.schema} must hold months "
            f"1..12 exactly once; found {months}."
        )


def flow_records(
    flows: pd.DataFrame, run: Run, settings: Config
) -> list[CrossVariable]:
    """Imports and exports, monthly and annual, from the non-transit columns.

    Transit is excluded; the annual cell is the sum of the twelve
    months, so both resolutions come from this one table. The generation
    tables' gross Imports/Exports rows are structural exclusions.
    """
    check_months_complete(flows, run, "monthly flows")
    dimensions = {"imports": SUPPLY_DIMENSION, "exports": CONSUMPTION_DIMENSION}
    records: list[CrossVariable] = []
    for identifier, dimension in dimensions.items():
        suffix = NON_TRANSIT_SUFFIXES[identifier]
        border_columns = [c for c in flows.columns if c.endswith(suffix)]
        if not border_columns:
            raise SourceTableError(
                f"export_results: monthly flows in {run.schema} have no "
                f"per-border {suffix.strip()!r} columns; found "
                f"{list(flows.columns)}."
            )
        if flows[border_columns].isna().any().any():
            raise SourceTableError(
                f"export_results: monthly flows in {run.schema} have NULL "
                f"values in {border_columns}."
            )
        monthly_twh = flows[border_columns].sum(axis=1).abs() / GWH_PER_TWH
        cells = [
            ("monthly", f"{int(month):02d}.{run.year}", float(value))
            for month, value in zip(flows["Month"], monthly_twh)
        ]
        cells.append(("annual", str(run.year), float(monthly_twh.sum())))
        for resolution, timestamp, value in cells:
            records.append(
                CrossVariable(
                    scenario_group=settings.scenario_group,
                    scenario_name=run.scenario_name,
                    scenario_variant=run.scenario_variant,
                    variable=cross_variable_name(
                        dimension, "TWh", monthly=resolution == "monthly"
                    ),
                    use_technology_fuel=identifier,
                    country=settings.country,
                    unit="TWh",
                    time_resolution=resolution,
                    timestamp=timestamp,
                    value=value,
                    model=settings.model,
                )
            )
    return records


def monthly_technology_records(
    measurements: pd.DataFrame,
    run: Run,
    settings: Config,
    mapping: TechnologyMapping,
    vocabulary: dict[str, str],
    divisor: float,
    source_table: str,
) -> list[CrossVariable]:
    """Translate a Month-by-technology table into monthly CROSS records.

    Exclusions drop without a monthly netting check: their legitimacy is an
    annual property, enforced per run by the annual transform (design
    document, resolved questions).
    """
    check_months_complete(measurements, run, source_table)
    technology_columns = [column for column in measurements.columns if column != "Month"]
    _check_technologies_known(set(technology_columns), mapping, run, source_table)
    null_columns = [
        column for column in technology_columns
        if measurements[column].isna().any()
    ]
    if null_columns:
        raise SourceTableError(
            f"export_results: {source_table} in {run.schema} has NULL values "
            f"in {null_columns}."
        )
    translated_columns = [
        column for column in technology_columns if column in mapping.to_cross
    ]
    summed: dict[tuple[str, str], float] = {}
    for column in translated_columns:
        identifier = mapping.to_cross[column]
        for month, raw_value in zip(measurements["Month"], measurements[column]):
            timestamp = f"{int(month):02d}.{run.year}"
            summed[(identifier, timestamp)] = (
                summed.get((identifier, timestamp), 0.0)
                + abs(float(raw_value)) / divisor
            )
    return [
        CrossVariable(
            scenario_group=settings.scenario_group,
            scenario_name=run.scenario_name,
            scenario_variant=run.scenario_variant,
            variable=cross_variable_name(
                vocabulary[identifier], "TWh", monthly=True
            ),
            use_technology_fuel=identifier,
            country=settings.country,
            unit="TWh",
            time_resolution="monthly",
            timestamp=timestamp,
            value=value,
            model=settings.model,
        )
        for (identifier, timestamp), value in summed.items()
    ]


def system_cost_records(
    costs: pd.DataFrame, run: Run, settings: Config
) -> list[CrossVariable]:
    """Sum the systemcosts_percosttype components into total_system_costs.

    The five components are disjoint by construction (Variable Operation is
    Swiss generators only; Trading is the separate cross-border cash flow of
    import costs minus export revenues, congestion rent excluded), so the sum
    is the net annual cost of the Swiss system, converted to BCHF. The CROSS
    row carries an empty use_technology_fuel, as in the published templates.
    """
    year_column = str(run.year)
    if TECHNOLOGY_COLUMN not in costs.columns or year_column not in costs.columns:
        raise SourceTableError(
            f"export_results: systemcosts table in {run.schema} must have "
            f"columns {TECHNOLOGY_COLUMN!r} and {year_column!r}; found "
            f"{list(costs.columns)}."
        )
    expected_rows = {
        f"Investments {run.year}",
        f"Transmission {run.year}",
        "Variable Operation",
        "Fixed Operation",
        "Trading",
    }
    found_rows = set(costs[TECHNOLOGY_COLUMN])
    if found_rows != expected_rows:
        raise SourceTableError(
            f"export_results: systemcosts table in {run.schema} has components "
            f"{sorted(found_rows)}; expected exactly {sorted(expected_rows)}."
        )
    if costs[year_column].isna().any():
        raise SourceTableError(
            f"export_results: systemcosts table in {run.schema} has NULL values."
        )
    total_bchf = float(costs[year_column].sum()) / CHF_PER_BCHF
    return [
        CrossVariable(
            scenario_group=settings.scenario_group,
            scenario_name=run.scenario_name,
            scenario_variant=run.scenario_variant,
            variable="total_system_costs",
            use_technology_fuel="",
            country=settings.country,
            unit="BCHF",
            time_resolution="annual",
            timestamp=str(run.year),
            value=total_bchf,
            model=settings.model,
        )
    ]


def storage_volume_records(
    volumes_mwh: dict[str, float], run: Run, settings: Config, mapping: StorageMapping
) -> list[CrossVariable]:
    """Translate per-row storage volumes into storage_installed_volume records.

    Rows without a CROSS identifier in storage_mapping.csv are derived but
    not submitted.
    """
    summed: dict[str, float] = {}
    for capacity_row, identifier in mapping.to_cross.items():
        summed[identifier] = summed.get(identifier, 0.0) + volumes_mwh[capacity_row] / MWH_PER_TWH
    return [
        CrossVariable(
            scenario_group=settings.scenario_group,
            scenario_name=run.scenario_name,
            scenario_variant=run.scenario_variant,
            variable=STORAGE_VOLUME_VARIABLE,
            use_technology_fuel=identifier,
            country=settings.country,
            unit="TWh",
            time_resolution="annual",
            timestamp=str(run.year),
            value=volume_twh,
            model=settings.model,
        )
        for identifier, volume_twh in summed.items()
    ]


def merge_within_run(records: list[CrossVariable]) -> list[CrossVariable]:
    """Sum records that several Nexus-e sources map onto one CROSS cell.

    Legitimate within one run (two sources feed electrolysis); the same cell
    from two runs is a configuration error: check_no_duplicate_cells.
    """
    merged: dict[tuple, CrossVariable] = {}
    for record in records:
        key = _cell_key(record)
        if key in merged:
            merged[key].value += record.value
        else:
            merged[key] = record
    return list(merged.values())


def check_no_duplicate_cells(records: list[CrossVariable]) -> None:
    """Raise when two runs claim the same scenario-and-timestamp cell."""
    seen: set[tuple] = set()
    for record in records:
        key = _cell_key(record)
        if key in seen:
            raise SubmissionError(
                f"export_results: two runs write the same cell "
                f"{record.scenario_name}/{record.scenario_variant}/"
                f"{record.variable}/{record.use_technology_fuel} at "
                f"{record.timestamp}. Each scenario and timestamp may come "
                f"from exactly one run."
            )
        seen.add(key)


def _cell_key(record: CrossVariable) -> tuple:
    """Key one submission cell: the category columns plus the timestamp."""
    return tuple(getattr(record, column) for column in CROSS_CATEGORY_COLUMNS) + (
        record.timestamp,
    )


def submission_table(
    records: list[CrossVariable], value_bounds: dict[str, tuple[float, float]]
) -> pd.DataFrame:
    """Lay records out as the long submission table, one row per cell.

    Enforces the contract's column order, chronological order within each
    series, complete coverage (every series of a time resolution holds every
    timestamp of that resolution) and the published value bounds.
    """
    if not records:
        raise SubmissionError("export_results: no runs produced any records.")
    submission = pd.DataFrame([asdict(record) for record in records])
    submission["_order"] = submission["timestamp"].map(_timestamp_sort_key)
    submission = submission.sort_values(CROSS_CATEGORY_COLUMNS + ["_order"], kind="stable")
    submission = submission[CROSS_SUBMISSION_COLUMNS].reset_index(drop=True)
    _check_complete_coverage(submission)
    _check_value_bounds(submission, value_bounds)
    return submission


def _timestamp_sort_key(timestamp: str) -> tuple[int, int]:
    """Order timestamps chronologically: by year, then by month within it."""
    if "." in timestamp:
        month, year = timestamp.split(".")
        return (int(year), int(month))
    return (int(timestamp), 0)


def _check_complete_coverage(submission: pd.DataFrame) -> None:
    """Raise when a series misses a timestamp its time resolution reports."""
    for resolution, of_resolution in submission.groupby("time_resolution"):
        expected = set(of_resolution["timestamp"])
        covered = of_resolution.groupby(CROSS_CATEGORY_COLUMNS)["timestamp"].agg(set)
        incomplete = covered[covered != expected]
        if incomplete.empty:
            continue
        offenders = [
            f"{series[CROSS_CATEGORY_COLUMNS.index('scenario_name')]}/"
            f"{series[CROSS_CATEGORY_COLUMNS.index('use_technology_fuel')]} "
            f"missing {sorted(expected - timestamps, key=_timestamp_sort_key)}"
            for series, timestamps in incomplete.head(MAX_REPORTED_OFFENDERS).items()
        ]
        raise SubmissionError(
            f"export_results: {len(incomplete)} {resolution} series are "
            f"incomplete — every scenario must cover every reported "
            f"timestamp, or CROSS rejects the gap on upload. First "
            f"offenders: {offenders}."
        )


def _check_value_bounds(
    submission: pd.DataFrame, value_bounds: dict[str, tuple[float, float]]
) -> None:
    """Raise when a variable has no published bounds or a value falls outside them."""
    for variable, values in submission.groupby("variable")["value"]:
        if variable not in value_bounds:
            raise SubmissionError(
                f"export_results: {variable} has no bounds in value_bounds.csv; "
                f"add its minimum and maximum from the CROSS result contract."
            )
        low, high = value_bounds[variable]
        if ((values < low) | (values > high)).any():
            raise SubmissionError(
                f"export_results: {variable} has values outside the published "
                f"CROSS bounds [{low}, {high}] (largest seen: "
                f"{float(values.max())}). Check the source table's units."
            )


class CrossExporter(ResultsExporter):
    """Write finished result schemas as one CROSS submission table."""

    def __init__(
        self,
        settings: Config,
        runs: list[Run],
        data_folder: Path,
        output_engine_url: str,
        input_engine_url: str,
    ) -> None:
        """Hold the settings, runs, data folder and the two connection recipes."""
        self.settings = settings
        self.runs = runs
        self.data_folder = data_folder
        self.output_engine_url = output_engine_url
        self.input_engine_url = input_engine_url

    def export_all_variables(self) -> None:
        """Read every configured schema and write the submission table."""
        value_bounds = load_value_bounds(self.data_folder)
        records = self._convert_all_variables()
        submission = submission_table(records, value_bounds)
        row_counts = ", ".join(
            f"{count} {resolution}"
            for resolution, count in submission["time_resolution"].value_counts().items()
        )
        logging.info("export_results: submission holds %s rows", row_counts)
        write_table(
            submission,
            Path(self.settings.results_folder) / "cross_export",
            self.settings.output_name,
            self.settings.file_formats,
        )

    def _convert_all_variables(self) -> list[CrossVariable]:
        """Get the data from Nexus-e and return CROSS compatible records."""
        vocabulary, ambiguous = load_cross_vocabulary(self.data_folder)
        mapping = load_technology_mapping(
            self.data_folder / "technology_mapping.csv", vocabulary, ambiguous
        )
        storage_mapping = load_storage_mapping(
            self.data_folder / "storage_mapping.csv",
            load_storage_vocabulary(self.data_folder),
        )
        records: list[CrossVariable] = []
        for run in self.runs:
            records.extend(
                self._convert_run(run, mapping, vocabulary, storage_mapping)
            )
        check_no_duplicate_cells(records)
        return records

    def _convert_run(
        self,
        run: Run,
        mapping: TechnologyMapping,
        vocabulary: dict[str, str],
        storage_mapping: StorageMapping,
    ) -> list[CrossVariable]:
        """Read one result schema and translate its tables into CROSS records."""
        logging.info(
            "export_results: reading %s as %s/%s, year %s",
            run.schema,
            run.scenario_name,
            run.scenario_variant,
            run.year,
        )
        country = self.settings.country.lower()
        capacity_table = f"national_capacity_gw_{country}"
        annual_sources = [
            (f"national_generation_annual_twh_c_{country}", "TWh", 1.0),
            (capacity_table, "GW", 1.0),
            (f"demand_annual_c_{country}", "TWh", MWH_PER_TWH),
        ]
        records: list[CrossVariable] = []
        with engine_for(self.output_engine_url, run.schema).connect() as connection:
            annual_tables = {
                source_table: read_table(connection, source_table, run)
                for source_table, _, _ in annual_sources
            }
            for source_table, unit, divisor in annual_sources:
                records.extend(
                    annual_records(
                        annual_tables[source_table],
                        run,
                        self.settings,
                        mapping,
                        vocabulary,
                        unit,
                        divisor,
                        source_table,
                    )
                )
            flows_table = f"cross_country_flows_monthly_c_{country}_{run.year}"
            records.extend(
                flow_records(
                    read_table(connection, flows_table, run),
                    run,
                    self.settings,
                )
            )
            monthly_sources = [
                (f"national_generation_monthly_twh_c_{country}_{run.year}", 1.0),
                (f"demand_monthly_c_{country}_{run.year}", MWH_PER_TWH),
            ]
            costs_table = (
                f"systemcosts_percosttype_"
                f"{self.settings.system_costs_discount_percent}_an"
            )
            records.extend(
                system_cost_records(
                    read_table(connection, costs_table, run),
                    run,
                    self.settings,
                )
            )
            for source_table, divisor in monthly_sources:
                records.extend(
                    monthly_technology_records(
                        read_table(connection, source_table, run),
                        run,
                        self.settings,
                        mapping,
                        vocabulary,
                        divisor,
                        source_table,
                    )
                )
        input_engine = engine_for(self.input_engine_url, run.input_database)
        with input_engine.connect() as input_connection:
            units = read_generator_units(input_connection, run)
        volumes_mwh = storage_volumes(
            units,
            annual_tables[capacity_table],
            run,
            self.settings.country,
            storage_mapping.capacity_row_of,
        )
        records.extend(
            storage_volume_records(volumes_mwh, run, self.settings, storage_mapping)
        )
        return merge_within_run(records)

