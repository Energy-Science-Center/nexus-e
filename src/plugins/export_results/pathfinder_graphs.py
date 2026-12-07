"""Data files behind the PATHFNDR synthesis report figures.

One file per figure, with the columns agreed with the CROSS team,
delivered next to the CROSS submission. They are
not CROSS data-model variables and pass through no contract, so each
function below defines its file's columns. One function per figure,
selected by name from the playlist's `graph_files` list; each returns one
row per run and period.
"""

import logging
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from .cross import (
    GWH_PER_TWH,
    MWH_PER_TWH,
    NON_TRANSIT_SUFFIXES,
    TECHNOLOGY_COLUMN,
    check_months_complete,
    system_cost_records,
)
from .exporter import (
    Config,
    ConfigurationError,
    Run,
    SourceTableError,
    engine_for,
    read_table,
    write_table,
)

HOURS_PER_YEAR = 8760
"""The hourly tables hold one chronological non-leap year."""

WINTER_MONTHS = (10, 11, 12, 1, 2, 3)
"""Winter is October to March and summer the other six months, the
hydrological half-years of the Swiss electricity statistics. Our policy for
the seasonal rows."""

MONTH_OF_HOUR = pd.date_range("2001-01-01", periods=HOURS_PER_YEAR, freq="h").month
"""Calendar month of each hour index of a non-leap year (2001 is one)."""

LOAD_COLUMN = "Load (Total)"
"""Hourly national load in GWh before any shifting: the sum of the four
demand profiles (base, e-mobility, heat pumps, hydrogen). Nexus-e's
postprocess layout."""

FLEXIBLE_HYDRO_ROWS = ("Hydro Dam", "Pump")
"""Capacity rows counted as flexible hydro: dams plus pumped storage, as
Statement 4 of the report defines it. Nexus-e's row names."""

SHIFT_COLUMNS = {"ev": "EMob Shift", "hp": "HP Shift"}
"""Hourly columns holding the energy moved out of its original hours by
EV and heat-pump flexibility (non-negative; the "(Up)" twins hold where it
lands)."""

NET_IMPORTS_ROW = "Imports (Net)"
NET_IMPORTS_TOLERANCE_TWH = 1e-3
"""Non-transit imports minus exports must equal the annual net-import row
to 1 GWh; a larger gap means the postprocess changed its transit split."""


@dataclass
class RunSources:
    """The tables one run contributes to the graph files."""

    flows_monthly: pd.DataFrame
    demand_annual: pd.DataFrame
    generation_annual: pd.DataFrame
    capacity: pd.DataFrame
    hourly_generation: pd.DataFrame
    costs: pd.DataFrame


def scenario_columns(run: Run, settings: Config) -> dict:
    """The columns identifying a row: the CROSS scenario labels and the year."""
    return {
        "scenario_group": settings.scenario_group,
        "scenario_name": run.scenario_name,
        "scenario_variant": run.scenario_variant,
        "year": run.year,
    }


def _year_column(table: pd.DataFrame, run: Run, table_name: str) -> str:
    """The run's year as a column name, checked to exist with a Row column."""
    year_column = str(run.year)
    if TECHNOLOGY_COLUMN not in table.columns or year_column not in table.columns:
        raise SourceTableError(
            f"export_results: {table_name} in {run.schema} must have columns "
            f"{TECHNOLOGY_COLUMN!r} and {year_column!r}; found {list(table.columns)}."
        )
    return year_column


def _check_hourly(hourly: pd.DataFrame, run: Run, columns: list[str]) -> None:
    """Raise unless the hourly table is one full year with the columns needed."""
    missing = [column for column in columns if column not in hourly.columns]
    if missing:
        raise SourceTableError(
            f"export_results: hourly generation table in {run.schema} lacks "
            f"columns {missing}; found {list(hourly.columns)}."
        )
    if "Hour" not in hourly.columns or list(hourly["Hour"]) != list(range(HOURS_PER_YEAR)):
        raise SourceTableError(
            f"export_results: hourly generation table in {run.schema} must hold "
            f"hours 0..{HOURS_PER_YEAR - 1} once each, in order."
        )
    if hourly[columns].isna().any().any():
        raise SourceTableError(
            f"export_results: hourly generation table in {run.schema} has NULL "
            f"values in {columns}."
        )


def energy_imports(sources: RunSources, run: Run, settings: Config) -> list[dict]:
    """Statement 2: non-transit imports, exports, their net, and consumption.

    Transit is excluded per hour by the postprocess (the smaller of imports
    and exports passes through); what remains starts or ends in the country.
    """
    flows = sources.flows_monthly
    check_months_complete(flows, run, "monthly flows")
    import_columns = [c for c in flows.columns if c.endswith(NON_TRANSIT_SUFFIXES["imports"])]
    export_columns = [c for c in flows.columns if c.endswith(NON_TRANSIT_SUFFIXES["exports"])]
    if not import_columns or not export_columns:
        raise SourceTableError(
            f"export_results: monthly flows in {run.schema} have no per-border "
            f"non-transit columns; found {list(flows.columns)}."
        )
    if flows[import_columns + export_columns].isna().any().any():
        raise SourceTableError(
            f"export_results: monthly flows in {run.schema} have NULL "
            f"non-transit values."
        )
    imports_twh = float(flows[import_columns].sum().sum()) / GWH_PER_TWH
    exports_twh = abs(float(flows[export_columns].sum().sum())) / GWH_PER_TWH
    net_imports_twh = imports_twh - exports_twh

    generation = sources.generation_annual
    year_column = _year_column(generation, run, "annual generation table")
    net_rows = generation.loc[generation[TECHNOLOGY_COLUMN] == NET_IMPORTS_ROW, year_column]
    if len(net_rows) != 1 or net_rows.isna().any():
        raise SourceTableError(
            f"export_results: annual generation table in {run.schema} needs one "
            f"{NET_IMPORTS_ROW!r} row with a value."
        )
    if abs(net_imports_twh - float(net_rows.iloc[0])) > NET_IMPORTS_TOLERANCE_TWH:
        raise SourceTableError(
            f"export_results: {run.schema}: non-transit imports minus exports "
            f"({net_imports_twh:.4f} TWh) disagree with {NET_IMPORTS_ROW!r} "
            f"({float(net_rows.iloc[0]):.4f} TWh); the transit split is not the "
            f"symmetric one this file assumes."
        )

    demand = sources.demand_annual
    demand_year = _year_column(demand, run, "annual demand table")
    if demand[demand_year].isna().any():
        raise SourceTableError(
            f"export_results: annual demand table in {run.schema} has NULL values."
        )
    consumption_twh = float(demand[demand_year].sum()) / MWH_PER_TWH
    return [{
        **scenario_columns(run, settings),
        "imports_twh": imports_twh,
        "exports_twh": exports_twh,
        "net_imports_twh": net_imports_twh,
        "consumption_twh": consumption_twh,
    }]


def hydro_vs_peak(sources: RunSources, run: Run, settings: Config) -> list[dict]:
    """Statement 4: flexible hydro capacity against the peak hour of demand.

    Only the annual maximum is reported: the key message compares one
    capacity with one peak. Reservoir volume is not
    repeated here; it is the electricity_other row of the submission.
    """
    capacity = sources.capacity
    year_column = _year_column(capacity, run, "capacity table")
    by_row = capacity.set_index(TECHNOLOGY_COLUMN)[year_column]
    missing = [row for row in FLEXIBLE_HYDRO_ROWS if row not in by_row.index]
    if missing or by_row[list(FLEXIBLE_HYDRO_ROWS)].isna().any():
        raise SourceTableError(
            f"export_results: capacity table in {run.schema} lacks rows "
            f"{missing or list(FLEXIBLE_HYDRO_ROWS)} or holds NULL there."
        )
    _check_hourly(sources.hourly_generation, run, [LOAD_COLUMN])
    return [{
        **scenario_columns(run, settings),
        "capacity_gw": float(by_row[list(FLEXIBLE_HYDRO_ROWS)].sum()),
        "peak_demand_max_gw": float(sources.hourly_generation[LOAD_COLUMN].max()),
    }]


def shifted_demand(sources: RunSources, run: Run, settings: Config) -> list[dict]:
    """Statement 6, first message: energy shifted by EV and HP flexibility.

    Per source and period: winter, summer and the year, so the file carries
    the frequency column the CROSS side asked for when several are given.
    """
    hourly = sources.hourly_generation
    _check_hourly(hourly, run, list(SHIFT_COLUMNS.values()))
    negative = [c for c in SHIFT_COLUMNS.values() if (hourly[c] < 0).any()]
    if negative:
        raise SourceTableError(
            f"export_results: {negative} in {run.schema} carry negative values; "
            f"this file reads the non-negative 'moved out' side of each shift "
            f"pair, so the postprocess convention has changed."
        )
    winter = pd.Series(MONTH_OF_HOUR.isin(WINTER_MONTHS), index=hourly.index)
    periods = [
        ("seasonal", "winter", winter),
        ("seasonal", "summer", ~winter),
        ("annual", "year", pd.Series(True, index=hourly.index)),
    ]
    return [
        {
            **scenario_columns(run, settings),
            "source": source,
            "frequency": frequency,
            "season": season,
            "shifted_energy_twh": float(hourly.loc[hours, column].sum()) / GWH_PER_TWH,
        }
        for source, column in SHIFT_COLUMNS.items()
        for frequency, season, hours in periods
    ]


def system_cost(sources: RunSources, run: Run, settings: Config) -> list[dict]:
    """Statement 6, second message: the annual total system cost, as submitted."""
    [record] = system_cost_records(sources.costs, run, settings)
    return [{**scenario_columns(run, settings), "system_cost_bchf": record.value}]


GRAPHS = {
    "statement2_energy_imports": energy_imports,
    "statement4_hydro_vs_peak": hydro_vs_peak,
    "statement6_shifted_demand": shifted_demand,
    "statement6_system_cost": system_cost,
}
"""Graph file name -> the function producing its rows; the playlist's
`graph_files` entries must be keys of this dictionary."""


class PathfinderGraphs:
    """Read the runs once and write one file per requested graph."""

    def __init__(
        self,
        settings: Config,
        runs: list[Run],
        engine_url: str,
    ):
        """Validate the requested graph names and hold the connection recipe."""
        unknown = [name for name in settings.graph_files if name not in GRAPHS]
        if unknown:
            raise ConfigurationError(
                f"export_results: unknown graph_files {unknown}; available: "
                f"{sorted(GRAPHS)}."
            )
        self.settings = settings
        self.runs = runs
        self.engine_url = engine_url

    def export_all(self) -> None:
        """Write <results_folder>/cross_export/<format>/<graph>.<format> files."""
        rows: dict[str, list[dict]] = {name: [] for name in self.settings.graph_files}
        for run in self.runs:
            sources = self._read_sources(run)
            for name in self.settings.graph_files:
                rows[name].extend(GRAPHS[name](sources, run, self.settings))
        output_folder = Path(self.settings.results_folder) / "cross_export"
        for name, table_rows in rows.items():
            write_table(
                pd.DataFrame(table_rows), output_folder, name, self.settings.file_formats
            )

    def _read_sources(self, run: Run) -> RunSources:
        """Read the tables of one run from the output server."""
        logging.info("export_results: reading %s for the graph files", run.schema)
        country = self.settings.country.lower()
        costs_table = (
            f"systemcosts_percosttype_{self.settings.system_costs_discount_percent}_an"
        )
        with engine_for(self.engine_url, run.schema).connect() as connection:
            flows = read_table(connection, f"cross_country_flows_monthly_c_{country}_{run.year}", run)
            demand = read_table(connection, f"demand_annual_c_{country}", run)
            generation = read_table(connection, f"national_generation_annual_twh_c_{country}", run)
            capacity = read_table(connection, f"national_capacity_gw_{country}", run)
            hourly = read_table(connection, f"national_generation_hourly_gwh_c_{country}_{run.year}", run)
            costs = read_table(connection, costs_table, run)
        return RunSources(
            flows_monthly=flows,
            demand_annual=demand,
            generation_annual=generation,
            capacity=capacity,
            hourly_generation=hourly,
            costs=costs,
        )
