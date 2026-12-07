"""The contract shared by the export_results plugin and its format modules.

Both export_results.py (the plugin shell) and each format implementation
(cross.py, and future siblings) depend on this module, and on nothing of each
other at module level — the review of the first layout asked for exactly this
to avoid a circular dependency (MR !162, discussion on cross.py imports).
"""

import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Literal, get_args

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Connection, Engine


class Format(str, Enum):
    """Data models this plugin can export to."""

    CROSS = "cross"


class FileFormat(str, Enum):
    """File types a table can be written as; the value is the extension."""

    CSV = "csv"
    PARQUET = "parquet"


DiscountPercent = Literal[0, 3, 5, 7]
"""The discount-rate variants the postprocess produces (systemcosts_*_<n>_*)."""


class ExportResultsError(Exception):
    """Base of every error export_results raises deliberately."""


class ConfigurationError(ExportResultsError):
    """The playlist parameters cannot describe a valid export."""


class MappingError(ExportResultsError):
    """technology_mapping.csv or the vendored CROSS data cannot translate a result."""


class SourceTableError(ExportResultsError):
    """A results table is missing, unreadable or not shaped as expected."""


class SubmissionError(ExportResultsError):
    """The translated records would not form a valid CROSS submission."""


@dataclass
class Run:
    """One finished result schema and the CROSS scenario it is submitted as."""

    schema: str
    input_database: str
    """The input database the run was optimised over (its unit list)."""
    scenario_name: str
    scenario_variant: str
    year: int

    def __post_init__(self):
        """Coerce the year, which a playlist TOML may deliver as a string."""
        self.year = int(self.year)


@dataclass
class Config:
    """Parameters of the export_results plugin, from `[modules.parameters]`."""

    host: str = "localhost"
    port: str = "3307"
    user: str = "username"
    password: str = "password"
    """The output database server, where finished result schemas live."""
    input_host: str = "localhost"
    input_port: str = "3306"
    input_user: str = "username"
    input_password: str = "password"
    """The input database server, where each run's unit list lives."""

    export_format: Format = Format.CROSS
    """Target data model; `cross` is the only one implemented."""
    scenario_group: str = ""
    """CROSS scenario group, e.g. "nuclear2025". Validated on upload."""
    country: str = "CH"
    """ISO country code; selects the per-country results tables."""
    model: str = "nexuse"
    """CROSS model id."""
    output_name: str = "cross_submission"
    """File name without extension; written once per file format as
    <results_folder>/cross_export/<file format>/<output_name>.<file format>."""
    file_formats: list[FileFormat] = field(default_factory=lambda: ["csv", "parquet"])
    """File types to write, each into its own subfolder; see FileFormat."""
    graph_files: list[str] = field(default_factory=list)
    """Report figure data files to write besides the submission, by name
    (pathfinder_graphs.GRAPHS). Empty: the submission only."""
    results_folder: str = ""
    """Injected by CoreModuleFactory, as for CentIv."""
    runs: list = field(default_factory=list)
    """One entry per result schema; see the Run dataclass for the fields."""
    system_costs_discount_percent: DiscountPercent = 5
    """Discount-rate variant of the systemcosts tables to export (0, 3, 5, 7).

    The variants are present values discounted to 2020 at the given rate,
    not annualization choices: 0 is the undiscounted cost of the reported
    year itself."""

    def __post_init__(self):
        """Coerce the enum-valued parameters, rejecting unknown values."""
        try:
            self.export_format = Format(self.export_format)
        except ValueError as error:
            raise ConfigurationError(
                f"export_results: export_format must be one of "
                f"{[f.value for f in Format]}; got {self.export_format!r}."
            ) from error
        if not self.file_formats:
            raise ConfigurationError(
                f"export_results: file_formats is empty; list at least one of "
                f"{[f.value for f in FileFormat]}."
            )
        try:
            self.file_formats = [FileFormat(f) for f in self.file_formats]
        except ValueError as error:
            raise ConfigurationError(
                f"export_results: file_formats must be a list drawn from "
                f"{[f.value for f in FileFormat]}; got {self.file_formats!r}."
            ) from error
        self.system_costs_discount_percent = int(self.system_costs_discount_percent)
        if self.system_costs_discount_percent not in get_args(DiscountPercent):
            raise ConfigurationError(
                f"export_results: system_costs_discount_percent must be one of "
                f"{get_args(DiscountPercent)} (the variants the postprocess "
                f"produces); got {self.system_costs_discount_percent}."
            )


class ResultsExporter(ABC):
    """A target data model the export_results plugin can write."""

    @abstractmethod
    def export_all_variables(self) -> None:
        """Write the configured results into this format's submission file."""


def engine_for(server_url: str, database: str) -> Engine:
    """Engine for one database, with the timeouts the ETH servers need."""
    return create_engine(
        f"{server_url}{database}?connect_timeout=10&ssl_disabled=true&use_pure=true",
        pool_timeout=10,
        pool_recycle=300,
        pool_pre_ping=False,
    )


def read_table(connection: Connection, table_name: str, run: Run) -> pd.DataFrame:
    """Read one results table, naming schema and table on failure."""
    try:
        return pd.read_sql(text(f"SELECT * FROM `{table_name}`"), connection)
    except Exception as error:
        raise SourceTableError(
            f"export_results: cannot read {table_name} from {run.schema} — "
            f"check the schema exists on the output server and was "
            f"postprocessed. Original error: {error}"
        ) from error


def write_table(
    table: pd.DataFrame,
    output_folder: Path,
    name: str,
    file_formats: list[FileFormat],
) -> list[Path]:
    """Write one table as <output_folder>/<format>/<name>.<format> per format.

    Format-neutral: the CROSS submission and any other exported table use it.
    Column dtypes are written as they are, so string columns such as
    "01.2050" keep their leading zero in both csv and parquet.
    """
    written: list[Path] = []
    for file_format in file_formats:
        format_folder = output_folder / file_format.value
        format_folder.mkdir(parents=True, exist_ok=True)
        path = format_folder / f"{name}.{file_format.value}"
        if file_format is FileFormat.CSV:
            table.to_csv(path, index=False)
        elif file_format is FileFormat.PARQUET:
            table.to_parquet(path, index=False, engine="pyarrow")
        logging.info("export_results: wrote %d rows to %s", len(table), path)
        written.append(path)
    return written
