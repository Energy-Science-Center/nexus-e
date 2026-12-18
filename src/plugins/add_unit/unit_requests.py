"""Read the units CSV into checked unit requests, one per row."""

from dataclasses import dataclass
import math
from pathlib import Path

import pandas as pd



class AddUnitError(Exception):
    """Base class of every error raised by add_unit."""


class AddUnitFileError(AddUnitError):
    """The units CSV, one of its columns, or a row's shape is invalid."""


class AddUnitDataError(AddUnitError):
    """A value, a template or a target cannot be used to add a unit."""

REQUIRED_COLUMNS = (
    "year",
    "source_database",
    "template_GenName",
    "new_GenName",
    "BusName",
    "Technology",
    "capacity_MW",
    "citation",
)
TEXT_COLUMNS = (
    "source_database",
    "template_GenName",
    "new_GenName",
    "BusName",
    "Technology",
    "citation",
)
"""Columns that must hold some text; they are read with surrounding spaces dropped."""
FIRST_DATA_LINE = 2
"""CSV line of the first data row: line 1 holds the header."""


@dataclass(frozen=True)
class UnitRequest:
    """One CSV row: a new unit to add in one year, copied from a template unit."""

    csv_line: int
    year: int
    source_database: str
    """Schema on the same server that holds the template unit."""
    template_gen_name: str
    new_gen_name: str
    bus_name: str
    """busdata.BusName of the new unit's bus in the target database."""
    technology: str
    capacity_mw: float
    citation: str

    @property
    def label(self) -> str:
        return f"line {self.csv_line} ('{self.new_gen_name}', {self.year})"


def read_unit_requests(csv_path: Path) -> list[UnitRequest]:
    """Return one checked request per row of the units CSV, in file order."""
    if not csv_path.is_file():
        raise AddUnitFileError(f"Units file not found: {csv_path}")
    # Every cell is read as text, so a blank cell is "" and numbers are parsed here.
    unit_rows = pd.read_csv(csv_path, dtype=str, keep_default_na=False)
    missing_columns = [
        column for column in REQUIRED_COLUMNS if column not in unit_rows.columns
    ]
    if missing_columns:
        raise AddUnitFileError(f"{csv_path} is missing required columns: {missing_columns}")
    if unit_rows.empty:
        raise AddUnitFileError(f"{csv_path} holds no rows.")
    unit_requests = [
        _to_request(unit_row, FIRST_DATA_LINE + position, csv_path)
        for position, (_, unit_row) in enumerate(unit_rows.iterrows())
    ]
    _check_new_names_are_unique(unit_requests, csv_path)
    return unit_requests


def _to_request(unit_row: pd.Series, csv_line: int, csv_path: Path) -> UnitRequest:
    """Convert one CSV row, raising on a malformed cell or a capacity not above 0."""
    location = f"{csv_path}, line {csv_line}"
    year = _parse_year(unit_row["year"], location)
    text_by_column = {column: unit_row[column].strip() for column in TEXT_COLUMNS}
    for column, text in text_by_column.items():
        if not text:
            raise AddUnitFileError(f"{location}: {column} is empty.")
    capacity_mw = _parse_number(unit_row["capacity_MW"], "capacity_MW", location)
    if capacity_mw <= 0:
        raise AddUnitDataError(
            f"{location}: capacity_MW is {capacity_mw}; it must be more than 0."
        )
    return UnitRequest(
        csv_line=csv_line,
        year=year,
        source_database=text_by_column["source_database"],
        template_gen_name=text_by_column["template_GenName"],
        new_gen_name=text_by_column["new_GenName"],
        bus_name=text_by_column["BusName"],
        technology=text_by_column["Technology"],
        capacity_mw=capacity_mw,
        citation=text_by_column["citation"],
    )


def _parse_year(cell: str, location: str) -> int:
    try:
        return int(cell.strip())
    except ValueError:
        raise AddUnitFileError(f"{location}: year '{cell}' is not a whole number.") from None


def _parse_number(cell: str, column: str, location: str) -> float:
    """Return the cell as a finite float; blank, text, inf and nan raise."""
    try:
        number = float(cell.strip())
    except ValueError:
        raise AddUnitFileError(f"{location}: {column} '{cell}' is not a number.") from None
    if not math.isfinite(number):
        raise AddUnitFileError(f"{location}: {column} '{cell}' is not a finite number.")
    return number


def _check_new_names_are_unique(unit_requests: list[UnitRequest], csv_path: Path) -> None:
    """Raise when two rows add a unit of the same name: each row adds its own unit."""
    csv_lines_by_name: dict[str, list[int]] = {}
    for request in unit_requests:
        csv_lines_by_name.setdefault(request.new_gen_name, []).append(request.csv_line)
    for new_gen_name, csv_lines in csv_lines_by_name.items():
        if len(csv_lines) > 1:
            raise AddUnitFileError(
                f"{csv_path}: new_GenName '{new_gen_name}' is on lines {csv_lines}; "
                f"each row adds its own unit, so each needs its own name."
            )
