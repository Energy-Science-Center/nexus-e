"""Read the capacities CSV into checked capacity requests, one per row."""

from dataclasses import dataclass
import math
from pathlib import Path

import pandas as pd



class FixInstalledCapacityError(Exception):
    """Base class of every error raised by fix_installed_capacity."""


class CapacityFileError(FixInstalledCapacityError):
    """The capacities CSV, one of its columns, or a row's shape is invalid."""


class CapacityDataError(FixInstalledCapacityError):
    """A value cannot be applied to the units of the database."""

REQUIRED_COLUMNS = (
    "year",
    "GenName",
    "Country",
    "Technology",
    "capacity_MW",
    "Emax_MWh",
    "citation",
)
FIRST_DATA_LINE = 2
"""CSV line of the first data row: line 1 holds the header."""


@dataclass(frozen=True)
class UnitByName:
    """Selects every unit named gen_name (genconfiguration.GenName) in its year."""

    gen_name: str

    @property
    def label(self) -> str:
        return f"GenName '{self.gen_name}'"


@dataclass(frozen=True)
class UnitsByTechnology:
    """Selects every unit of one technology in one country."""

    country: str
    technology: str

    @property
    def label(self) -> str:
        return f"{self.technology} in {self.country}"


UnitSelection = UnitByName | UnitsByTechnology


@dataclass(frozen=True)
class CapacityRequest:
    """One CSV row: the total capacity to fix for a selection in one year."""

    csv_line: int
    year: int
    selection: UnitSelection
    capacity_mw: float
    emax_mwh: float | None
    """Total storage of the selection; None when the row leaves it empty."""
    citation: str

    @property
    def label(self) -> str:
        return f"line {self.csv_line} ({self.selection.label}, {self.year})"


def read_capacity_requests(csv_path: Path) -> list[CapacityRequest]:
    """Return one checked request per row of the capacities CSV, in file order."""
    if not csv_path.is_file():
        raise CapacityFileError(f"Capacities file not found: {csv_path}")
    # Every cell is read as text, so a blank cell is "" and numbers are parsed here.
    capacity_rows = pd.read_csv(csv_path, dtype=str, keep_default_na=False)
    missing_columns = [
        column for column in REQUIRED_COLUMNS if column not in capacity_rows.columns
    ]
    if missing_columns:
        raise CapacityFileError(
            f"{csv_path} is missing required columns: {missing_columns}"
        )
    if capacity_rows.empty:
        raise CapacityFileError(f"{csv_path} holds no rows.")
    return [
        _to_request(capacity_row, FIRST_DATA_LINE + position, csv_path)
        for position, (_, capacity_row) in enumerate(capacity_rows.iterrows())
    ]


def _to_request(capacity_row: pd.Series, csv_line: int, csv_path: Path) -> CapacityRequest:
    """Convert one CSV row, raising on a malformed cell or a negative value."""
    location = f"{csv_path}, line {csv_line}"
    citation = capacity_row["citation"].strip()
    if not citation:
        raise CapacityFileError(f"{location}: citation is empty.")
    capacity_mw = _parse_number(capacity_row["capacity_MW"], "capacity_MW", location)
    if capacity_mw < 0:
        raise CapacityDataError(f"{location}: capacity_MW is {capacity_mw}; it must be 0 or more.")
    emax_mwh = None
    if capacity_row["Emax_MWh"].strip():
        emax_mwh = _parse_number(capacity_row["Emax_MWh"], "Emax_MWh", location)
        if emax_mwh < 0:
            raise CapacityDataError(f"{location}: Emax_MWh is {emax_mwh}; it must be 0 or more.")
    return CapacityRequest(
        csv_line=csv_line,
        year=_parse_year(capacity_row["year"], location),
        selection=_parse_selection(capacity_row, location),
        capacity_mw=capacity_mw,
        emax_mwh=emax_mwh,
        citation=citation,
    )


def _parse_year(cell: str, location: str) -> int:
    try:
        return int(cell.strip())
    except ValueError:
        raise CapacityFileError(f"{location}: year '{cell}' is not a whole number.") from None


def _parse_number(cell: str, column: str, location: str) -> float:
    """Return the cell as a finite float; blank, text, inf and nan raise."""
    try:
        number = float(cell.strip())
    except ValueError:
        raise CapacityFileError(f"{location}: {column} '{cell}' is not a number.") from None
    if not math.isfinite(number):
        raise CapacityFileError(f"{location}: {column} '{cell}' is not a finite number.")
    return number


def _parse_selection(capacity_row: pd.Series, location: str) -> UnitSelection:
    """Return the row's selection: GenName alone, or Country with Technology."""
    gen_name = capacity_row["GenName"].strip()
    country = capacity_row["Country"].strip()
    technology = capacity_row["Technology"].strip()
    if gen_name and not country and not technology:
        return UnitByName(gen_name)
    if country and technology and not gen_name:
        return UnitsByTechnology(country, technology)
    raise CapacityFileError(
        f"{location}: give either GenName, or both Country and Technology; "
        f"found GenName '{gen_name}', Country '{country}', Technology '{technology}'."
    )
