"""Replace fuel prices from the playlist for one run, leaving the database untouched.

Each entry of Config.fuel_price_overrides names a ``fuelprices`` row and the price
that replaces its annual value for the run's year slot. The replacement reaches every
generator column the stored procedures fill from that row and is applied before the
hourly multiplier profile, so the seasonal shape of the price is kept.
"""

import csv
import os
from dataclasses import dataclass
from numbers import Real
from typing import Mapping, MutableMapping, Protocol, Sequence

# Generator-row column naming a fuelprices row -> column holding that row's annual
# price, as filled by getGeneratorData (first two) and getGeneratorData_Extra (rest).
PRICE_COLUMN_BY_FUEL_COLUMN: dict[str, str] = {
    "FuelType": "FuelPrice",
    "CO2Type": "CO2Price",
    "FuelType_methdac": "FuelPrice_sell",
    "FuelType_ch4_import": "CH4Price_import",
    "FuelType_h2_domestic": "H2Price_sell",
    "FuelType_h2_import": "H2Price_import",
}
# The file the framework postprocess gathers into the results schema; same columns.
OVERRIDES_FILENAME = "FuelPriceOverrides.csv"
CSV_COLUMNS = ("fuel", "unit", "year", "database_price", "override_price")

_ENTRY_KEYS = frozenset({"fuel", "price", "unit"})
_ENTRY_SHAPE = "{fuel = <str>, price = <number >= 0>, unit = <str>}"


class FuelPriceOverrideError(ValueError):
    """A fuel_price_overrides entry cannot be applied to this run."""


class MalformedOverrideError(FuelPriceOverrideError):
    """An entry is not {fuel, price, unit} with a string, a number and a string."""


class NegativeFuelPriceError(FuelPriceOverrideError):
    """An entry's price is below zero."""


class DuplicateOverrideError(FuelPriceOverrideError):
    """Two entries name the same fuel."""


class UnknownFuelError(FuelPriceOverrideError):
    """The fuel has no fuelprices row for the run's year slot."""


class FuelUnitMismatchError(FuelPriceOverrideError):
    """The entry's unit differs from the unit of the fuelprices row."""


class UnusedOverrideError(FuelPriceOverrideError):
    """No loaded generator reads the fuel, so the override would change nothing."""


class UnknownGeneratorConfigError(FuelPriceOverrideError):
    """genconfiginfo has no row for the generator configuration, so its year is unknown."""


@dataclass(frozen=True)
class FuelPriceRow:
    """One row of fuelprices for the run's year slot."""
    fuel: str
    year: int
    price: float
    unit: str


@dataclass(frozen=True)
class FuelPriceOverride:
    """A validated entry: the fuelprices row it replaces and the price columns it reaches."""
    fuel: str
    year: int
    unit: str
    database_price: float
    override_price: float
    price_columns: tuple[str, ...]

    def as_log_line(self) -> str:
        return (f"Fuel price override: {self.fuel} = {self.override_price} {self.unit} "
                f"for year {self.year}, replacing the database value {self.database_price} "
                f"in {', '.join(self.price_columns)}")

    def as_csv_row(self) -> dict[str, object]:
        return {"fuel": self.fuel, "unit": self.unit, "year": self.year,
                "database_price": self.database_price, "override_price": self.override_price}


class FuelPriceCursor(Protocol):
    """The DB-API cursor calls read_fuel_price_rows makes; pymysql's cursor fits."""

    def execute(self, query: str, parameters: tuple[object, ...]) -> object: ...
    def fetchone(self) -> object: ...
    def fetchall(self) -> object: ...
    def close(self) -> object: ...


class FuelPriceConnection(Protocol):
    """A DB-API connection handing out a FuelPriceCursor; pymysql's connection fits."""

    def cursor(self) -> FuelPriceCursor: ...


def read_fuel_price_rows(connection: FuelPriceConnection,
                         generator_config_id: int) -> dict[str, FuelPriceRow]:
    """Read the fuelprices rows of the year slot behind generator_config_id, keyed by fuel."""
    cursor = connection.cursor()
    try:
        cursor.execute("SELECT year FROM genconfiginfo WHERE idGenConfig = %s",
                       (generator_config_id,))
        year_row = cursor.fetchone()
        if year_row is None:
            raise UnknownGeneratorConfigError(
                f"genconfiginfo has no row for idGenConfig {generator_config_id}, "
                f"so the fuelprices year slot is unknown.")
        year = int(year_row[0])
        cursor.execute("SELECT fuel, price, unit FROM fuelprices WHERE year = %s", (year,))
        return {fuel: FuelPriceRow(fuel, year, float(price), unit)
                for fuel, price, unit in cursor.fetchall()}
    finally:
        cursor.close()


def resolve_fuel_price_overrides(
        entries: Sequence[object],
        fuel_price_rows: Mapping[str, FuelPriceRow],
        generator_rows: Sequence[Mapping[str, object]]) -> list[FuelPriceOverride]:
    """Validate the playlist entries against the fuelprices rows and the loaded generators.

    Returns one override per entry, in playlist order. Raises a FuelPriceOverrideError
    subclass on the first entry that cannot be applied; nothing is skipped.
    """
    overrides: list[FuelPriceOverride] = []
    for position, entry in enumerate(entries):
        fuel, price, unit = _parse_entry(position, entry)
        if any(override.fuel == fuel for override in overrides):
            raise DuplicateOverrideError(
                f"fuel_price_overrides names {fuel} more than once; state one price per fuel.")
        if fuel not in fuel_price_rows:
            raise UnknownFuelError(
                f"fuel_price_overrides entry {position} names {fuel}, which has no fuelprices "
                f"row for this run's year slot. Rows available: {sorted(fuel_price_rows)}.")
        fuel_price_row = fuel_price_rows[fuel]
        if unit != fuel_price_row.unit:
            raise FuelUnitMismatchError(
                f"fuel_price_overrides entry {position} gives {fuel} in '{unit}', "
                f"but fuelprices stores it in '{fuel_price_row.unit}'.")
        price_columns = _price_columns_reading(fuel, generator_rows)
        if not price_columns:
            raise UnusedOverrideError(
                f"fuel_price_overrides entry {position} names {fuel}, which no loaded "
                f"generator reads, so it would change nothing. "
                f"Fuels in use: {sorted(_fuels_in_use(generator_rows))}.")
        overrides.append(FuelPriceOverride(
            fuel, fuel_price_row.year, unit, fuel_price_row.price, price, price_columns))
    return overrides


def apply_fuel_price_overrides(generator_rows: Sequence[MutableMapping[str, object]],
                               overrides: Sequence[FuelPriceOverride]) -> None:
    """Set each override price into every generator row that reads its fuel.

    Updates the rows in place. The *_mult_idProfile columns are left as they are,
    so the hourly multiplier still applies on top of the new annual price.
    """
    for override in overrides:
        for fuel_column, price_column in PRICE_COLUMN_BY_FUEL_COLUMN.items():
            for generator_row in generator_rows:
                if generator_row.get(fuel_column) == override.fuel:
                    generator_row[price_column] = override.override_price


def write_fuel_price_overrides(overrides: Sequence[FuelPriceOverride],
                               results_folder: str) -> None:
    """Write FuelPriceOverrides.csv, one row per override, into the existing results_folder.

    Writes nothing when there are no overrides, so a run without them leaves no file.
    """
    if not overrides:
        return
    with open(os.path.join(results_folder, OVERRIDES_FILENAME), "w",
              newline="", encoding="utf-8") as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(override.as_csv_row() for override in overrides)


def _parse_entry(position: int, entry: object) -> tuple[str, float, str]:
    """Return (fuel, price, unit) of one entry, or raise on anything but the exact shape."""
    well_formed = isinstance(entry, Mapping) and set(entry) == _ENTRY_KEYS
    if well_formed:
        fuel, price, unit = entry["fuel"], entry["price"], entry["unit"]
        # bool is a subclass of int, so it has to be ruled out before the Real check.
        well_formed = (isinstance(fuel, str) and fuel != "" and isinstance(unit, str)
                       and not isinstance(price, bool) and isinstance(price, Real))
    if not well_formed:
        raise MalformedOverrideError(
            f"fuel_price_overrides entry {position} is {entry!r}; each entry is {_ENTRY_SHAPE}.")
    if price < 0:
        raise NegativeFuelPriceError(
            f"fuel_price_overrides entry {position} gives {fuel} a negative price ({price}).")
    return fuel, float(price), unit


def _price_columns_reading(fuel: str,
                           generator_rows: Sequence[Mapping[str, object]]) -> tuple[str, ...]:
    """Return the price columns that at least one generator row fills from this fuel."""
    return tuple(price_column
                 for fuel_column, price_column in PRICE_COLUMN_BY_FUEL_COLUMN.items()
                 if any(generator_row.get(fuel_column) == fuel
                        for generator_row in generator_rows))


def _fuels_in_use(generator_rows: Sequence[Mapping[str, object]]) -> set[str]:
    """Return every fuel name some generator row reads a price for."""
    return {generator_row[fuel_column]
            for generator_row in generator_rows
            for fuel_column in PRICE_COLUMN_BY_FUEL_COLUMN
            if isinstance(generator_row.get(fuel_column), str)}
