import csv
import os
import re
from pathlib import Path

import pytest

import src.plugins.centiv.cgep.fuel_price_override as fuel_price_override
from src.plugins.centiv.cgep.fuel_price_override import (
    DuplicateOverrideError,
    FuelPriceOverride,
    FuelPriceRow,
    FuelUnitMismatchError,
    MalformedOverrideError,
    NegativeFuelPriceError,
    UnknownFuelError,
    UnknownGeneratorConfigError,
    UnusedOverrideError,
)

# Synthetic generator rows in the shape getGeneratorData and getGeneratorData_Extra
# return them: a fuel column names a fuelprices row, the matching price column holds
# that row's annual price, and the *_mult_idProfile column names the hourly profile.
# Only the last row carries the P2G2P columns, as only P2G2P units are joined with
# getGeneratorData_Extra; its fuel and CO2 rows are "none", the zero-price row.
GAS_UNIT = {"idGen": 1, "FuelType": "any_gas", "FuelPrice": 20.0,
            "FuelPrice_mult_idProfile": 225, "CO2Type": "any_co2", "CO2Price": 100.0}
SECOND_GAS_UNIT = {"idGen": 2, "FuelType": "any_gas", "FuelPrice": 20.0,
                   "FuelPrice_mult_idProfile": None, "CO2Type": "any_co2", "CO2Price": 100.0}
COAL_UNIT = {"idGen": 3, "FuelType": "any_coal", "FuelPrice": 10.0,
             "FuelPrice_mult_idProfile": None, "CO2Type": "any_co2", "CO2Price": 100.0}
P2G2P_UNIT = {"idGen": 4, "FuelType": "none", "FuelPrice": 0.0,
              "FuelPrice_mult_idProfile": None, "CO2Type": "none", "CO2Price": 0.0,
              "FuelType_h2_import": "any_hydrogen", "H2Price_import": 80.0,
              "FuelType_methdac": None, "FuelPrice_sell": None}
GENERATOR_ROWS = [GAS_UNIT, SECOND_GAS_UNIT, COAL_UNIT, P2G2P_UNIT]

FUEL_PRICE_ROWS = {
    "any_gas": FuelPriceRow("any_gas", 2030, 20.0, "Euro/MWh heat"),
    "any_coal": FuelPriceRow("any_coal", 2030, 10.0, "Euro/MWh heat"),
    "any_co2": FuelPriceRow("any_co2", 2030, 100.0, "Euro/tonne"),
    "any_hydrogen": FuelPriceRow("any_hydrogen", 2030, 80.0, "Euro/MWh heat"),
    "any_unused_fuel": FuelPriceRow("any_unused_fuel", 2030, 5.0, "Euro/MWh heat"),
}

GAS_ENTRY = {"fuel": "any_gas", "price": 50.0, "unit": "Euro/MWh heat"}


def copied_rows() -> list[dict[str, object]]:
    return [dict(generator_row) for generator_row in GENERATOR_ROWS]


class TestResolveFuelPriceOverrides:

    def test_resolves_database_price_and_the_columns_the_fuel_reaches(self):
        # Arrange
        entries = [GAS_ENTRY]

        # Act
        overrides = fuel_price_override.resolve_fuel_price_overrides(
            entries, FUEL_PRICE_ROWS, GENERATOR_ROWS)

        # Assert
        assert overrides == [FuelPriceOverride(
            fuel="any_gas", year=2030, unit="Euro/MWh heat",
            database_price=20.0, override_price=50.0, price_columns=("FuelPrice",))]

    def test_a_fuel_read_as_co2_reaches_the_co2_price_column(self):
        # Arrange
        entries = [{"fuel": "any_co2", "price": 70.0, "unit": "Euro/tonne"}]

        # Act
        overrides = fuel_price_override.resolve_fuel_price_overrides(
            entries, FUEL_PRICE_ROWS, GENERATOR_ROWS)

        # Assert
        assert overrides[0].price_columns == ("CO2Price",)

    def test_a_fuel_read_by_a_p2g2p_column_reaches_that_price_column(self):
        # Arrange
        entries = [{"fuel": "any_hydrogen", "price": 90.0, "unit": "Euro/MWh heat"}]

        # Act
        overrides = fuel_price_override.resolve_fuel_price_overrides(
            entries, FUEL_PRICE_ROWS, GENERATOR_ROWS)

        # Assert
        assert overrides[0].price_columns == ("H2Price_import",)

    def test_keeps_the_playlist_order(self):
        # Arrange
        entries = [{"fuel": "any_coal", "price": 12.0, "unit": "Euro/MWh heat"}, GAS_ENTRY]

        # Act
        overrides = fuel_price_override.resolve_fuel_price_overrides(
            entries, FUEL_PRICE_ROWS, GENERATOR_ROWS)

        # Assert
        assert [override.fuel for override in overrides] == ["any_coal", "any_gas"]

    def test_no_entries_resolve_to_no_overrides(self):
        # Arrange
        entries = []

        # Act
        overrides = fuel_price_override.resolve_fuel_price_overrides(
            entries, FUEL_PRICE_ROWS, GENERATOR_ROWS)

        # Assert
        assert overrides == []

    @pytest.mark.parametrize("malformed_entry", [
        {"fuel": "any_gas", "price": 50.0},                                  # unit missing
        {"fuel": "any_gas", "price": 50.0, "unit": "Euro/MWh heat", "x": 1},  # extra key
        {"fuel": "any_gas", "price": "50", "unit": "Euro/MWh heat"},          # price not a number
        {"fuel": "any_gas", "price": True, "unit": "Euro/MWh heat"},          # bool is not a price
        {"fuel": 7, "price": 50.0, "unit": "Euro/MWh heat"},                  # fuel not a string
        {"fuel": "", "price": 50.0, "unit": "Euro/MWh heat"},                 # empty fuel
        {"fuel": "any_gas", "price": 50.0, "unit": 3},                        # unit not a string
        "any_gas = 50.0",                                                     # not a table at all
    ])
    def test_a_malformed_entry_raises(self, malformed_entry: object):
        # Act & Assert
        with pytest.raises(MalformedOverrideError):
            fuel_price_override.resolve_fuel_price_overrides(
                [malformed_entry], FUEL_PRICE_ROWS, GENERATOR_ROWS)

    def test_a_negative_price_raises(self):
        # Arrange
        entries = [{"fuel": "any_gas", "price": -1.0, "unit": "Euro/MWh heat"}]
        expected_message = "fuel_price_overrides entry 0 gives any_gas a negative price (-1.0)."

        # Act & Assert
        with pytest.raises(NegativeFuelPriceError, match=re.escape(expected_message)):
            fuel_price_override.resolve_fuel_price_overrides(
                entries, FUEL_PRICE_ROWS, GENERATOR_ROWS)

    def test_the_same_fuel_twice_raises(self):
        # Arrange
        entries = [GAS_ENTRY, {"fuel": "any_gas", "price": 60.0, "unit": "Euro/MWh heat"}]
        expected_message = ("fuel_price_overrides names any_gas more than once; "
                            "state one price per fuel.")

        # Act & Assert
        with pytest.raises(DuplicateOverrideError, match=re.escape(expected_message)):
            fuel_price_override.resolve_fuel_price_overrides(
                entries, FUEL_PRICE_ROWS, GENERATOR_ROWS)

    def test_a_fuel_without_a_fuelprices_row_raises_and_lists_the_rows(self):
        # Arrange
        entries = [{"fuel": "any_unknown_fuel", "price": 1.0, "unit": "Euro/MWh heat"}]
        expected_message = (
            "fuel_price_overrides entry 0 names any_unknown_fuel, which has no fuelprices "
            "row for this run's year slot. Rows available: "
            "['any_co2', 'any_coal', 'any_gas', 'any_hydrogen', 'any_unused_fuel'].")

        # Act & Assert
        with pytest.raises(UnknownFuelError, match=re.escape(expected_message)):
            fuel_price_override.resolve_fuel_price_overrides(
                entries, FUEL_PRICE_ROWS, GENERATOR_ROWS)

    def test_a_unit_other_than_the_fuelprices_unit_raises(self):
        # Arrange
        entries = [{"fuel": "any_co2", "price": 70.0, "unit": "Euro/MWh heat"}]
        expected_message = ("fuel_price_overrides entry 0 gives any_co2 in 'Euro/MWh heat', "
                            "but fuelprices stores it in 'Euro/tonne'.")

        # Act & Assert
        with pytest.raises(FuelUnitMismatchError, match=re.escape(expected_message)):
            fuel_price_override.resolve_fuel_price_overrides(
                entries, FUEL_PRICE_ROWS, GENERATOR_ROWS)

    def test_a_fuel_no_generator_reads_raises_and_lists_the_fuels_in_use(self):
        # Arrange
        entries = [{"fuel": "any_unused_fuel", "price": 1.0, "unit": "Euro/MWh heat"}]
        expected_message = (
            "fuel_price_overrides entry 0 names any_unused_fuel, which no loaded generator "
            "reads, so it would change nothing. Fuels in use: "
            "['any_co2', 'any_coal', 'any_gas', 'any_hydrogen', 'none'].")

        # Act & Assert
        with pytest.raises(UnusedOverrideError, match=re.escape(expected_message)):
            fuel_price_override.resolve_fuel_price_overrides(
                entries, FUEL_PRICE_ROWS, GENERATOR_ROWS)


class TestApplyFuelPriceOverrides:

    def test_sets_the_price_on_every_row_reading_the_fuel_and_keeps_the_profile_id(self):
        # Arrange
        generator_rows = copied_rows()
        overrides = [FuelPriceOverride("any_gas", 2030, "Euro/MWh heat", 20.0, 50.0, ("FuelPrice",))]

        # Act
        fuel_price_override.apply_fuel_price_overrides(generator_rows, overrides)

        # Assert
        gas_rows = [generator_row for generator_row in generator_rows
                    if generator_row["FuelType"] == "any_gas"]
        assert [generator_row["FuelPrice"] for generator_row in gas_rows] == [50.0, 50.0]
        assert [generator_row["FuelPrice_mult_idProfile"] for generator_row in gas_rows] == [225, None]

    def test_leaves_rows_of_other_fuels_untouched(self):
        # Arrange
        generator_rows = copied_rows()
        overrides = [FuelPriceOverride("any_gas", 2030, "Euro/MWh heat", 20.0, 50.0, ("FuelPrice",))]

        # Act
        fuel_price_override.apply_fuel_price_overrides(generator_rows, overrides)

        # Assert
        assert generator_rows[2] == COAL_UNIT
        assert generator_rows[3] == P2G2P_UNIT

    def test_sets_co2_and_p2g2p_price_columns(self):
        # Arrange
        generator_rows = copied_rows()
        overrides = [
            FuelPriceOverride("any_co2", 2030, "Euro/tonne", 100.0, 70.0, ("CO2Price",)),
            FuelPriceOverride("any_hydrogen", 2030, "Euro/MWh heat", 80.0, 90.0, ("H2Price_import",)),
        ]

        # Act
        fuel_price_override.apply_fuel_price_overrides(generator_rows, overrides)

        # Assert
        # The three thermal units read any_co2; the P2G2P unit's CO2 row is "none" and stays 0.
        assert [generator_row["CO2Price"] for generator_row in generator_rows] == [70.0, 70.0, 70.0, 0.0]
        assert generator_rows[3]["H2Price_import"] == 90.0


class TestFuelPriceOverride:

    def test_log_line_names_fuel_year_both_prices_and_the_columns(self):
        # Arrange
        override = FuelPriceOverride("any_gas", 2030, "Euro/MWh heat", 20.0, 50.0,
                                     ("FuelPrice", "CO2Price"))

        # Act
        log_line = override.as_log_line()

        # Assert
        assert log_line == ("Fuel price override: any_gas = 50.0 Euro/MWh heat for year 2030, "
                            "replacing the database value 20.0 in FuelPrice, CO2Price")


class TestWriteFuelPriceOverrides:

    def test_writes_one_csv_row_per_override(self, tmp_path: Path):
        # Arrange
        overrides = [
            FuelPriceOverride("any_gas", 2030, "Euro/MWh heat", 20.0, 50.0, ("FuelPrice",)),
            FuelPriceOverride("any_co2", 2030, "Euro/tonne", 100.0, 70.0, ("CO2Price",)),
        ]
        results_folder = tmp_path / "CentIv_2030"
        results_folder.mkdir()
        written_file = results_folder / fuel_price_override.OVERRIDES_FILENAME

        # Act
        fuel_price_override.write_fuel_price_overrides(overrides, str(results_folder))

        # Assert
        with open(written_file, newline="") as csv_file:
            written_rows = list(csv.DictReader(csv_file))
        assert written_rows == [
            {"fuel": "any_gas", "unit": "Euro/MWh heat", "year": "2030",
             "database_price": "20.0", "override_price": "50.0"},
            {"fuel": "any_co2", "unit": "Euro/tonne", "year": "2030",
             "database_price": "100.0", "override_price": "70.0"},
        ]

    def test_writes_nothing_without_overrides(self, tmp_path: Path):
        # Arrange
        results_folder = tmp_path / "CentIv_2030"
        results_folder.mkdir()

        # Act
        fuel_price_override.write_fuel_price_overrides([], str(results_folder))

        # Assert
        assert os.listdir(results_folder) == []


class FakeCursor:
    """Answers the two queries read_fuel_price_rows runs, in the order it runs them."""

    def __init__(self, year_row: tuple[int] | None,
                 fuel_price_rows: list[tuple[str, float, str]]):
        self.answers: list[object] = [year_row, fuel_price_rows]
        self.queries: list[tuple[str, tuple[object, ...]]] = []
        self.current: object = None
        self.closed = False

    def execute(self, query: str, parameters: tuple[object, ...]) -> None:
        self.queries.append((query, parameters))
        self.current = self.answers.pop(0)

    def fetchone(self) -> object:
        return self.current

    def fetchall(self) -> object:
        return self.current

    def close(self) -> None:
        self.closed = True


class FakeConnection:
    def __init__(self, cursor: FakeCursor):
        self.fake_cursor = cursor

    def cursor(self) -> FakeCursor:
        return self.fake_cursor


class TestReadFuelPriceRows:

    def test_reads_the_rows_of_the_year_behind_the_generator_config(self):
        # Arrange
        cursor = FakeCursor(year_row=(2040,), fuel_price_rows=[
            ("any_gas", 20.35, "Euro/MWh heat"), ("any_co2", 147.0, "Euro/tonne")])

        # Act
        fuel_price_rows = fuel_price_override.read_fuel_price_rows(FakeConnection(cursor), 4)

        # Assert
        assert fuel_price_rows == {
            "any_gas": FuelPriceRow("any_gas", 2040, 20.35, "Euro/MWh heat"),
            "any_co2": FuelPriceRow("any_co2", 2040, 147.0, "Euro/tonne"),
        }
        assert cursor.queries[0][1] == (4,)
        assert cursor.queries[1][1] == (2040,)
        assert cursor.closed

    def test_a_generator_config_without_a_year_raises_and_still_closes_the_cursor(self):
        # Arrange
        cursor = FakeCursor(year_row=None, fuel_price_rows=[])
        expected_message = ("genconfiginfo has no row for idGenConfig 99, "
                            "so the fuelprices year slot is unknown.")

        # Act & Assert
        with pytest.raises(UnknownGeneratorConfigError, match=re.escape(expected_message)):
            fuel_price_override.read_fuel_price_rows(FakeConnection(cursor), 99)
        assert cursor.closed
