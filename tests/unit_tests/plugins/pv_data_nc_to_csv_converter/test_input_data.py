import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from src.plugins.pv_data_nc_to_csv_converter.config import MODULE_DIR
from src.plugins.pv_data_nc_to_csv_converter.input_data import (
    Bus,
    find_input_file,
    read_bus_table,
    read_generator_parameters,
    read_parameters,
    read_pv_dataset,
    read_values_by_year,
)

CONFIGURATION_FOLDER = MODULE_DIR / "Configuration data"


class TestFindInputFile:
    def test_prefers_the_grid_subfolder(self, tmp_path: Path) -> None:
        # Arrange
        (tmp_path / "strgrid2017").mkdir()
        for path in (tmp_path / "lookup.csv", tmp_path / "strgrid2017" / "lookup.csv"):
            path.write_text("")

        # Act
        path = find_input_file(tmp_path, "lookup.csv", "strgrid2017")

        # Assert
        assert path == tmp_path / "strgrid2017" / "lookup.csv"

    def test_falls_back_to_the_folder_itself(self, tmp_path: Path) -> None:
        # Arrange
        (tmp_path / "lookup.csv").write_text("")

        # Act
        path = find_input_file(tmp_path, "lookup.csv", "strgrid2017")

        # Assert
        assert path == tmp_path / "lookup.csv"

    def test_raises_for_a_missing_file(self, tmp_path: Path) -> None:
        # Arrange: tmp_path is empty

        # Act & Assert
        with pytest.raises(FileNotFoundError):
            find_input_file(tmp_path, "no_such_file.csv", "strgrid2017")


def copy_configuration(folder: Path, investment_costs: str) -> Path:
    """Copy the module's configuration data to folder with the given investment_costs.csv."""
    folder.mkdir()
    for config_file in CONFIGURATION_FOLDER.iterdir():
        (folder / config_file.name).write_bytes(config_file.read_bytes())
    (folder / "investment_costs.csv").write_text(investment_costs)
    return folder


class TestReadGeneratorParameters:
    def test_selects_the_investment_costs_of_the_climate_year(self, tmp_path: Path) -> None:
        # Arrange
        folder = copy_configuration(tmp_path / "config", "PV_Size_Class,2030,2050\n1-10kW,2209,1480\n")

        # Act
        parameters = read_generator_parameters(folder, 2030)

        # Assert
        assert parameters.investment_costs_chf_per_kw == {"1-10kW": 2209.0}

    @pytest.mark.parametrize(
        "investment_costs",
        ["PV_Size_Class,2030,2050\n1-10kW,2209,1480\n", "PV_Size_Class,2035\n1-10kW,2209\n10-30kW,\n"],
        ids=["no_column", "empty_cell"],
    )
    def test_raises_for_a_climate_year_without_investment_costs(self, tmp_path: Path, investment_costs: str) -> None:
        # Arrange
        folder = copy_configuration(tmp_path / "config", investment_costs)

        # Act & Assert
        with pytest.raises(ValueError):
            read_generator_parameters(folder, 2035)

    def test_raises_when_the_om_cost_percentage_is_missing(self, tmp_path: Path) -> None:
        # Arrange
        for config_file in CONFIGURATION_FOLDER.iterdir():
            (tmp_path / config_file.name).write_bytes(config_file.read_bytes())
        (tmp_path / "om_costs.csv").write_text("Parameter,Value,Description\n")

        # Act & Assert
        with pytest.raises(KeyError, match="^'om_cost_percentage'$"):
            read_generator_parameters(tmp_path, 2050)


def write_hourly_nc(path: Path, n_hours: int) -> Path:
    """One value per hour that equals the hour's index."""
    xr.Dataset({"power": (["time"], np.arange(n_hours, dtype=float))}, coords={"time": range(n_hours)}).to_netcdf(path)
    return path


class TestReadPvDataset:
    def test_drops_the_24_hours_of_29_february(self, tmp_path: Path) -> None:
        # Arrange: hour h holds h, so the remaining values show which hours were kept
        nc_path = write_hourly_nc(tmp_path / "leap.nc", 8784)

        # Act
        pv_dataset = read_pv_dataset(nc_path)

        # Assert: hours 0..1415 kept, 1416..1439 dropped, 1440.. follow
        power = pv_dataset["power"].values
        assert (len(power), power[1415], power[1416], power[-1]) == (8760, 1415.0, 1440.0, 8783.0)

    def test_keeps_every_hour_of_a_common_year(self, tmp_path: Path) -> None:
        # Arrange
        nc_path = write_hourly_nc(tmp_path / "common.nc", 8760)

        # Act
        pv_dataset = read_pv_dataset(nc_path)

        # Assert
        assert pv_dataset["power"].values.tolist() == list(range(8760))

    def test_raises_for_a_time_dimension_that_is_not_one_year(self, tmp_path: Path) -> None:
        # Arrange
        nc_path = write_hourly_nc(tmp_path / "short.nc", 8000)

        # Act & Assert
        with pytest.raises(ValueError, match="^Expected 8760 or 8784 hours, found 8000$"):
            read_pv_dataset(nc_path)


def write_bus_table(path: Path, columns: dict[str, list[object]]) -> Path:
    pd.DataFrame(columns).to_excel(path, index=False)
    return path


BUS_COLUMNS = {"NodeCode": ["SAIROL2A"], "NodeName": ["Airolo 220"], "NodeId": ["CH_Airolo_220"],
               "AfemNodeNum": [80], "Canton": ["Ticino"], "CantonCode": ["TI"]}


class TestReadBusTable:
    def test_returns_each_bus_under_its_node_id_and_its_node_number(self, tmp_path: Path) -> None:
        # Arrange
        bus_table_path = write_bus_table(tmp_path / "buses.xlsx", BUS_COLUMNS)

        # Act
        bus_table = read_bus_table(bus_table_path)

        # Assert
        airolo = Bus(afem_node_number=80, node_code="SAIROL2A", canton="Ticino", canton_code="TI")
        assert bus_table == {"CH_Airolo_220": airolo, "Bus80": airolo}

    @pytest.mark.parametrize("column", ["NodeCode", "CantonCode"])
    def test_raises_for_a_missing_column(self, tmp_path: Path, column: str) -> None:
        # Arrange
        bus_table_path = write_bus_table(tmp_path / "buses.xlsx", {k: v for k, v in BUS_COLUMNS.items() if k != column})

        # Act & Assert
        with pytest.raises(ValueError):
            read_bus_table(bus_table_path)

    def test_raises_for_an_empty_cell(self, tmp_path: Path) -> None:
        # Arrange
        bus_table_path = write_bus_table(tmp_path / "buses.xlsx", {**BUS_COLUMNS, "CantonCode": [None]})

        # Act & Assert
        expected_message = f"Empty cells in {bus_table_path}, columns: CantonCode"
        with pytest.raises(ValueError, match=f"^{re.escape(expected_message)}$"):
            read_bus_table(bus_table_path)

    @pytest.mark.parametrize(
        ("other_bus", "repeated_column", "repeated_value"),
        [({"AfemNodeNum": [81]}, "NodeId", "CH_Airolo_220"), ({"NodeId": ["CH_Airolo_380"]}, "AfemNodeNum", "80")],
        ids=["node_id", "afem_node_number"],
    )
    def test_raises_for_a_repeated_node_id_or_node_number(
        self, tmp_path: Path, other_bus: dict[str, list[object]], repeated_column: str, repeated_value: str
    ) -> None:
        # Arrange: a second bus that repeats one of the two keys of the first
        two_rows = {column: values + other_bus.get(column, values) for column, values in BUS_COLUMNS.items()}
        bus_table_path = write_bus_table(tmp_path / "buses.xlsx", two_rows)

        # Act & Assert
        expected_message = f"Repeated {repeated_column} in {bus_table_path}: {repeated_value}"
        with pytest.raises(ValueError, match=f"^{re.escape(expected_message)}$"):
            read_bus_table(bus_table_path)


class TestReadParameters:
    def test_returns_each_value_as_text(self, tmp_path: Path) -> None:
        # Arrange
        (tmp_path / "parameters.csv").write_text("Parameter,Value,Description\nend_year,2100,x\nfuel_type,none,y\n")

        # Act
        parameters = read_parameters(tmp_path / "parameters.csv")

        # Assert
        assert parameters == {"end_year": "2100", "fuel_type": "none"}


class TestReadValuesByYear:
    def test_returns_the_value_of_each_year(self, tmp_path: Path) -> None:
        # Arrange
        (tmp_path / "prices.csv").write_text("Year,Price\n2020,24.29\n2050,208\n")

        # Act
        values = read_values_by_year(tmp_path / "prices.csv")

        # Assert
        assert values == {2020: 24.29, 2050: 208.0}

    def test_raises_for_more_than_one_value_column(self, tmp_path: Path) -> None:
        # Arrange
        (tmp_path / "prices.csv").write_text("Year,Price,Cost\n2020,24.29,1\n")

        # Act & Assert
        with pytest.raises(ValueError):
            read_values_by_year(tmp_path / "prices.csv")
