import re
import shutil
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

import src.plugins.pv_data_nc_to_csv_converter.pv_data_nc_to_csv_converter as converter_module
from src.plugins.pv_data_nc_to_csv_converter.config import MODULE_DIR
from src.plugins.pv_data_nc_to_csv_converter.pv_data_nc_to_csv_converter import PVDataNCtoCSVConverter

HOURS_PER_YEAR = 8760
UNIT = 4
BUS = "CH_Verbois_220"
SIZE_CLASSES = ["1-10kW", "10-30kW", "30-100kW", "100-300kW", "300-1000kW"]
# Outputs of the openfield_parameters run, in its base folder
OPENFIELD_FOLDER = Path("CSV_data_output") / "openfield" / "strgrid2017"
# Aggregated outputs of the aggregation_parameters run, in its base folder
AGGREGATED_FOLDER = Path("CSV_data_output") / "strgrid2017" / "2009" / "FlatEW" / "aggregated"


def write_base_folder(base_folder: Path) -> Path:
    """Bus BUS with NC unit UNIT in grid strgrid2017; 1 Euro/CHF, 5 % over 30 years, O&M 2 % of the investment."""
    configuration_folder = base_folder / "Configuration data"
    shutil.copytree(MODULE_DIR / "Configuration data", configuration_folder)
    (configuration_folder / "investment_costs.csv").write_text(
        "PV_Size_Class,2050\n1-10kW,1000\n100-1000kW,500\nPV_Openfield,400\n")
    (configuration_folder / "financial_parameters.csv").write_text(
        "Parameter,Value\nchf_to_eur,1.0\nwacc,0.05\nlifetime,30\n")
    (configuration_folder / "om_costs.csv").write_text("Parameter,Value\nom_cost_percentage,0.02\n")
    (base_folder / "Bus_data" / "strgrid2017").mkdir(parents=True)
    bus_table_path = base_folder / "Bus_data" / "strgrid2017" / "nodeCodes_strgrid2017.xlsx"
    pd.DataFrame({"NodeId": [BUS], "AfemNodeNum": [12], "NodeCode": ["SVERB2A"], "Canton": ["Genève"],
                  "CantonCode": ["GE"]}).to_excel(bus_table_path, index=False)
    lookup_path = base_folder / "Bus_data" / "strgrid2017" / "busid_to_node_lookup.csv"
    lookup_path.write_text(f"bus_id,BusName\n{UNIT},{BUS}\n")
    (base_folder / "NC_data_input").mkdir()
    return base_folder


def write_openfield_nc(path: Path, capacity_w: float) -> None:
    """Unit UNIT with one orientation (azimuth 180, tilt 25) producing 1 MWh in each hour of a year."""
    xr.Dataset(
        {
            "Wp": (["unit", "azimuth", "tilt"], np.array([[[capacity_w]]])),
            "power": (["unit", "time", "azimuth", "tilt"], np.full((1, HOURS_PER_YEAR, 1, 1), 1_000_000.0)),
        },
        coords={"unit": [UNIT], "time": range(HOURS_PER_YEAR), "azimuth": [180], "tilt": [25]},
    ).to_netcdf(path)


def write_rooftop_nc(path: Path, capacity_w_by_size_class: list[float], bus_name: str = BUS) -> None:
    """One orientation (azimuth 180, tilt 25) at bus_name yielding 0.5 W/Wp in each hour of a year."""
    names = [[[[f"CH_RES_PV_{bus_name}_25_180_{size_class}" for size_class in SIZE_CLASSES]]]]
    specific_power = np.full((1, HOURS_PER_YEAR, 1, 1), 0.5)
    xr.Dataset(
        {
            "Wp": (["unit", "azimuth", "tilt", "size_class"], np.array([[[capacity_w_by_size_class]]])),
            "specificPower": (["unit", "time", "azimuth", "tilt"], specific_power),
            "power": (["unit", "time", "azimuth", "tilt"], specific_power * sum(capacity_w_by_size_class)),
            "name": (["unit", "azimuth", "tilt", "size_class"], np.array(names, dtype=object)),
        },
        coords={"unit": [1], "time": range(HOURS_PER_YEAR), "azimuth": [180], "tilt": [25], "size_class": SIZE_CLASSES},
    ).to_netcdf(path)


def openfield_parameters(base_folder: Path) -> dict[str, object]:
    return {"grid": "strgrid2017", "pv_type": "openfield", "nc_file": "open.nc", "base_folder": str(base_folder)}


@pytest.fixture
def base_folder(tmp_path: Path) -> Path:
    return write_base_folder(tmp_path / "base")


@pytest.fixture
def aggregation_parameters(base_folder: Path) -> dict[str, object]:
    """A rooftop NetCDF and a NewUnits result with 2 MW of 1-10kW and 4 MW of 100-1000kW at BUS."""
    scenario_folder = base_folder / "NC_data_input" / "scenario_FlatEW"
    scenario_folder.mkdir()
    write_rooftop_nc(scenario_folder / "2009_flat_ew_v2.nc", [1e6, 0.0, 0.0, 1e6, 1e6])
    (base_folder / "Aggregation_scenario" / "run1").mkdir(parents=True)
    pd.DataFrame({
        "GenName": [f"CH_RES_PV_{BUS}_25_180_1-10kW", f"CH_RES_PV_{BUS}_25_180_100-1000kW"],
        "Technology": ["PV-roof", "PV-roof"],
        "Pmax": [2.0, 4.0],
    }).to_excel(base_folder / "Aggregation_scenario" / "run1" / "NewUnits.xlsx")
    return {"grid": "strgrid2017", "nc_file": "scenario_FlatEW/2009_flat_ew_v2.nc",
            "aggregate_generators": True, "aggregation_scenario": "run1", "base_folder": str(base_folder)}


class TestFolders:
    def test_uses_the_configured_input_and_output_folders(self, base_folder: Path, tmp_path: Path) -> None:
        # Arrange
        (tmp_path / "in").mkdir()
        write_openfield_nc(tmp_path / "in" / "open.nc", 2e6)
        parameters = {**openfield_parameters(base_folder), "input_folder": str(tmp_path / "in"),
                      "output_folder": str(tmp_path / "out")}
        converter = PVDataNCtoCSVConverter(parameters=parameters)

        # Act
        converter.run()

        # Assert
        assert sorted(path.name for path in (tmp_path / "out" / "openfield" / "strgrid2017").iterdir()) == [
            "gens.csv", "profiles.csv"
        ]

    def test_raises_for_a_missing_input_folder(self, tmp_path: Path) -> None:
        # Arrange: tmp_path / "in" does not exist
        parameters = {"grid": "strgrid2017", "pv_type": "openfield", "nc_file": "open.nc",
                      "input_folder": str(tmp_path / "in")}

        # Act & Assert
        with pytest.raises(FileNotFoundError):
            PVDataNCtoCSVConverter(parameters=parameters)


class TestRun:
    def test_writes_a_generator_table_and_profiles_that_agree(self, base_folder: Path) -> None:
        # Arrange
        write_openfield_nc(base_folder / "NC_data_input" / "open.nc", 2e6)
        converter = PVDataNCtoCSVConverter(parameters=openfield_parameters(base_folder))

        # Act
        converter.run()

        # Assert
        generator_table = pd.read_csv(base_folder / OPENFIELD_FOLDER / "gens.csv")
        profile_table = pd.read_csv(base_folder / OPENFIELD_FOLDER / "profiles.csv")
        assert list(zip(generator_table["GenName"], generator_table["idProfile"], generator_table["BusName"])) == [
            (f"CH_RES_PV-open_{UNIT}_180_25", 1, BUS)
        ]
        assert list(zip(profile_table["name"], profile_table["idProfile"], profile_table["SUM"])) == [
            (f"CH_RES_PV-open_{UNIT}_180_25", 1, 8760.0)
        ]

    def test_finds_a_rooftop_bus_named_after_its_node_number(self, base_folder: Path) -> None:
        # Arrange: the NetCDF names BUS after its AfemNodeNum 12, as strgrid2040 rooftop NetCDFs do
        nc_path = base_folder / "NC_data_input" / "2009_flat_ew_optimized_etasys16.nc"
        write_rooftop_nc(nc_path, [1e6, 0.0, 0.0, 0.0, 0.0], bus_name="Bus12")
        parameters = {"grid": "strgrid2017", "nc_file": "2009_flat_ew_optimized_etasys16.nc",
                      "base_folder": str(base_folder)}
        converter = PVDataNCtoCSVConverter(parameters=parameters)

        # Act
        converter.run()

        # Assert
        generator_table = pd.read_csv(base_folder / "CSV_data_output" / "strgrid2017" / "2009" / "full"
                                      / "NexusInput_genstab_newPV.csv")
        assert list(zip(generator_table["GenName"], generator_table["BusName"], generator_table["SwissgridNodeCode"],
                        generator_table["AfemNodeNum"])) == [("CH_RES_PV_Bus12_25_180_1-10kW", "Bus12", "SVERB2A", 12)]

    def test_drops_generators_at_or_below_the_configured_minimum_energy(self, base_folder: Path) -> None:
        # Arrange: the generator produces 8760 MWh in the year
        write_openfield_nc(base_folder / "NC_data_input" / "open.nc", 2e6)
        parameters = {**openfield_parameters(base_folder), "min_annual_energy_mwh": 8760.0}
        converter = PVDataNCtoCSVConverter(parameters=parameters)

        # Act & Assert
        expected_message = f"No generators produced; nothing written to {base_folder / OPENFIELD_FOLDER}"
        with pytest.raises(ValueError, match=f"^{re.escape(expected_message)}$"):
            converter.run()

    def test_raises_without_writing_when_no_generator_is_produced(self, base_folder: Path) -> None:
        # Arrange
        write_openfield_nc(base_folder / "NC_data_input" / "open.nc", 0.0)
        converter = PVDataNCtoCSVConverter(parameters=openfield_parameters(base_folder))

        # Act & Assert
        with pytest.raises(ValueError):
            converter.run()
        assert not (base_folder / OPENFIELD_FOLDER / "gens.csv").exists()

    def test_raises_for_a_grid_without_a_bus_table(self, base_folder: Path) -> None:
        # Arrange: strgrid2040 gets a Voronoi lookup but no bus table
        (base_folder / "Bus_data" / "strgrid2040").mkdir()
        shutil.copy(base_folder / "Bus_data" / "strgrid2017" / "busid_to_node_lookup.csv",
                    base_folder / "Bus_data" / "strgrid2040")
        write_openfield_nc(base_folder / "NC_data_input" / "open.nc", 2e6)
        converter = PVDataNCtoCSVConverter(parameters={**openfield_parameters(base_folder), "grid": "strgrid2040"})

        # Act & Assert
        with pytest.raises(FileNotFoundError):
            converter.run()


class TestAggregation:
    def test_writes_one_generator_per_bus_and_size_class(self, aggregation_parameters: dict[str, object]) -> None:
        # Arrange
        converter = PVDataNCtoCSVConverter(parameters=aggregation_parameters)

        # Act
        converter.run()

        # Assert
        generator_table = pd.read_csv(Path(aggregation_parameters["base_folder"]) / AGGREGATED_FOLDER
                                      / "NexusInput_genstab_newPV.csv")
        assert list(zip(generator_table["GenName"], generator_table["Pmax"])) == [
            (f"CH_RES_PV_{BUS}_1-10kW", 2.0), (f"CH_RES_PV_{BUS}_100-1000kW", 4.0)
        ]

    def test_gives_each_generator_the_costs_of_its_size_class(self, aggregation_parameters: dict[str, object]) -> None:
        # Arrange: 1000 and 500 CHF/kW; annuity factor 0.0650514 (5 %, 30 years); O&M 2 % of the investment
        converter = PVDataNCtoCSVConverter(parameters=aggregation_parameters)

        # Act
        converter.run()

        # Assert
        generator_table = pd.read_csv(Path(aggregation_parameters["base_folder"]) / AGGREGATED_FOLDER
                                      / "NexusInput_genstab_newPV.csv")
        assert generator_table["InvCost"].tolist() == pytest.approx([65051.44, 32525.72])
        assert generator_table["FOM_Cost"].tolist() == pytest.approx([20000.0, 10000.0])

    def test_reads_new_units_as_a_genred_run_with_generator_number_reduction(
        self, aggregation_parameters: dict[str, object]
    ) -> None:
        # Arrange: the NewUnits names have tilt 25, which a genred run merges into 30
        converter = PVDataNCtoCSVConverter(parameters=aggregation_parameters | {"generator_number_reduction": True})

        # Act & Assert
        with pytest.raises(ValueError, match="which generator_number_reduction merges away"):
            converter.run()

    def test_validates_the_aggregated_output(
        self, aggregation_parameters: dict[str, object], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Arrange
        converter = PVDataNCtoCSVConverter(parameters=aggregation_parameters)
        validated_folders = []
        monkeypatch.setattr(converter_module, "validate_output_files",
                            lambda folder, output_files: validated_folders.append(folder))

        # Act
        converter.run()

        # Assert
        assert validated_folders == [Path(aggregation_parameters["base_folder"]) / AGGREGATED_FOLDER]
