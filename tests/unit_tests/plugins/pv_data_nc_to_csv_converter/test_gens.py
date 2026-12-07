import re
from dataclasses import replace

import numpy as np
import pytest
import xarray as xr

from src.plugins.pv_data_nc_to_csv_converter.config import MODULE_DIR
from src.plugins.pv_data_nc_to_csv_converter.gens import (
    PvGenerator,
    build_generator_table,
    get_agripv_generators,
    get_alpine_generators,
    get_annualized_costs,
    get_openfield_generators,
    get_unit_bus_names,
    keep_generators_above_energy,
    raise_for_missing_hours,
    raise_for_unknown_buses,
)
from src.plugins.pv_data_nc_to_csv_converter.input_data import (
    Bus,
    GeneratorParameters,
    read_generator_parameters,
)
from src.plugins.pv_data_nc_to_csv_converter.profiles import build_profile_table


BUS_TABLE = {
    "CH_Airolo_220": Bus(afem_node_number=80, node_code="SAIROL2A", canton="Ticino", canton_code="TI"),
    "CH_Verbois_220": Bus(afem_node_number=12, node_code="SVERB2A", canton="Genève", canton_code="GE"),
}


@pytest.fixture(scope="module")
def parameters() -> GeneratorParameters:
    return read_generator_parameters(MODULE_DIR / "Configuration data", 2050)


def generator(name: str, bus_name: str = "CH_Airolo_220", hourly_energy_wh: list[float] | None = None,
              agripv_technology: str | None = None) -> PvGenerator:
    return PvGenerator(name, bus_name, 2e6, np.array(hourly_energy_wh or [1e6, 2e6, 3e6]), "1-10kW", "PV-roof",
                       agripv_technology)


UNIT_TO_BUS_NAME = {7: "CH_Airolo_220", 8: "CH_Unknown_380"}


def unit_dataset(capacity_w_by_unit: dict[int, float], azimuth: int = 180, tilt: int = 25) -> xr.Dataset:
    """One azimuth and tilt per unit: power 1 MWh and specificPower 0.5 W/Wp in each of 3 hours."""
    units = list(capacity_w_by_unit)
    return xr.Dataset(
        {
            "Wp": (["unit", "azimuth", "tilt"], np.array([[[capacity_w_by_unit[u]]] for u in units])),
            "power": (["unit", "time", "azimuth", "tilt"], np.full((len(units), 3, 1, 1), 1_000_000.0)),
            "specificPower": (["unit", "time", "azimuth", "tilt"], np.full((len(units), 3, 1, 1), 0.5)),
        },
        coords={"unit": units, "time": [0, 1, 2], "azimuth": [azimuth], "tilt": [tilt]},
    )


def alpine_dataset(capacity_mwp_by_node: dict[str, float]) -> xr.Dataset:
    """One node per entry, producing 1 MWh in each of 3 hours."""
    nodes = list(capacity_mwp_by_node)
    return xr.Dataset(
        {
            "installed_capacity_mwp": (["node_id"], [capacity_mwp_by_node[n] for n in nodes]),
            "energy_yield": (["time", "node_id"], np.full((3, len(nodes)), 1_000_000.0)),
        },
        coords={"node_id": nodes, "time": [0, 1, 2]},
    )


class TestGetUnitBusNames:
    def test_returns_the_bus_of_each_unit_with_capacity(self) -> None:
        # Arrange
        pv_dataset = unit_dataset({7: 2e6, 8: 0.0})

        # Act
        unit_bus_names = get_unit_bus_names(pv_dataset, UNIT_TO_BUS_NAME, BUS_TABLE)

        # Assert
        assert unit_bus_names == {7: "CH_Airolo_220"}

    @pytest.mark.parametrize(
        ("unit_id", "expected_message"),
        [
            (8, "NC units with capacity not in the bus table: 8 (CH_Unknown_380, 3.0 MW)"),
            (99, "NC units with capacity not in the bus table: 99 (None, 3.0 MW)"),
        ],
        ids=["bus_not_in_table", "unit_not_in_lookup"],
    )
    def test_raises_for_a_unit_with_capacity_that_does_not_resolve(self, unit_id: int, expected_message: str) -> None:
        # Arrange
        pv_dataset = unit_dataset({7: 2e6, unit_id: 3e6})

        # Act & Assert
        with pytest.raises(ValueError, match=rf"^{re.escape(expected_message)}$"):
            get_unit_bus_names(pv_dataset, UNIT_TO_BUS_NAME, BUS_TABLE)


class TestGetOpenfieldGenerators:
    def test_returns_one_generator_per_installed_orientation(self) -> None:
        # Arrange
        openfield_dataset = unit_dataset({7: 2e6})

        # Act
        generators = get_openfield_generators(openfield_dataset, {7: "CH_Airolo_220"})

        # Assert
        assert [(g.name, g.bus_name, g.capacity_w, g.cost_key, g.sub_type) for g in generators] == [
            ("CH_RES_PV-open_7_180_25", "CH_Airolo_220", 2e6, "PV_Openfield", "PV-open")
        ]
        assert generators[0].hourly_energy_wh.tolist() == [1e6, 1e6, 1e6]


class TestGetAgripvGenerators:
    def test_multiplies_the_specific_power_by_the_capacity(self) -> None:
        # Arrange: tilt 25 and azimuth 225 is technology T1
        agripv_dataset = unit_dataset({7: 2e6}, azimuth=225, tilt=25)

        # Act
        generators = get_agripv_generators(agripv_dataset, {7: "CH_Airolo_220"})

        # Assert
        assert [(g.name, g.cost_key, g.sub_type, g.agripv_technology) for g in generators] == [
            ("CH_RES_AgriPV_T1_7_225_25", "PV-agri-T1", "PV-agri-T1", "T1")
        ]
        assert generators[0].hourly_energy_wh.tolist() == [1e6, 1e6, 1e6]


    def test_raises_for_an_installed_orientation_without_a_technology(self) -> None:
        # Arrange: tilt 45 and azimuth 180 is not in AGRIPV_TECH_MAP
        agripv_dataset = unit_dataset({7: 2e6}, azimuth=180, tilt=45)

        # Act & Assert
        expected_message = "Installed AgriPV (tilt, azimuth) without a technology: [(45, 180)]"
        with pytest.raises(ValueError, match=f"^{re.escape(expected_message)}$"):
            get_agripv_generators(agripv_dataset, {7: "CH_Airolo_220"})


class TestGetAlpineGenerators:
    def test_raises_for_a_node_with_capacity_missing_from_the_bus_table(self) -> None:
        # Arrange
        nodes = alpine_dataset({"CH_Airolo_220": 2.0, "CH_Rotondo_220": 1295.0})

        # Act & Assert
        expected_message = "Alpine nodes with capacity not in the bus table: CH_Rotondo_220 (1,295.0 MW)"
        with pytest.raises(ValueError, match=f"^{re.escape(expected_message)}$"):
            get_alpine_generators(nodes, "5", BUS_TABLE)

    def test_ignores_a_missing_node_without_capacity(self) -> None:
        # Arrange
        nodes = alpine_dataset({"CH_Airolo_220": 2.0, "CH_Rotondo_220": 0.0})

        # Act
        generators = get_alpine_generators(nodes, "5", BUS_TABLE)

        # Assert
        assert [(g.name, g.capacity_w) for g in generators] == [("CH_RES_AlpinePV_S5_CH_Airolo_220", 2e6)]


class TestRaiseForUnknownBuses:
    def test_raises_listing_the_generators_of_unknown_buses(self) -> None:
        # Arrange
        generators = [generator("A", "CH_Airolo_220", [1.0]), generator("B", "Bus101", [1.0])]

        # Act & Assert
        with pytest.raises(ValueError, match=r"^Generators whose bus is not in the bus table: B \(bus 'Bus101'\)$"):
            raise_for_unknown_buses(generators, BUS_TABLE)


class TestRaiseForMissingHours:
    def test_raises_listing_the_generators_with_missing_hours(self) -> None:
        # Arrange
        generators = [generator("A", "CH_Airolo_220", [1.0, 2.0]), generator("B", "CH_Airolo_220", [1.0, np.nan])]

        # Act & Assert
        with pytest.raises(ValueError, match=r"^Generators with hours without data: B$"):
            raise_for_missing_hours(generators)


class TestKeepGeneratorsAboveEnergy:
    def test_drops_generators_at_or_below_the_minimum(self) -> None:
        # Arrange: 1000 Wh is 0.001 MWh
        generators = [generator("A", "CH_Airolo_220", [600.0, 400.0]), generator("B", "CH_Airolo_220", [600.0, 401.0])]

        # Act
        kept = keep_generators_above_energy(generators, 0.001)

        # Assert
        assert [g.name for g in kept] == ["B"]


class TestAnnualizedCosts:
    def test_annualizes_the_investment_and_takes_om_as_a_share_of_it(self, parameters: GeneratorParameters) -> None:
        # Arrange: 1000 CHF/kW is 1100 Euro/kW; annuity factor 0.0650514 at 5 % over 30 years
        cost_parameters = replace(parameters, chf_to_eur=1.1, om_cost_fraction=0.02, wacc=0.05, lifetime_years=30)

        # Act
        investment, om = get_annualized_costs(1000.0, cost_parameters)

        # Assert
        assert (investment, om) == (pytest.approx(71556.5786), pytest.approx(22000.0))


class TestBuildGeneratorTable:
    def test_row_carries_the_bus_and_the_climate_year(self, parameters: GeneratorParameters) -> None:
        # Arrange
        generators = [generator("CH_RES_PV_CH_Verbois_220_15_180_1-10kW", "CH_Verbois_220")]

        # Act
        generator_table = build_generator_table(generators, BUS_TABLE, parameters, 2030)

        # Assert
        row = generator_table.iloc[0]
        assert (row["AfemNodeNum"], row["SwissgridNodeCode"], row["Canton"], row["CantonCode"], row["StartYr"]) == (
            12, "SVERB2A", "Genève", "GE", 2030)
        assert row["Pmax"] == 2.0

    def test_adds_the_agripv_technology_last(self, parameters: GeneratorParameters) -> None:
        # Arrange
        generators = [replace(generator("CH_RES_AgriPV_T1_7_225_25", agripv_technology="T1"), cost_key="PV-agri-T1")]

        # Act
        generator_table = build_generator_table(generators, BUS_TABLE, parameters, 2050)

        # Assert
        assert (generator_table.columns[-1], generator_table["tech"].tolist()) == ("tech", ["T1"])


class TestTablesOfOneGeneratorList:
    def test_give_each_generator_the_same_name_and_number(self, parameters: GeneratorParameters) -> None:
        # Arrange
        generators = [generator("A"), generator("B", "CH_Verbois_220"), generator("C")]

        # Act
        generator_table = build_generator_table(generators, BUS_TABLE, parameters, 2050)
        profile_table = build_profile_table(generators, 2050)

        # Assert
        assert list(zip(generator_table["GenName"], generator_table["idProfile"])) == [("A", 1), ("B", 2), ("C", 3)]
        assert list(zip(profile_table["name"], profile_table["idProfile"])) == [("A", 1), ("B", 2), ("C", 3)]
