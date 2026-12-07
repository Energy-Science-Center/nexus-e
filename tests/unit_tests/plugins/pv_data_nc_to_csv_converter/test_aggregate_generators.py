import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from src.plugins.pv_data_nc_to_csv_converter.aggregate_generators import (
    TILT_EXPAND,
    AggregationGroup,
    get_aggregated_generators,
    read_aggregation_groups,
)

BUS = "CH_Airolo_220"
SIZE_CLASSES = ["1-10kW", "10-30kW"]


def nc_name(bus: str, tilt: int, size_class: str) -> str:
    return f"CH_RES_PV_{bus}_{tilt}_180_{size_class}"


def rooftop_dataset(capacity_w_by_tilt: dict[int, list[float]], yield_by_tilt: dict[int, float],
                    n_hours: int = 3) -> xr.Dataset:
    """One unit at BUS with azimuth 180; constant hourly yield (W/Wp) per tilt."""
    tilts = list(capacity_w_by_tilt)
    wp = np.array([[[capacity_w_by_tilt[t] for t in tilts]]])
    specific_power = np.array([[[[yield_by_tilt[t] for t in tilts]]] * n_hours]).reshape(1, n_hours, 1, len(tilts))
    names = np.array([[[[nc_name(BUS, t, s) for s in SIZE_CLASSES] for t in tilts]]], dtype=object)
    return xr.Dataset(
        {
            "Wp": (["unit", "azimuth", "tilt", "size_class"], wp),
            "specificPower": (["unit", "time", "azimuth", "tilt"], specific_power),
            "name": (["unit", "azimuth", "tilt", "size_class"], names),
        },
        coords={"unit": [1], "time": range(n_hours), "azimuth": [180], "tilt": tilts, "size_class": SIZE_CLASSES},
    )


def group(new_units_names: list[str], capacity_mw: float) -> list[AggregationGroup]:
    return [AggregationGroup(BUS, "1-10kW", new_units_names, capacity_mw)]


class TestGetAggregatedGenerators:
    def test_scales_the_summed_profile_to_the_new_units_capacity(self) -> None:
        # Arrange: tilts 25 and 35 (merged tilt 30) with 1 MW each at 0.5 and 0.25 W/Wp; NewUnits holds 4 MW
        pv_dataset = rooftop_dataset({25: [1e6, 0.0], 35: [1e6, 0.0]}, {25: 0.5, 35: 0.25})
        groups = group([nc_name(BUS, 30, "1-10kW")], capacity_mw=4.0)

        # Act
        generators = get_aggregated_generators(groups, pv_dataset, generator_number_reduction=True)

        # Assert: (0.5 + 0.25) MW per 2 MW, times 4 MW, is 1.5 MW in each hour
        assert [(g.name, g.capacity_w, g.cost_key) for g in generators] == [(f"CH_RES_PV_{BUS}_1-10kW", 4e6, "1-10kW")]
        assert generators[0].hourly_energy_wh.tolist() == [1.5e6, 1.5e6, 1.5e6]

    def test_keeps_every_hour_of_the_dataset(self) -> None:
        # Arrange: the dataset holds a full year
        pv_dataset = rooftop_dataset({25: [1e6, 0.0]}, {25: 0.5}, n_hours=8760)
        groups = group([nc_name(BUS, 25, "1-10kW")], capacity_mw=2.0)

        # Act
        generators = get_aggregated_generators(groups, pv_dataset, generator_number_reduction=False)

        # Assert
        assert len(generators[0].hourly_energy_wh) == 8760

    def test_zero_capacity_entry_with_missing_yield_does_not_zero_the_group(self) -> None:
        # Arrange: tilt 35 has no capacity and no yield data
        pv_dataset = rooftop_dataset({25: [1e6, 0.0], 35: [0.0, 0.0]}, {25: 0.5, 35: np.nan})
        groups = group([nc_name(BUS, 25, "1-10kW"), nc_name(BUS, 35, "1-10kW")], capacity_mw=2.0)

        # Act
        generators = get_aggregated_generators(groups, pv_dataset, generator_number_reduction=False)

        # Assert: 2 MW at 0.5 W/Wp in each of 3 hours
        assert generators[0].annual_energy_mwh == pytest.approx(3.0)

    def test_raises_for_a_group_without_capacity_in_the_netcdf(self) -> None:
        # Arrange
        pv_dataset = rooftop_dataset({25: [1e6, 0.0], 35: [0.0, 0.0]}, {25: 0.5, 35: 0.5})
        groups = group([nc_name(BUS, 35, "1-10kW")], capacity_mw=2.0)

        # Act & Assert
        expected_message = f"CH_RES_PV_{BUS}_1-10kW: 2.000 MW in NewUnits but no NetCDF entry with capacity"
        with pytest.raises(ValueError, match=f"^{re.escape(expected_message)}$"):
            get_aggregated_generators(groups, pv_dataset, generator_number_reduction=False)

    def test_raises_for_a_name_missing_from_the_netcdf(self) -> None:
        # Arrange
        pv_dataset = rooftop_dataset({25: [1e6, 0.0]}, {25: 0.5})
        missing_name = nc_name(BUS, 45, "1-10kW")
        groups = group([nc_name(BUS, 25, "1-10kW"), missing_name], capacity_mw=2.0)

        # Act & Assert
        expected_message = f"{missing_name} (from NewUnits {missing_name}) is not in the NetCDF"
        with pytest.raises(ValueError, match=f"^{re.escape(expected_message)}$"):
            get_aggregated_generators(groups, pv_dataset, generator_number_reduction=False)

    def test_reads_each_tilt_of_a_full_run_once(self) -> None:
        # Arrange: tilts 3, 8 and 15 with 1 W each at 1, 1 and 4 W/Wp, named one by one as in a full run
        pv_dataset = rooftop_dataset({3: [1.0, 0.0], 8: [1.0, 0.0], 15: [1.0, 0.0]}, {3: 1.0, 8: 1.0, 15: 4.0})
        groups = group([nc_name(BUS, tilt, "1-10kW") for tilt in (3, 8, 15)], capacity_mw=3e-6)

        # Act
        generators = get_aggregated_generators(groups, pv_dataset, generator_number_reduction=False)

        # Assert: 1 + 1 + 4 Wh in each hour
        assert generators[0].hourly_energy_wh.tolist() == pytest.approx([6.0, 6.0, 6.0])

    def test_raises_for_a_merged_away_tilt_in_a_genred_run(self) -> None:
        # Arrange: tilt 3 is merged into 15, so a genred NewUnits never names it
        pv_dataset = rooftop_dataset({3: [1.0, 0.0], 15: [1.0, 0.0]}, {3: 1.0, 15: 4.0})
        full_run_name = nc_name(BUS, 3, "1-10kW")
        groups = group([full_run_name, nc_name(BUS, 15, "1-10kW")], capacity_mw=2e-6)

        # Act & Assert
        expected_message = (f"NewUnits {full_run_name} has tilt 3, which generator_number_reduction merges away; "
                            "set generator_number_reduction = false for NewUnits of a full run")
        with pytest.raises(ValueError, match=f"^{re.escape(expected_message)}$"):
            get_aggregated_generators(groups, pv_dataset, generator_number_reduction=True)


class TestReadAggregationGroups:
    def test_groups_the_pv_roof_generators_per_bus_and_size_class(self, tmp_path: Path) -> None:
        # Arrange
        pd.DataFrame({
            "GenName": [nc_name(BUS, 25, "1-10kW"), nc_name(BUS, 35, "1-10kW"), nc_name(BUS, 25, "10-30kW"), "Wind_1"],
            "Technology": ["PV-roof", "PV-roof", "PV-roof", "Wind"],
            "Pmax": [1.0, 2.0, 4.0, 8.0],
        }).to_excel(tmp_path / "NewUnits.xlsx")

        # Act
        groups = read_aggregation_groups(tmp_path / "NewUnits.xlsx")

        # Assert
        assert [(g.aggregated_name, g.capacity_mw, len(g.new_units_names)) for g in groups] == [
            (f"CH_RES_PV_{BUS}_1-10kW", 3.0, 2), (f"CH_RES_PV_{BUS}_10-30kW", 4.0, 1)
        ]

    def test_raises_for_a_pv_roof_name_that_does_not_parse(self, tmp_path: Path) -> None:
        # Arrange
        pd.DataFrame({
            "GenName": [nc_name(BUS, 25, "1-10kW"), "CH_RES_PV_broken"],
            "Technology": ["PV-roof", "PV-roof"],
            "Pmax": [1.0, 2.0],
        }).to_excel(tmp_path / "NewUnits.xlsx")

        # Act & Assert
        with pytest.raises(ValueError, match="^PV-roof names in NewUnits that do not parse: CH_RES_PV_broken$"):
            read_aggregation_groups(tmp_path / "NewUnits.xlsx")


class TestTiltExpand:
    def test_lists_the_netcdf_tilts_behind_each_merged_tilt(self) -> None:
        # Arrange
        merged = ["0", "15", "30", "60"]

        # Act
        merged_tilts = {tilt: TILT_EXPAND[tilt] for tilt in merged}

        # Assert
        assert merged_tilts == {"0": ["0"], "15": ["3", "8", "15"], "30": ["25", "35"], "60": ["45", "60", "80"]}
