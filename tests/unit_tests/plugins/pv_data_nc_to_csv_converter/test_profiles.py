from dataclasses import replace

import numpy as np
import pytest

from src.plugins.pv_data_nc_to_csv_converter.gens import PvGenerator
from src.plugins.pv_data_nc_to_csv_converter.profiles import build_profile_table


def generator(name: str, bus_name: str = "CH_Airolo_220", hourly_energy_wh: list[float] | None = None,
              agripv_technology: str | None = None) -> PvGenerator:
    return PvGenerator(name, bus_name, 2e6, np.array(hourly_energy_wh or [1e6, 2e6, 3e6]), "1-10kW", "PV-roof",
                       agripv_technology)


class TestBuildProfileTable:
    def test_converts_the_hourly_energy_to_mwh(self) -> None:
        # Arrange
        generators = [generator("A", hourly_energy_wh=[1e6, 2e6, 3e6])]

        # Act
        profile_table = build_profile_table(generators, 2050)

        # Assert
        row = profile_table.iloc[0]
        assert [row[1], row[2], row[3], row["SUM"], row["MAX"]] == [1.0, 2.0, 3.0, 6.0, 3.0]

    def test_divides_float32_values_in_float64(self) -> None:
        # Arrange: NetCDF values are float32; 1.1 MWh has no exact float32 value
        generators = [replace(generator("A"), hourly_energy_wh=np.array([1.1e6, 2e6, 3e6], dtype=np.float32))]

        # Act
        profile_table = build_profile_table(generators, 2050)

        # Assert
        assert profile_table[1].tolist() == [1.1]

    def test_profile_row_carries_the_climate_year(self) -> None:
        # Arrange
        generators = [generator("A")]

        # Act
        profile_table = build_profile_table(generators, 2030)

        # Assert
        assert profile_table["year"].tolist() == [2030]

    def test_puts_the_agripv_technology_after_the_name(self) -> None:
        # Arrange
        generators = [generator("CH_RES_AgriPV_T1_7_225_25", agripv_technology="T1")]

        # Act
        profile_table = build_profile_table(generators, 2050)

        # Assert
        assert list(profile_table.columns[:3]) == ["idProfile", "name", "tech"]

    def test_gives_each_profile_its_own_statistics(self) -> None:
        # Arrange: the population standard deviation of 1, 2 and 3 MWh is 0.8165 MWh
        generators = [generator("A", hourly_energy_wh=[1e6, 2e6, 3e6]),
                      generator("B", hourly_energy_wh=[4e6, 4e6, 4e6])]

        # Act
        profile_table = build_profile_table(generators, 2050)

        # Assert
        assert profile_table["MIN"].tolist() == [1.0, 4.0]
        assert profile_table["AVG"].tolist() == [2.0, 4.0]
        assert profile_table["Std Dev"].tolist() == pytest.approx([0.8164966, 0.0])

    def test_puts_the_hours_between_the_metadata_and_the_statistics(self) -> None:
        # Arrange
        generators = [generator("A")]

        # Act
        profile_table = build_profile_table(generators, 2050)

        # Assert
        assert list(profile_table.columns) == [
            "idProfile", "name", "Country", "year", "type", "resolution", "unit", 1, 2, 3,
            "SUM", "MAX", "MIN", "AVG", "Std Dev",
        ]
