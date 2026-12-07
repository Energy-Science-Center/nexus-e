import numpy as np
import pytest
import xarray as xr

from src.plugins.pv_data_nc_to_csv_converter.rooftop import (
    RooftopGeneratorName,
    fill_missing_orientations,
    get_rooftop_generators,
    parse_rooftop_generator_name,
)

NAN = np.nan
SIZE_CLASSES = ["1-10kW", "10-30kW", "30-100kW", "100-300kW", "300-1000kW"]


def yield_dataset(capacity_w_by_tilt: dict[int, float], yield_by_tilt: dict[int, list[float]]) -> xr.Dataset:
    """One unit and azimuth; Wp sits in the first of two size classes; power = yield x Wp."""
    tilts = list(capacity_w_by_tilt)
    wp = np.array([[[[capacity_w_by_tilt[t], 0.0] for t in tilts]]])
    specific_power = np.array([[[yield_by_tilt[t] for t in tilts]]])  # unit, azimuth, tilt, time
    specific_power = np.moveaxis(specific_power, 3, 1)  # unit, time, azimuth, tilt
    power = specific_power * wp.sum(axis=3)[:, np.newaxis, :, :]
    return xr.Dataset(
        {
            "Wp": (["unit", "azimuth", "tilt", "size_class"], wp),
            "power": (["unit", "time", "azimuth", "tilt"], power),
            "specificPower": (["unit", "time", "azimuth", "tilt"], specific_power),
        },
        coords={"unit": [56], "time": [0, 1], "azimuth": [180], "tilt": tilts, "size_class": ["1-10kW", "10-30kW"]},
    )


def hourly(dataset: xr.Dataset, variable: str, tilt: int) -> list[float]:
    return dataset[variable].sel(unit=56, azimuth=180, tilt=tilt).values.tolist()


def size_class_dataset(capacity_w_by_size_class: list[float], power_w: list[float]) -> xr.Dataset:
    """One orientation (unit 56, azimuth 180, tilt 15) at CH_Airolo_220 with the five rooftop size classes."""
    names = np.array([[[[f"CH_RES_PV_CH_Airolo_220_15_180_{size_class}" for size_class in SIZE_CLASSES]]]],
                     dtype=object)
    return xr.Dataset(
        {
            "Wp": (["unit", "azimuth", "tilt", "size_class"], np.array([[[capacity_w_by_size_class]]])),
            "power": (["unit", "time", "azimuth", "tilt"], np.array(power_w).reshape(1, -1, 1, 1)),
            "name": (["unit", "azimuth", "tilt", "size_class"], names),
        },
        coords={"unit": [56], "time": range(len(power_w)), "azimuth": [180], "tilt": [15], "size_class": SIZE_CLASSES},
    )


class TestParseRooftopGeneratorName:
    def test_reads_a_bus_name_with_underscores_from_the_end(self) -> None:
        # Arrange
        generator_name = "CH_RES_PV_CH_Airolo_220_15_180_1-10kW"

        # Act
        name_parts = parse_rooftop_generator_name(generator_name)

        # Assert
        assert name_parts == RooftopGeneratorName("CH_Airolo_220", "15", "180", "1-10kW")

    @pytest.mark.parametrize("generator_name", ["CH_RES_PV_broken", "CH_RES_PV-open_7_180_45_x"])
    def test_returns_none_for_another_form(self, generator_name: str) -> None:
        # Arrange: the name comes from the parameters

        # Act
        name_parts = parse_rooftop_generator_name(generator_name)

        # Assert
        assert name_parts is None


class TestGetRooftopGenerators:
    def test_combines_100_300kw_and_300_1000kw_into_one_generator(self) -> None:
        # Arrange: 4 MW in total, 1 MW of it in 1-10kW and 3 MW in 100-300kW and 300-1000kW
        rooftop_dataset = size_class_dataset([1e6, 0.0, 0.0, 1e6, 2e6], [4e6, 8e6])

        # Act
        generators = get_rooftop_generators(rooftop_dataset)

        # Assert
        assert [(g.name, g.capacity_w, g.cost_key) for g in generators] == [
            ("CH_RES_PV_CH_Airolo_220_15_180_1-10kW", 1e6, "1-10kW"),
            ("CH_RES_PV_CH_Airolo_220_15_180_100-1000kW", 3e6, "100-1000kW"),
        ]
        assert [g.hourly_energy_wh.tolist() for g in generators] == [[1e6, 2e6], [3e6, 6e6]]

    def test_carries_the_bus_of_the_name(self) -> None:
        # Arrange
        rooftop_dataset = size_class_dataset([1e6, 0.0, 0.0, 0.0, 0.0], [1e6])

        # Act
        generators = get_rooftop_generators(rooftop_dataset)

        # Assert
        assert [g.bus_name for g in generators] == ["CH_Airolo_220"]

    def test_returns_no_generator_for_an_orientation_without_capacity(self) -> None:
        # Arrange
        rooftop_dataset = size_class_dataset([0.0] * 5, [NAN])

        # Act
        generators = get_rooftop_generators(rooftop_dataset)

        # Assert
        assert generators == []


class TestFillMissingOrientations:
    def test_fills_from_the_nearest_installed_complete_tilt(self) -> None:
        # Arrange
        rooftop_dataset = yield_dataset({0: 1e6, 3: 2e6, 15: 4e6}, {0: [NAN, NAN], 3: [0.5, 0.25], 15: [0.9, 0.9]})

        # Act
        filled, filled_orientations = fill_missing_orientations(rooftop_dataset)

        # Assert
        assert hourly(filled, "power", 0) == [500_000.0, 250_000.0]
        assert hourly(filled, "specificPower", 0) == [0.5, 0.25]
        assert filled_orientations == ["unit 56, azimuth 180, tilt 0 from tilt 3"]

    def test_takes_the_lower_tilt_on_a_tie(self) -> None:
        # Arrange
        rooftop_dataset = yield_dataset({8: 1e6, 15: 1e6, 22: 1e6}, {8: [0.4, 0.4], 15: [NAN, NAN], 22: [0.6, 0.6]})

        # Act
        filled, _ = fill_missing_orientations(rooftop_dataset)

        # Assert
        assert hourly(filled, "specificPower", 15) == [0.4, 0.4]

    @pytest.mark.parametrize(
        ("capacity_w_by_tilt", "yield_by_tilt"),
        [
            ({0: 1e6, 3: 0.0, 15: 1e6}, {0: [NAN, NAN], 3: [0.5, 0.5], 15: [0.9, 0.9]}),
            ({0: 1e6, 3: 1e6, 15: 1e6}, {0: [NAN, NAN], 3: [NAN, NAN], 15: [0.9, 0.9]}),
        ],
        ids=["nearest_not_installed", "nearest_also_missing"],
    )
    def test_skips_a_neighbour_that_is_not_installed_or_not_complete(
        self, capacity_w_by_tilt: dict[int, float], yield_by_tilt: dict[int, list[float]]
    ) -> None:
        # Arrange
        rooftop_dataset = yield_dataset(capacity_w_by_tilt, yield_by_tilt)

        # Act
        filled, _ = fill_missing_orientations(rooftop_dataset)

        # Assert
        assert hourly(filled, "specificPower", 0) == [0.9, 0.9]

    def test_leaves_the_input_unchanged(self) -> None:
        # Arrange
        rooftop_dataset = yield_dataset({0: 1e6, 3: 1e6}, {0: [NAN, NAN], 3: [0.5, 0.5]})

        # Act
        fill_missing_orientations(rooftop_dataset)

        # Assert
        assert np.isnan(hourly(rooftop_dataset, "power", 0)).all()

    def test_ignores_missing_data_without_capacity(self) -> None:
        # Arrange
        rooftop_dataset = yield_dataset({0: 0.0, 3: 1e6}, {0: [NAN, 0.1], 3: [0.5, 0.5]})

        # Act
        _, filled_orientations = fill_missing_orientations(rooftop_dataset)

        # Assert
        assert filled_orientations == []

    def test_raises_for_an_orientation_missing_only_some_hours(self) -> None:
        # Arrange
        rooftop_dataset = yield_dataset({0: 1e6, 3: 1e6}, {0: [NAN, 0.1], 3: [0.5, 0.5]})

        # Act & Assert
        with pytest.raises(ValueError, match=r"^Orientations with some hours missing: unit 56, azimuth 180, tilt 0$"):
            fill_missing_orientations(rooftop_dataset)

    def test_raises_when_no_tilt_can_fill_the_orientation(self) -> None:
        # Arrange
        rooftop_dataset = yield_dataset({0: 1e6, 3: 0.0}, {0: [NAN, NAN], 3: [0.5, 0.5]})

        # Act & Assert
        expected_message = "No installed tilt with complete data to fill unit 56, azimuth 180, tilt 0"
        with pytest.raises(ValueError, match=f"^{expected_message}$"):
            fill_missing_orientations(rooftop_dataset)
