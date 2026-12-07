import numpy as np
import xarray as xr

from src.plugins.pv_data_nc_to_csv_converter.generator_reduction import apply_generator_number_reduction


def rooftop_dataset(tilts: tuple[int, ...] = (0, 3, 8)) -> xr.Dataset:
    """One unit, azimuth 180, one size class, Wp 1, 2, 4, ... per tilt; power 10 W per Wp in each of 2 hours."""
    wp = np.array([[[[2.0 ** i] for i in range(len(tilts))]]])
    power = np.moveaxis(np.repeat(wp[..., 0][..., np.newaxis] * 10, 2, axis=-1), 3, 1)
    names = np.array([[[[f"CH_RES_PV_CH_Airolo_220_{t}_180_1-10kW"] for t in tilts]]], dtype=object)
    return xr.Dataset(
        {"Wp": (["unit", "azimuth", "tilt", "size_class"], wp),
         "power": (["unit", "time", "azimuth", "tilt"], power),
         "name": (["unit", "azimuth", "tilt", "size_class"], names)},
        coords={"unit": [56], "time": [0, 1], "azimuth": [180], "tilt": list(tilts), "size_class": ["1-10kW"]},
    )


class TestApplyGeneratorNumberReduction:
    def test_merges_tilts_3_and_8_into_15_and_keeps_flat_roofs(self) -> None:
        # Arrange
        rooftop = rooftop_dataset()

        # Act
        reduced = apply_generator_number_reduction(rooftop)

        # Assert
        assert reduced["tilt"].values.tolist() == [0, 15]
        assert reduced["Wp"].values[0, 0, :, 0].tolist() == [1.0, 6.0]
        assert reduced["power"].values[0, :, 0, 1].tolist() == [60.0, 60.0]
        assert reduced["name"].values[0, 0, 1, 0] == "CH_RES_PV_CH_Airolo_220_15_180_1-10kW"

    def test_keeps_a_tilt_missing_from_the_merges(self) -> None:
        # Arrange: tilt 22 is not in TILT_MERGES
        rooftop = rooftop_dataset((3, 22))

        # Act
        reduced = apply_generator_number_reduction(rooftop)

        # Assert
        assert reduced["tilt"].values.tolist() == [15, 22]
        assert reduced["name"].values[0, 0, :, 0].tolist() == [
            "CH_RES_PV_CH_Airolo_220_15_180_1-10kW", "CH_RES_PV_CH_Airolo_220_22_180_1-10kW"
        ]
