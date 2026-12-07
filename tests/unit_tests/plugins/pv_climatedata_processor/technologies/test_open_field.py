"""Open-field PV: one class, every installed orientation of its reference.

Its generators are one per installed (unit, azimuth, tilt) of the reference,
named by the unit's node id, with the capacity the reference's `Wp` gives it.
How a unit id names its node is tested in test_voronoi_units.py.
"""

from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

from src.plugins.pv_climatedata_processor import technologies

OPEN_FIELD = technologies.TECHNOLOGIES["openfield"]


def write_reference(path: Path, units: list, wp: list) -> Path:
    """An open-field-shaped reference: tilt 45, azimuths 90 and 180."""
    hours = pd.date_range("2016-01-01", periods=48, freq="h")
    wp = np.array(wp, dtype="float32").reshape(len(units), 2, 1)
    xr.Dataset(
        {
            "Wp": (("unit", "azimuth", "tilt"), wp),
            "specificPower": (
                ("unit", "time", "azimuth", "tilt"),
                np.full((len(units), len(hours), 2, 1), 0.5, dtype="float32"),
            ),
        },
        coords={"unit": units, "time": hours, "azimuth": [90, 180], "tilt": [45]},
    ).to_netcdf(path)
    return path


class TestItsInstallationsAreTheReferencesCapacity:
    def test_one_row_per_installed_orientation_in_file_order(self, tmp_path: Path) -> None:
        # Arrange: unit 4 has both azimuths, unit 5 only south; NaN is not built
        reference = write_reference(
            tmp_path / "r.nc", [4, 5], [2.5e6, 1.0e6, np.nan, 3.0e5]
        )

        # Act: the input folder is not read
        result = OPEN_FIELD.read_installations("/nowhere", str(reference))

        # Assert
        assert result.to_dict("list") == {
            "GenName": [
                "CH_RES_PV-open_4_90_45",
                "CH_RES_PV-open_4_180_45",
                "CH_RES_PV-open_5_180_45",
            ],
            "BusName": ["CH_Verbois_220", "CH_Verbois_220", "CH_Foretaille_220"],
            "Unit": [4, 4, 5],
            "Azimuth": [90, 180, 180],
            "Tilt": [45, 45, 45],
            "PV Size Class": ["open", "open", "open"],
            "P_built": [2.5, 1.0, 0.3],  # MW, from Wp in W
        }


class TestItsClimateWeights:
    def test_each_column_reads_its_own_climate_variable(self) -> None:
        """Tilt 45 at five azimuths: the projection has every one."""
        # Act
        result = OPEN_FIELD.get_climate_weights(None)("tilt-45_SE", "CH_Verbois_220")

        # Assert
        assert result == {"tilt-45_SE": 1.0}
