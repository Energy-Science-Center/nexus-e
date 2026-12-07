"""Agri-PV: four types on one reference, each type one geometry.

Its generators are one per installed (unit, azimuth, tilt) of the reference,
typed T1-T4 by their geometry, named by the unit's node id, each type priced
by its own row and uploaded as its own technology, PV-agri-T1 to PV-agri-T4.
"""

import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from src.plugins.pv_climatedata_processor import climate_data_processor as processor
from src.plugins.pv_climatedata_processor import technologies

AGRI = technologies.TECHNOLOGIES["agri"]

CONFIGURATION = Path(processor.__file__).parent / "configuration_data"


def write_reference(path: Path, units: list, tilts: list, azimuths: list, wp) -> Path:
    """An agri-shaped reference: Wp(unit, azimuth, tilt), in W."""
    hours = pd.date_range("2016-01-01", periods=48, freq="h")
    wp = np.array(wp, dtype="float32").reshape(len(units), len(azimuths), len(tilts))
    xr.Dataset(
        {
            "Wp": (("unit", "azimuth", "tilt"), wp),
            "specificPower": (
                ("unit", "time", "azimuth", "tilt"),
                np.full((len(units), len(hours), len(azimuths), len(tilts)), 0.5, dtype="float32"),
            ),
        },
        coords={"unit": units, "time": hours, "azimuth": azimuths, "tilt": tilts},
    ).to_netcdf(path)
    return path


class TestItsInstallationsAreTheReferencesCapacity:
    def test_one_typed_row_per_installed_orientation_in_file_order(self, tmp_path: Path) -> None:
        # Arrange: unit 4 has T2 and T1, unit 5 only T1; zero is not built
        reference = write_reference(
            tmp_path / "r.nc", [4, 5], tilts=[25, 90], azimuths=[90, 225],
            # (azimuth 90: tilt 25, tilt 90), (azimuth 225: tilt 25, tilt 90)
            wp=[[0, 2.0e6], [1.0e6, 0], [0, 0], [3.0e5, 0]],
        )

        # Act: the input folder is not read
        result = AGRI.read_installations("/nowhere", str(reference))

        # Assert
        assert result.to_dict("list") == {
            "GenName": [
                "CH_RES_AgriPV_T2_4_90_90",
                "CH_RES_AgriPV_T1_4_225_25",
                "CH_RES_AgriPV_T1_5_225_25",
            ],
            "BusName": ["CH_Verbois_220", "CH_Verbois_220", "CH_Foretaille_220"],
            "Unit": [4, 4, 5],
            "Azimuth": [90, 225, 225],
            "Tilt": [90, 25, 25],
            "PV Size Class": ["T2", "T1", "T1"],
            "P_built": [2.0, 1.0, 0.3],
        }

    def test_capacity_on_a_geometry_of_no_type_is_refused(self, tmp_path: Path) -> None:
        """It has no cost row to price it by."""
        # Arrange: tilt 25 at azimuth 90 is no agri type
        reference = write_reference(
            tmp_path / "r.nc", [4], tilts=[25], azimuths=[90], wp=[1.0e6]
        )

        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape(
                "no agri type is tilt 25, azimuth 90; the types are "
                "{'T1': (25, 225), 'T2': (90, 90), 'T3': (15, 225), 'T4': (25, 180)} "
                "as (tilt, azimuth)"
            ),
        ):
            AGRI.read_installations("/nowhere", str(reference))
