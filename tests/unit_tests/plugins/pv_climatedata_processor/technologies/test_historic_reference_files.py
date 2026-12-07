"""Tests for finding, checking and reading a technology's historic reference file."""

import logging
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from src.plugins.pv_climatedata_processor import technologies
from src.plugins.pv_climatedata_processor.technologies import historic_reference_files, rooftop

from ..conftest import no_default


class TestLocatingTheReferenceFile:
    """One rule, used by steps 02 and 03, that never chooses a file by its name."""

    def test_a_declared_file_of_any_name_wins_over_the_default(self, tmp_path: Path) -> None:
        # Arrange
        declared = tmp_path / "delivery_07_final_v2.nc"
        declared.touch()

        # Act
        result = historic_reference_files.locate_historic_reference(
            str(declared), technologies.TECHNOLOGIES["rooftop"]
        )

        # Assert
        assert result == str(declared)

    @pytest.mark.parametrize("configured", [None, ""])
    def test_nothing_declared_means_the_default_in_the_module_folder(
        self, configured, rooftop_default_reference: Path
    ) -> None:
        # Act
        result = historic_reference_files.locate_historic_reference(
            configured, technologies.TECHNOLOGIES["rooftop"]
        )

        # Assert
        assert result == str(rooftop_default_reference)

    @pytest.mark.parametrize(
        "technology",
        [
            no_default(),
            # Delivered outside the module, under whatever name.
            technologies.TECHNOLOGIES["openfield"],
            technologies.TECHNOLOGIES["agri"],
            technologies.TECHNOLOGIES["alpine"],
        ],
        ids=lambda technology: technology.key,
    )
    def test_nothing_declared_and_no_default_raises(self, technology) -> None:
        """A technology without a default location must be pointed at its file."""
        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape(
                "no historic reference file is declared and the technology has no default; "
                "declare one in path_technology_references"
            ),
        ):
            historic_reference_files.locate_historic_reference(None, technology)

    def test_a_folder_holding_one_file_means_that_file(self, tmp_path: Path) -> None:
        """So a playlist may name the folder its file is delivered in."""
        # Arrange
        only = tmp_path / "whatever_it_is_called.nc"
        only.touch()
        (tmp_path / "notes.txt").touch()

        # Act
        result = historic_reference_files.locate_historic_reference(str(tmp_path), no_default())

        # Assert
        assert result == str(only)

    def test_a_folder_of_several_files_raises_naming_them(self, tmp_path: Path) -> None:
        """A folder of several files is refused, not resolved by sort order."""
        # Arrange
        for name in ("b.nc", "a.nc"):
            (tmp_path / name).touch()

        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape(
                f"2 .nc files in the historic reference folder {tmp_path}: ['a.nc', 'b.nc']; "
                "declare the file itself"
            ),
        ):
            historic_reference_files.locate_historic_reference(str(tmp_path), no_default())

    def test_an_empty_folder_raises(self, tmp_path: Path) -> None:
        # Act & Assert
        with pytest.raises(
            FileNotFoundError, match=re.escape(f"no .nc file in the historic reference folder {tmp_path}")
        ):
            historic_reference_files.locate_historic_reference(str(tmp_path), no_default())

    def test_a_missing_file_raises(self, tmp_path: Path) -> None:
        # Act & Assert
        with pytest.raises(
            FileNotFoundError,
            match=re.escape(f"historic reference file not found: {tmp_path / 'absent.nc'}"),
        ):
            historic_reference_files.locate_historic_reference(str(tmp_path / "absent.nc"), no_default())


class TestTheReferenceContract:
    """A file is accepted for what it carries, not what it is called."""

    @staticmethod
    def write(path: Path, variables: tuple[str, ...]) -> None:
        xr.Dataset(
            {name: (("unit", "time"), np.zeros((1, 2))) for name in variables},
            coords={"unit": [0], "time": [0, 1]},
        ).to_netcdf(path)

    def test_a_file_carrying_the_contract_is_accepted(self, tmp_path: Path) -> None:
        # Arrange
        path = tmp_path / "anything.nc"
        self.write(path, ("Wp",))

        # Act & Assert: no exception
        historic_reference_files.check_historic_reference_contract(str(path), no_default())

    def test_a_missing_variable_is_refused_by_name(self, tmp_path: Path) -> None:
        # Arrange
        path = tmp_path / "anything.nc"
        self.write(path, ("Wp",))

        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape(
                f"{path} is not a historic reference file for this technology: missing "
                "dimensions [] and variables ['energy_yield']"
            ),
        ):
            historic_reference_files.check_historic_reference_contract(
                str(path), no_default(required_vars=("Wp", "energy_yield"))
            )

    def test_a_missing_dimension_is_refused_by_name(self, tmp_path: Path) -> None:
        # Arrange
        path = tmp_path / "anything.nc"
        self.write(path, ("Wp",))

        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape(
                f"{path} is not a historic reference file for this technology: missing "
                "dimensions ['node_id'] and variables []"
            ),
        ):
            historic_reference_files.check_historic_reference_contract(
                str(path), no_default(required_dims=("time", "node_id"))
            )

    def test_an_absent_optional_variable_is_logged_not_refused(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Arrange
        path = tmp_path / "anything.nc"
        self.write(path, ("Wp",))

        # Act
        with caplog.at_level(logging.INFO, logger=historic_reference_files.logger.name):
            historic_reference_files.check_historic_reference_contract(
                str(path), no_default(optional_vars=("winter_gwh",))
            )

        # Assert
        assert "winter_gwh" in caplog.text


class TestInstalledMeansTheSameEverywhere:
    """An orientation is installed where any of its size classes carries
    capacity; every axis but unit, azimuth and tilt is reduced."""

    @pytest.mark.parametrize(
        ("dims", "values", "expected_dims", "expected"),
        [
            (   # one unit, one azimuth, two tilts, two size classes
                ("unit", "azimuth", "tilt", "size_class"),
                [[[[5.0, 3.0], [0.0, 0.0]]]],
                ("unit", "azimuth", "tilt"),
                [[[True, False]]],
            ),
            (   # no extra axis to reduce
                ("unit", "azimuth", "tilt"),
                [[[2.0, 0.0]]],
                ("unit", "azimuth", "tilt"),
                [[[True, False]]],
            ),
            (   # one unit's slice, as steps 02 and 03 ask after `isel(unit=...)`
                ("azimuth", "tilt", "size_class"),
                [[[0.0, 1.0], [0.0, 0.0]]],
                ("azimuth", "tilt"),
                [[True, False]],
            ),
        ],
    )
    def test_only_the_non_orientation_axes_are_reduced(
        self, dims: tuple, values: list, expected_dims: tuple, expected: list
    ) -> None:
        # Arrange
        wp = xr.DataArray(np.array(values, dtype=float), dims=dims)

        # Act
        result = historic_reference_files.get_installed_orientations(wp)

        # Assert
        assert result.dims == expected_dims
        assert result.values.tolist() == expected


def orientations_dataset(series: dict, wp: dict, tilts=(0, 3, 8, 15)) -> xr.Dataset:
    """Two units, azimuths 90 and 180: {(unit, azimuth, tilt): series or
    value} and {(unit, azimuth, tilt): W}; everything else NaN, uninstalled."""
    hours = 4
    power = np.full((2, hours, 2, len(tilts)), np.nan)
    capacity = np.zeros((2, 2, len(tilts), 1))
    azimuths = [90, 180]
    for (u, a, t), values in series.items():
        power[u, :, azimuths.index(a), tilts.index(t)] = values
    for (u, a, t), watts in wp.items():
        capacity[u, azimuths.index(a), tilts.index(t), 0] = watts
    names = np.full((2, 2, len(tilts), 1), "CH_RES_PV_CH_Aathal_220_0_180_1-10kW", dtype=object)
    names[1] = "CH_RES_PV_CH_Gondo_220_0_180_1-10kW"
    return xr.Dataset(
        {
            "specificPower": (("unit", "time", "azimuth", "tilt"), power),
            "Wp": (("unit", "azimuth", "tilt", "size_class"), capacity),
            "name": (("unit", "azimuth", "tilt", "size_class"), names),
        },
        coords={
            "unit": [0, 1], "time": pd.date_range("2016-01-01", periods=hours, freq="h"),
            "azimuth": azimuths, "tilt": list(tilts), "size_class": [0],
        },
    )


class TestAnInstalledOrientationWithNoDataReadsItsNearestTilt:
    """CH_Gondo_220 tilt 0 azimuth 180: capacity, and no hour of data, in
    every historic reference file delivered."""

    @pytest.mark.parametrize(
        ("series", "wp", "expected"),
        [
            (   # Gondo's flat roof empty; tilts 3 and 15 there
                {(1, 180, 3): 2.0, (1, 180, 15): 5.0},
                {(1, 180, 0): 437e3, (1, 180, 3): 5e3, (1, 180, 15): 97e3},
                {(1, 180, 0): 3},
            ),
            (   # by degrees, not by order: tilt 8 empty; 0 is 8 away, 15 is 7 away
                {(0, 90, 0): 1.0, (0, 90, 15): 3.0},
                {(0, 90, 0): 1.0, (0, 90, 8): 1.0, (0, 90, 15): 1.0},
                {(0, 90, 8): 15},
            ),
        ],
    )
    def test_it_reads_the_nearest_installed_complete_tilt(
        self, series: dict, wp: dict, expected: dict
    ) -> None:
        # Arrange
        ds = orientations_dataset(series, wp)

        # Act
        result = historic_reference_files._get_empty_orientation_substitutes(ds)

        # Assert
        assert result == expected

    def test_on_a_tie_the_lower_tilt(self) -> None:
        # Arrange: tilt 3 empty, tilts 0 and 6 installed, both 3 away
        ds = orientations_dataset(
            {(0, 90, 0): 1.0, (0, 90, 6): 3.0},
            {(0, 90, 0): 1.0, (0, 90, 6): 1.0, (0, 90, 3): 1.0},
            tilts=(0, 3, 6, 8),
        )

        # Act
        result = historic_reference_files._get_empty_orientation_substitutes(ds)

        # Assert
        assert result == {(0, 90, 3): 0}

    def test_another_azimuth_or_unit_is_never_read(self) -> None:
        # Arrange: data at the same tilt elsewhere, none at this unit's azimuth
        ds = orientations_dataset(
            {(0, 180, 0): 1.0, (1, 90, 3): 1.0},
            {(1, 180, 0): 1.0, (0, 180, 0): 1.0, (1, 90, 3): 1.0},
        )

        # Act
        result = historic_reference_files._get_empty_orientation_substitutes(ds)

        # Assert
        assert result == {(1, 180, 0): None}

    def test_an_uninstalled_or_incomplete_tilt_is_not_read(self) -> None:
        """An uninstalled series need not be anything; a partial one is not whole."""
        # Arrange: tilt 3 has data but no capacity; tilt 8 is missing an hour
        ds = orientations_dataset(
            {(1, 180, 3): 2.0, (1, 180, 8): [1.0, np.nan, 1.0, 1.0], (1, 180, 15): 5.0},
            {(1, 180, 0): 1.0, (1, 180, 8): 1.0, (1, 180, 15): 1.0},
        )

        # Act
        result = historic_reference_files._get_empty_orientation_substitutes(ds)

        # Assert
        assert result == {(1, 180, 0): 15}

    def test_the_fill_copies_the_series_and_changes_nothing_else(self) -> None:
        # Arrange
        ds = orientations_dataset(
            {(1, 180, 3): [1.0, 2.0, 3.0, 4.0], (0, 180, 0): 9.0},
            {(1, 180, 0): 1.0, (1, 180, 3): 1.0, (0, 180, 0): 1.0},
        )

        # Act
        result = historic_reference_files.fill_empty_orientations(ds)

        # Assert
        filled = result["specificPower"].sel(unit=1, azimuth=180, tilt=0).values.tolist()
        assert filled == [1.0, 2.0, 3.0, 4.0]
        others = result["specificPower"].where(
            ~((result["unit"] == 1) & (result["azimuth"] == 180) & (result["tilt"] == 0))
        )
        xr.testing.assert_identical(
            others, ds["specificPower"].where(others.notnull())
        )
        assert ds["specificPower"].sel(unit=1, azimuth=180, tilt=0).isnull().all()

    def test_it_works_on_one_units_slice(self) -> None:
        """How step 03's workers call it: they never read the whole file."""
        # Arrange
        ds = orientations_dataset(
            {(1, 180, 3): 2.0}, {(1, 180, 0): 1.0, (1, 180, 3): 1.0}
        )

        # Act
        result = historic_reference_files.fill_empty_orientations(ds.isel(unit=[1]))

        # Assert
        assert result["specificPower"].sel(azimuth=180, tilt=0).values.ravel().tolist() == [2.0] * 4

    def test_a_file_with_nothing_empty_is_unchanged(self) -> None:
        # Arrange
        ds = orientations_dataset({(0, 180, 0): 1.0}, {(0, 180, 0): 1.0})

        # Act
        result = historic_reference_files.fill_empty_orientations(ds)

        # Assert
        xr.testing.assert_identical(result, ds)

    def test_each_is_logged_by_bus_with_what_it_is_read_as(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Arrange
        ds = orientations_dataset(
            {(1, 180, 3): 2.0},
            {(1, 180, 0): 437_170.5, (1, 180, 3): 5e3, (0, 90, 8): 1e3},
        )

        # Act
        with caplog.at_level(logging.WARNING, logger=historic_reference_files.logger.name):
            historic_reference_files.report_empty_orientations(ds, rooftop.ROOFTOP)

        # Assert
        assert (
            "CH_Gondo_220 tilt 0 azimuth 180 (437 kWp) has no historic reference data; "
            "read as tilt 3 at the same bus and azimuth"
        ) in caplog.text
        assert (
            "CH_Aathal_220 tilt 8 azimuth 90 (1 kWp) has no historic reference data and "
            "no installed tilt with data at its azimuth to read instead"
        ) in caplog.text


def two_unit_reference() -> xr.Dataset:
    """Two units, one azimuth, tilts 0 and 35, two size classes, three 2016 hours.

    Annual sums per (unit, tilt): unit 0 gives 3 and 6. `Wp` installs unit 0's
    tilts 0 and 35 and unit 1's tilt 35, whose series is all NaN.
    """
    power = np.empty((2, 3, 1, 2))   # unit, time, azimuth, tilt
    power[0, :, 0, 0] = 1.0
    power[0, :, 0, 1] = 2.0
    power[1, :, 0, 0] = 3.0
    power[1, :, 0, 1] = np.nan
    wp = np.array([[[[1.0, 1.0], [1.0, 0.0]]], [[[0.0, 0.0], [1.0, 0.0]]]])
    return xr.Dataset(
        {
            "specificPower": (("unit", "time", "azimuth", "tilt"), power),
            "Wp": (("unit", "azimuth", "tilt", "size_class"), wp),
        },
        coords={
            "unit": [0, 1],
            "time": pd.date_range("2016-01-01", periods=3, freq="h"),
            "azimuth": [180],
            "tilt": [0, 35],
            "size_class": [0, 1],
        },
    )


class TestTheMeanYieldOfInstalledOrientations:
    def test_only_the_reference_year_is_counted(self) -> None:
        """Hours from another year in the file must not enter the annual sum."""
        # Arrange: the two-unit file, plus a 2015 hour worth 100 everywhere
        year_2016 = two_unit_reference()
        hour_2015 = year_2016.isel(time=[0]).assign_coords(
            time=pd.to_datetime(["2015-12-31 23:00"])
        )
        hour_2015["specificPower"] = hour_2015["specificPower"].fillna(0) + 100.0
        both = xr.concat([hour_2015, year_2016], dim="time", data_vars="minimal")
        both["Wp"] = year_2016["Wp"]

        # Act
        result = historic_reference_files.get_mean_yield(both)

        # Assert: (3 + 6) / 2, as without the 2015 hour
        assert result == pytest.approx(4.5)

    def test_a_file_without_the_reference_year_is_refused(self) -> None:
        # Arrange
        other_year = two_unit_reference().assign_coords(
            time=pd.date_range("2017-01-01", periods=3, freq="h")
        )

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape("the historic reference file has no data for 2016")):
            historic_reference_files.get_mean_yield(other_year)

    def test_a_wp_without_its_orientation_axes_is_refused(self) -> None:
        """A Wp without `unit` would broadcast into a wrong mean silently."""
        # Arrange
        broken = two_unit_reference()
        broken["Wp"] = broken["Wp"].isel(unit=0, drop=True)
        message = "Wp is missing dimensions ['unit']; found ['azimuth', 'tilt', 'size_class']"

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            historic_reference_files.get_mean_yield(broken)


class TestARelativeReferencePathMeansTheModuleFolder:
    def test_a_folder_beside_the_module_is_found_from_anywhere(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
        rooftop_default_reference: Path,
    ) -> None:
        """Wherever the process stands, a relative path names a folder of the
        module; the folder's one file is the reference."""
        # Arrange
        monkeypatch.chdir(tmp_path)

        # Act
        result = historic_reference_files.locate_historic_reference("historic_pv_data", rooftop.ROOFTOP)

        # Assert
        assert result == str(rooftop_default_reference)
