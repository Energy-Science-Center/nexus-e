"""Tests for `step_03_temporal_downscaling.py`.

Fixtures are small synthetic datasets: nothing here opens rooftop's 165 MB
historic reference file.
"""

import dataclasses
import re
from collections.abc import Callable
from pathlib import Path
from traceback import format_exception
from types import ModuleType

import numpy as np
import pandas as pd
import pytest
import xarray as xr
from src.plugins.pv_climatedata_processor import technologies
from .conftest import ROOFTOP, step_03_config

BUS = "Test_Bus_220"


@pytest.fixture
def historic_dataset() -> xr.Dataset:
    """A one-unit, one-azimuth, three-tilt dataset shaped like the real file.

    `specificPower` is (unit, time, azimuth, tilt); `name` and `Wp` are
    (unit, azimuth, tilt, size_class). Tilts 0 and 3 are installed, with
    series of 1.0 and 2.0; tilt 8 has no capacity and a zero series.
    """
    n_time = 6
    azimuths = [180]
    tilts = [0, 3, 8]

    values = np.zeros((1, n_time, len(azimuths), len(tilts)))
    values[0, :, 0, 0] = 1.0
    values[0, :, 0, 1] = 2.0

    wp = np.zeros((1, len(azimuths), len(tilts), 1))
    wp[0, 0, 0, 0] = 1000.0
    wp[0, 0, 1, 0] = 1000.0

    names = np.full(
        (1, len(azimuths), len(tilts), 1), f"CH_RES_PV_{BUS}_35_180_1-10kW"
    )

    return xr.Dataset(
        {
            "specificPower": (("unit", "time", "azimuth", "tilt"), values),
            "name": (("unit", "azimuth", "tilt", "size_class"), names),
            "Wp": (("unit", "azimuth", "tilt", "size_class"), wp),
        },
        coords={
            "unit": [0],
            "time": pd.date_range("2016-01-01", periods=n_time, freq="h"),
            "azimuth": azimuths,
            "tilt": tilts,
            "size_class": [0],
        },
    )


def dataset_with_time(times: pd.DatetimeIndex, tz: str | None = "UTC") -> xr.Dataset:
    """A one-orientation dataset carrying the given time axis."""
    values = np.ones((1, len(times), 1, 1))
    dataset = xr.Dataset(
        {
            "specificPower": (("unit", "time", "azimuth", "tilt"), values),
            "Wp": (("unit", "azimuth", "tilt"), np.full((1, 1, 1), 1000.0)),
        },
        coords={"unit": [0], "time": times, "azimuth": [180], "tilt": [35]},
    )
    if tz is not None:
        dataset["time"].attrs["tz"] = tz
    return dataset


def one_orientation_dataset(
    wp: np.ndarray, series: np.ndarray, wp_dims: tuple
) -> xr.Dataset:
    """One unit at azimuth 180 and tilt 35, with the given capacity and series."""
    times = pd.date_range("2016-01-01", periods=len(series), freq="h")
    dataset = xr.Dataset(
        {
            "specificPower": (
                ("unit", "time", "azimuth", "tilt"),
                series.reshape(1, len(series), 1, 1),
            ),
            "Wp": (wp_dims, wp),
        },
        coords={"unit": [0], "time": times, "azimuth": [180], "tilt": [35]},
    )
    dataset["time"].attrs["tz"] = "UTC"
    return dataset


def flat_roof_without_data(tilt_3_installed: bool = True) -> xr.Dataset:
    """Tilt 0 installed with an all-NaN series, beside tilt 3 at 2.0.

    Rooftop's historic reference file has such a flat roof (unit 44, azimuth 180).
    """
    values = np.zeros((1, 6, 1, 2))
    values[0, :, 0, 0] = np.nan
    values[0, :, 0, 1] = 2.0
    names = np.full((1, 1, 2, 1), f"CH_RES_PV_{BUS}_35_180_1-10kW")
    wp = np.full((1, 1, 2, 1), 1000.0)
    if not tilt_3_installed:
        wp[0, 0, 1, 0] = 0.0
    return xr.Dataset(
        {
            "specificPower": (("unit", "time", "azimuth", "tilt"), values),
            "name": (("unit", "azimuth", "tilt", "size_class"), names),
            "Wp": (("unit", "azimuth", "tilt", "size_class"), wp),
        },
        coords={
            "unit": [0],
            "time": pd.date_range("2016-01-01", periods=6, freq="h"),
            "azimuth": [180],
            "tilt": [0, 3],
            "size_class": [0],
        },
    )


HOURS = 48


def write_historic(path: Path) -> None:
    """Write a reference of one unit at `BUS`: azimuth 180, tilts 0 and 35,
    both installed, every hour 1.0."""
    times = pd.date_range("2016-01-01", periods=HOURS, freq="h")
    tilts = [0, 35]
    dataset = xr.Dataset(
        {
            "specificPower": (
                ("unit", "time", "azimuth", "tilt"),
                np.ones((1, HOURS, 1, len(tilts))),
            ),
            "Wp": (
                ("unit", "azimuth", "tilt", "size_class"),
                np.full((1, 1, len(tilts), 1), 1000.0),
            ),
            "name": (
                ("unit", "azimuth", "tilt", "size_class"),
                np.full((1, 1, len(tilts), 1), f"CH_RES_PV_{BUS}_35_180_1-10kW"),
            ),
        },
        coords={
            "unit": [0], "time": times, "azimuth": [180], "tilt": tilts,
            "size_class": [0],
        },
    )
    dataset["time"].attrs["tz"] = "UTC"
    dataset.to_netcdf(path)


def write_climate_year(path: Path, values: dict[str, float]) -> None:
    """Write a climate year of block centres, each variable constant at its value."""
    times = pd.date_range("2016-01-01 01:30", periods=HOURS // 3, freq="3h")
    xr.Dataset(
        {name: ("time", np.full(len(times), value)) for name, value in values.items()},
        coords={"time": times},
    ).to_netcdf(path)


def write_pair(tmp_path: Path) -> tuple[Path, Path]:
    """Write `write_historic`'s reference, and a climate year carrying tilt 3
    at 3.0 and tilt 35 at 2.0."""
    historic, climate_year = tmp_path / "h.nc", tmp_path / "t.nc"
    write_historic(historic)
    write_climate_year(climate_year, {"tilt-3_S": 3.0, "tilt-35_S": 2.0})
    return historic, climate_year


def historic_frame(step_03: ModuleType, reference: Path) -> pd.DataFrame:
    """Unit 0's historic frame, as the parent builds it for a worker."""
    with ROOFTOP.read_historic_reference(str(reference)) as ds:
        return step_03._get_historic_hours_by_bus(ds, {"bus": 0})["bus"]


def two_block_historic(column: str) -> pd.DataFrame:
    """48 hours, zero except the 01:30 block (1, 2, 3; mean 2) and the 04:30
    block (4, 4, 10; mean 6)."""
    index = pd.date_range("2016-01-01 00:00", periods=48, freq="h", name="timestamp")
    values = np.zeros(48)
    values[0:3] = [1.0, 2.0, 3.0]
    values[3:6] = [4.0, 4.0, 10.0]
    return pd.DataFrame({column: values}, index=index)


def scenario_year_config(tmp_path: Path, historic: Path, **settings):
    """A config reading `historic`, with its 2030 climate-year folder created."""
    config = step_03_config(
        **{"output_root": str(tmp_path), "historic_reference_path": str(historic),
           "n_workers": 1, **settings}
    )
    climate_year_dir = Path(config.get_climate_year_dir("RCP26", 2030))
    climate_year_dir.mkdir(parents=True)
    return config, climate_year_dir


class TestGetHistoricReferenceHours:
    """The axis is read from the file and checked to be one sorted hourly year."""

    def test_an_axis_that_does_not_start_at_midnight_is_used_as_written(
        self, step_03: ModuleType
    ) -> None:
        """The time axis is the file's own, wherever it starts."""
        # Arrange
        times = pd.date_range("2016-03-01 03:00", periods=6, freq="h")
        sut = step_03._get_historic_reference_hours

        # Act
        result = sut(dataset_with_time(times))

        # Assert
        assert result[0] == pd.Timestamp("2016-03-01 03:00")
        assert result.name == "timestamp"

    def test_each_bus_frame_carries_the_files_time_axis(
        self, step_03: ModuleType
    ) -> None:
        # Arrange
        ds = dataset_with_time(pd.date_range("2016-06-01 09:00", periods=3, freq="h"))
        expected = pd.DatetimeIndex(
            ["2016-06-01 09:00", "2016-06-01 10:00", "2016-06-01 11:00"],
            name="timestamp",
        )
        sut = step_03._get_historic_hours_by_bus

        # Act
        result = sut(ds, {"Bus_A": 0, "Bus_B": 0})

        # Assert
        assert list(result) == ["Bus_A", "Bus_B"]
        for frame in result.values():
            pd.testing.assert_index_equal(frame.index, expected)

    @pytest.mark.parametrize(
        ("times", "tz", "message"),
        [
            (
                ["2016-01-01 00:00", "2016-01-01 01:00", "2016-01-01 03:00"], "UTC",
                "The historic time axis is not hourly after 2016-01-01 01:00:00 "
                "(step 0 days 02:00:00)",
            ),
            (
                ["2016-01-01 00:00", "2016-01-01 02:00", "2016-01-01 01:00"], "UTC",
                "The historic time axis is not sorted: 2016-01-01 02:00:00 is "
                "followed by an earlier timestamp",
            ),
            (
                ["2016-01-01 00:00", "2016-01-01 00:00", "2016-01-01 01:00"], "UTC",
                "The historic time axis repeats 2016-01-01 00:00:00",
            ),
            (
                ["2016-01-01 00:00", "2016-01-01 01:00", "2016-01-01 02:00"],
                "Europe/Zurich",
                "The historic time axis is marked tz='Europe/Zurich', not 'UTC'. "
                "The values are used naive, so another zone would shift every "
                "matching key by a fixed offset.",
            ),
            (
                ["2017-01-01 00:00", "2017-01-01 01:00", "2017-01-01 02:00"], "UTC",
                "The historic time axis is 2017, not REFERENCE_YEAR 2016, which "
                "the climate years are dated in",
            ),
            (
                ["2016-12-31 22:00", "2016-12-31 23:00", "2017-01-01 00:00"], "UTC",
                "The historic time axis spans several years: [2016, 2017]",
            ),
        ],
        ids=["gap", "unsorted", "repeats", "non-UTC", "other year", "two years"],
    )
    def test_an_invalid_time_axis_is_refused(
        self, step_03: ModuleType, times: list[str], tz: str, message: str
    ) -> None:
        """Every matching key is built from the axis, so a wrong one is refused."""
        # Arrange
        dataset = dataset_with_time(pd.DatetimeIndex(times), tz=tz)
        sut = step_03._get_historic_reference_hours

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut(dataset)


class TestGetUnitsByBus:
    def test_units_without_a_parseable_name_are_skipped_and_counted(
        self, step_03: ModuleType, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Skipping is allowed; skipping in silence is not."""
        # Arrange
        names = np.array(
            [
                [[["CH_RES_PV_CH_Aathal_220_0_0_1-10kW"]]],
                [[["XX_YY_ZZ_Bus_35_180_1-10kW"]]],
                [[["CH_RES_PV_short"]]],
            ]
        )
        ds = xr.Dataset({"name": (("unit", "azimuth", "tilt", "size_class"), names)})
        sut = step_03._get_units_by_bus

        # Act
        with caplog.at_level("WARNING"):
            result = sut(ds, ROOFTOP)

        # Assert
        assert result == {"CH_Aathal_220": [0]}
        assert "2 of 3 units carry no parseable CH_RES_PV_ name and were skipped" in (
            caplog.text
        )

    def test_a_shared_bus_stops_the_scenario_year_naming_its_units(
        self, step_03: ModuleType, tmp_path: Path, historic_dataset: xr.Dataset
    ) -> None:
        """Combining units is undecided, so it is refused, not half-done."""
        # Arrange
        historic = tmp_path / "h.nc"
        historic_dataset.to_netcdf(historic)
        sharing = dataclasses.replace(
            ROOFTOP, get_unit_buses=lambda ds: {0: "Bus_A", 1: "Bus_B", 2: "Bus_A"}
        )
        config, _ = scenario_year_config(tmp_path, historic, technology=sharing)
        message = (
            "1 bus(es) carry several historic units, which this step "
            "cannot combine yet: {'Bus_A': [0, 2]}"
        )

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            step_03._downscale_scenario_year(config, "RCP26", 2030)


class TestGetHistoricHoursOfUnit:
    def test_tilt_zero_keeps_its_own_column(
        self, step_03: ModuleType, historic_dataset: xr.Dataset
    ) -> None:
        """Tilt 0 and tilt 3 are both installed, so both keep their own values."""
        # Arrange
        sut = step_03._get_historic_hours_of_unit

        # Act
        result = sut(historic_dataset, 0, step_03._get_historic_reference_hours(historic_dataset))

        # Assert
        assert result["tilt-0_S"].tolist() == [1.0] * 6
        assert result["tilt-3_S"].tolist() == [2.0] * 6

    def test_two_orientations_named_alike_are_refused(
        self, step_03: ModuleType
    ) -> None:
        """Tilts 35 and 35.5 are both named tilt-35_S; one would overwrite the other."""
        # Arrange
        ds = xr.Dataset(
            {
                "specificPower": (
                    ("unit", "time", "azimuth", "tilt"), np.ones((1, 3, 1, 2))
                ),
                "Wp": (("unit", "azimuth", "tilt"), np.full((1, 1, 2), 1000.0)),
            },
            coords={
                "unit": [0],
                "time": pd.date_range("2016-01-01", periods=3, freq="h"),
                "azimuth": [180],
                "tilt": [35, 35.5],
            },
        )
        ds["time"].attrs["tz"] = "UTC"
        message = (
            "Duplicate column tilt-35_S for unit 0: two (azimuth, tilt) "
            "combinations resolved to one name"
        )
        sut = step_03._get_historic_hours_of_unit

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut(ds, 0, step_03._get_historic_reference_hours(ds))


class TestInstalledIsReadFromCapacity:
    """`Wp`, not the series, decides which orientations exist.

    `np.nan == 0` is False, so a zero test on the series would let an all-NaN
    series of an uninstalled orientation through to the all-NaN raise.
    """

    @pytest.mark.parametrize("series", [0.0, np.nan], ids=["zero series", "all-NaN series"])
    def test_an_orientation_without_capacity_has_no_column(
        self, step_03: ModuleType, historic_dataset: xr.Dataset, series: float
    ) -> None:
        """Tilt 8 carries `Wp == 0`, so it has no column whatever its series."""
        # Arrange
        historic_dataset["specificPower"][0, :, 0, 2] = series
        sut = step_03._get_historic_hours_of_unit

        # Act
        result = sut(historic_dataset, 0, step_03._get_historic_reference_hours(historic_dataset))

        # Assert
        assert result.columns.tolist() == ["tilt-0_S", "tilt-3_S"]

    def test_capacity_without_a_size_class_axis_is_read_the_same_way(
        self, step_03: ModuleType
    ) -> None:
        """The agri and open-field references carry `Wp` without `size_class`."""
        # Arrange
        ds = one_orientation_dataset(
            wp=np.full((1, 1, 1), 1000.0),
            series=np.arange(6, dtype=float),
            wp_dims=("unit", "azimuth", "tilt"),
        )
        sut = step_03._get_historic_hours_of_unit

        # Act
        result = sut(ds, 0, step_03._get_historic_reference_hours(ds))

        # Assert
        assert result["tilt-35_S"].tolist() == [0.0, 1.0, 2.0, 3.0, 4.0, 5.0]


class TestZeroHistoricBlocks:
    """A zero shape cannot be rescaled to a positive mean by any finite factor."""

    COLUMN = "tilt-35_S"

    def historic_frame(self) -> pd.DataFrame:
        """Two candidate blocks sharing one month/hour/minute pool.

        48 hourly values over two days, all zero except 01 January's second
        day, whose first three hours are 1, 2, 3 — a block mean of 2. Both
        days therefore offer a 01:30 candidate: one all-zero, one usable.
        """
        index = pd.date_range("2016-01-01 00:00", periods=48, freq="h")
        index.name = "timestamp"
        frame = pd.DataFrame({self.COLUMN: np.zeros(48)}, index=index)
        frame.iloc[24:27, 0] = [1.0, 2.0, 3.0]
        return frame

    def climate_year_frame(self, target: float) -> pd.DataFrame:
        """One climate-year block at 01:30, matching both candidates' pool."""
        index = pd.DatetimeIndex([pd.Timestamp("2016-01-01 01:30")])
        index.name = "timestamp"
        return pd.DataFrame({self.COLUMN: [target]}, index=index)

    def test_a_positive_target_skips_the_zero_candidate(
        self, step_03: ModuleType
    ) -> None:
        """The zero candidate is numerically closer, and still not chosen.

        Target 0.5 sits 0.5 from the zero block and 1.5 from the block whose
        mean is 2. The usable block gives a factor of 0.5 / 2 = 0.25, so 1, 2, 3
        becomes 0.25, 0.5, 0.75, with a mean of exactly the 0.5 target.
        """
        # Arrange
        sut = step_03._reconstruct_hourly_profiles

        # Act
        result = sut(self.historic_frame(), self.climate_year_frame(0.5), [self.COLUMN])

        # Assert
        assert result.profiles[self.COLUMN].tolist() == [0.25, 0.5, 0.75]
        assert result.profiles[self.COLUMN].mean() == pytest.approx(0.5)

    def test_a_zero_target_keeps_its_zero_block(self, step_03: ModuleType) -> None:
        """A zero target with a zero shape is valid and reconstructs as zeros."""
        # Arrange
        sut = step_03._reconstruct_hourly_profiles

        # Act
        result = sut(self.historic_frame(), self.climate_year_frame(0.0), [self.COLUMN])

        # Assert
        assert result.profiles[self.COLUMN].tolist() == [0.0, 0.0, 0.0]

    def test_a_positive_target_with_only_zero_candidates_is_spread_evenly(
        self, step_03: ModuleType
    ) -> None:
        """Nothing in the pool has a shape, so the block is flat at its target.

        Flat keeps the block mean -- the energy -- equal to the target and
        assumes only the within-block shape.
        """
        # Arrange
        index = pd.date_range("2016-01-01 00:00", periods=24, freq="h")
        index.name = "timestamp"
        all_zero = pd.DataFrame({self.COLUMN: np.zeros(24)}, index=index)
        sut = step_03._reconstruct_hourly_profiles

        # Act
        result = sut(all_zero, self.climate_year_frame(0.5), [self.COLUMN])

        # Assert
        assert result.profiles[self.COLUMN].tolist() == [0.5, 0.5, 0.5]
        assert result.flat_blocks == {self.COLUMN: (1, 1.0)}

    def test_shaped_and_shapeless_blocks_are_reconstructed_side_by_side(
        self, step_03: ModuleType
    ) -> None:
        """Only the shapeless block is flattened, and its share is reported.

        01:30 has a usable candidate (1, 2, 3 on the second day), so target 0.5
        rescales it to 0.25, 0.5, 0.75. 04:30 is dark on both days, so target
        0.3 becomes 0.3 three times. Its share of the column's positive target
        energy is 0.3 / (0.5 + 0.3) = 0.375, written out by hand.
        """
        # Arrange
        index = pd.DatetimeIndex(
            [pd.Timestamp("2016-01-01 01:30"), pd.Timestamp("2016-01-01 04:30")],
            name="timestamp",
        )
        climate_year = pd.DataFrame({self.COLUMN: [0.5, 0.3]}, index=index)
        sut = step_03._reconstruct_hourly_profiles

        # Act
        result = sut(self.historic_frame(), climate_year, [self.COLUMN])

        # Assert
        assert result.profiles[self.COLUMN].tolist() == pytest.approx(
            [0.25, 0.5, 0.75, 0.3, 0.3, 0.3]
        )
        assert result.flat_blocks == {self.COLUMN: (1, pytest.approx(0.375))}

    def test_nothing_is_reported_when_every_block_has_a_shape(
        self, step_03: ModuleType
    ) -> None:
        # Arrange
        sut = step_03._reconstruct_hourly_profiles

        # Act
        result = sut(self.historic_frame(), self.climate_year_frame(0.5), [self.COLUMN])

        # Assert
        assert result.flat_blocks == {}

    @pytest.mark.parametrize("target", [np.nan, np.inf], ids=["NaN", "infinite"])
    def test_a_non_finite_target_raises(
        self, step_03: ModuleType, target: float
    ) -> None:
        """A non-finite target raises, rather than becoming three zeros."""
        # Arrange
        sut = step_03._reconstruct_hourly_profiles

        # Act & Assert
        with pytest.raises(ValueError):
            sut(self.historic_frame(), self.climate_year_frame(target), [self.COLUMN])


class TestMissingHistoricData:
    """Missing data must not become a legitimate-looking zero."""

    def test_a_series_with_no_data_reads_its_nearest_installed_tilt(
        self, step_03: ModuleType
    ) -> None:
        """A flat roof without data reads its tilt 3, under its own column."""
        # Arrange
        ds = flat_roof_without_data()
        sut = step_03._get_historic_hours_of_unit

        # Act
        result = sut(ds, 0, step_03._get_historic_reference_hours(ds))

        # Assert
        assert result["tilt-0_S"].tolist() == [2.0] * 6
        assert result["tilt-3_S"].tolist() == [2.0] * 6

    def test_the_parent_logs_what_it_is_read_as(
        self, step_03: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The workers fill their own unit and cannot log reliably."""
        # Arrange: no climate year for the bus, so the step stops after mapping
        historic = tmp_path / "h.nc"
        flat_roof_without_data().to_netcdf(historic)
        config, climate_year_dir = scenario_year_config(tmp_path, historic)
        message = (
            f"1 installed bus(es) have no climate-year file in "
            f"{climate_year_dir}: ['{BUS}']"
        )

        # Act
        with caplog.at_level("WARNING"), pytest.raises(
            ValueError, match=re.escape(message)
        ):
            step_03._downscale_scenario_year(config, "RCP26", 2030)

        # Assert
        assert (
            f"{BUS} tilt 0 azimuth 180 (1 kWp) has no historic reference data; "
            "read as tilt 3 at the same bus and azimuth"
        ) in caplog.text

    @pytest.mark.parametrize(
        ("make_dataset", "column"),
        [
            (
                lambda: one_orientation_dataset(
                    wp=np.full((1, 1, 1, 1), 1000.0),
                    series=np.full(6, np.nan),
                    wp_dims=("unit", "azimuth", "tilt", "size_class"),
                ),
                "tilt-35_S",
            ),
            (lambda: flat_roof_without_data(tilt_3_installed=False), "tilt-0_S"),
        ],
        ids=["no other tilt", "other tilt not installed"],
    )
    def test_a_series_with_no_data_and_no_tilt_to_read_raises(
        self, step_03: ModuleType, make_dataset: Callable[[], xr.Dataset], column: str
    ) -> None:
        """An installed orientation with no data is not a year of zero
        generation. An uninstalled tilt is not read instead: its series need
        not be anything."""
        # Arrange
        ds = make_dataset()
        message = (
            f"{column} for unit 0 has no data at all (6 of 6 hours are NaN). "
            f"Excluding it requires a policy that removes its capacity from the "
            f"gens table, the profiles and the validation alike."
        )
        sut = step_03._get_historic_hours_of_unit

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut(ds, 0, step_03._get_historic_reference_hours(ds))

    def test_a_block_missing_an_hour_is_not_a_candidate(
        self, step_03: ModuleType, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A three-hour block needs three finite hours, and one without is reported.

        Day 1's 01:30 block is 3, 3, NaN: summed without its missing hour, its
        mean of 2 would match the target exactly. It is dropped, so day 2's
        block 1, 3, 5 (mean 3) is rescaled by 2 / 3.
        """
        # Arrange
        column = "tilt-35_S"
        index = pd.date_range("2016-01-01 00:00", periods=48, freq="h", name="timestamp")
        values = np.zeros(48)
        values[0:3] = [3.0, 3.0, np.nan]
        values[24:27] = [1.0, 3.0, 5.0]
        historic = pd.DataFrame({column: values}, index=index)
        climate_year = pd.DataFrame(
            {column: [2.0]},
            index=pd.DatetimeIndex(["2016-01-01 01:30"], name="timestamp"),
        )
        sut = step_03._reconstruct_hourly_profiles

        # Act
        with caplog.at_level("WARNING"):
            result = sut(historic, climate_year, [column])

        # Assert
        assert result.profiles[column].tolist() == pytest.approx([2 / 3, 2.0, 10 / 3])
        assert "tilt-35_S: dropping 1 of 16 three-hour blocks with missing hours" in (
            caplog.text
        )


class TestFailureReporting:
    """A scenario-year that failed must not be reported as a success."""

    def test_run_processes_every_scenario_year(
        self, step_03: ModuleType, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Arrange
        processed = []
        monkeypatch.setattr(
            step_03, "_downscale_scenario_year",
            lambda config, scenario, year: processed.append((scenario, year)),
        )

        # Act
        step_03.run(step_03_config(climate_scenarios=["RCP26"], target_years=[2030, 2040]))

        # Assert
        assert processed == [("RCP26", 2030), ("RCP26", 2040)]

    def test_a_failed_scenario_year_stops_the_run(
        self, step_03: ModuleType, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The first failure propagates unchanged, and no later year starts."""
        # Arrange
        error = RuntimeError("any synthetic failure")
        processed = []

        def fail_on_2030(config: object, scenario: str, year: int) -> None:
            processed.append((scenario, year))
            if year == 2030:
                raise error

        monkeypatch.setattr(step_03, "_downscale_scenario_year", fail_on_2030)

        # Act
        with pytest.raises(RuntimeError) as raised:
            step_03.run(step_03_config(climate_scenarios=["RCP26"], target_years=[2030, 2040]))

        # Assert
        assert raised.value is error
        assert processed == [("RCP26", 2030)]


def absent_path(tmp_path: Path, historic_dataset: xr.Dataset) -> Path:
    """A reference path with nothing there."""
    return tmp_path / "absent"


def folder_of_two_files(tmp_path: Path, historic_dataset: xr.Dataset) -> Path:
    """A historic reference folder holding two .nc files, so neither is the reference."""
    folder = tmp_path / "references"
    folder.mkdir()
    historic_dataset.to_netcdf(folder / "a.nc")
    historic_dataset.to_netcdf(folder / "b.nc")
    return folder


def file_without_specific_power(tmp_path: Path, historic_dataset: xr.Dataset) -> Path:
    """A historic reference file missing a variable rooftop reads."""
    historic = tmp_path / "no_power.nc"
    historic_dataset.drop_vars("specificPower").to_netcdf(historic)
    return historic


class TestMissingInputsRaise:
    """A missing input raises, rather than returning 0 as if finished instantly."""

    @pytest.mark.parametrize(
        ("make_reference", "error"),
        [
            (absent_path, FileNotFoundError),
            (folder_of_two_files, ValueError),
            (file_without_specific_power, ValueError),
        ],
        ids=["absent path", "folder of two files", "missing specificPower"],
    )
    def test_an_unusable_reference_stops_the_scenario_year(
        self,
        step_03: ModuleType,
        tmp_path: Path,
        historic_dataset: xr.Dataset,
        make_reference: Callable[[Path, xr.Dataset], Path],
        error: type[Exception],
    ) -> None:
        """The reference rules are `locate_historic_reference`'s and
        `check_historic_reference_contract`'s; this is that step 03 applies them."""
        # Arrange
        reference = make_reference(tmp_path, historic_dataset)
        config = step_03_config(output_root=str(tmp_path), historic_reference_path=str(reference))
        sut = step_03._downscale_scenario_year

        # Act & Assert
        with pytest.raises(error):
            sut(config, "RCP26", 2030)

    def test_a_missing_climate_year_directory_raises(
        self, step_03: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """Step 02 not having run is a failure, not an empty result."""
        # Arrange: a reference that passes, so only the climate year is missing
        monkeypatch.setattr(step_03, "check_historic_reference_contract", lambda *a: None)
        config = step_03_config(output_root=str(tmp_path))
        climate_year_dir = (
            tmp_path / "02_filter_and_scale" / "rooftop" / "2016_flat_ew_optimized"
            / "RCP26" / "climate_year_2030"
        )
        message = (
            f"Climate-year directory not found: {climate_year_dir}. "
            "Step 02 must produce it before step 03 runs."
        )
        sut = step_03._downscale_scenario_year

        # Act & Assert
        with pytest.raises(FileNotFoundError, match=re.escape(message)):
            sut(config, "RCP26", 2030)


class TestStep03Config:
    """The step's folders come from its config, under its output root."""

    @pytest.mark.parametrize(
        (
            "technology", "reference_name", "scenario", "year", "run",
            "expected_climate_year", "expected_artificial",
        ),
        [
            (
                "rooftop", None, "RCP26", 2030, ("rooftop", "2016_flat_ew_optimized"),
                "climate_year_2030", "artificial_2030",
            ),
            (
                "agri", "agri_scenario2.nc", "RCP45", 2050, ("agri", "agri_scenario2"),
                "climate_year_2050", "artificial_2050",
            ),
            (
                "rooftop", "rooftop_2017.nc", "RCP85", 2050, ("rooftop", "rooftop_2017"),
                "climate_year_2050", "artificial_2050",
            ),
        ],
        ids=["rooftop default", "agri declared file", "rooftop declared file"],
    )
    def test_the_per_year_directories_are_composed_the_documented_way(
        self,
        step_03: ModuleType,
        tmp_path: Path,
        technology: str,
        reference_name: str | None,
        scenario: str,
        year: int,
        run: tuple[str, str],
        expected_climate_year: str,
        expected_artificial: str,
    ) -> None:
        """The technology and its historic reference file, the default or a declared one,
        name the run folder under each stage folder; step 04 reads the
        artificial one."""
        # Arrange
        historic_reference_path = None
        if reference_name is not None:
            historic_reference_path = tmp_path / reference_name
            historic_reference_path.touch()
        sut = step_03_config(
            output_root=str(tmp_path),
            historic_reference_path=None if historic_reference_path is None else str(historic_reference_path),
            technology=technologies.TECHNOLOGIES[technology],
        )

        # Act
        climate_year = sut.get_climate_year_dir(scenario, year)
        artificial = sut.get_hourly_profiles_dir(scenario, year)

        # Assert
        assert climate_year == str(
            tmp_path / "02_filter_and_scale" / Path(*run) / scenario / expected_climate_year
        )
        assert artificial == str(
            tmp_path / "03_temporal_downscaling" / Path(*run) / scenario
            / expected_artificial
        )


class TestUnpairedOrientationsAreReportedNotDropped:
    """An installed orientation with no climate series is named, not lost.

    Skipped, the orientation would vanish from this step's output and resurface
    as a missing column in step 04. With flat roofs read from climate tilt 3
    every rooftop orientation has a series, so one without is a defect and
    stops the scenario-year. The climate year here deliberately carries no
    tilt 3, so the flat roof has nothing to read.
    """

    def test_the_worker_returns_the_orientation_it_could_not_pair(
        self, step_03: ModuleType, tmp_path: Path
    ) -> None:
        # Arrange
        historic, climate_year, out = tmp_path / "h.nc", tmp_path / "t.nc", tmp_path / "out"
        out.mkdir()
        write_historic(historic)
        write_climate_year(climate_year, {"tilt-35_S": 2.0})
        sut = step_03._downscale_bus

        # Act
        result = sut(
            BUS, historic_frame(step_03, historic), str(climate_year), str(out),
            ROOFTOP.get_climate_weights(None),
        )

        # Assert
        assert result.unpaired == ["tilt-0_S"]

    def test_the_paired_orientation_is_still_downscaled(
        self, step_03: ModuleType, tmp_path: Path
    ) -> None:
        """Reporting the unpaired one must not cost the paired one anything."""
        # Arrange
        historic, climate_year, out = tmp_path / "h.nc", tmp_path / "t.nc", tmp_path / "out"
        out.mkdir()
        write_historic(historic)
        write_climate_year(climate_year, {"tilt-35_S": 2.0})
        sut = step_03._downscale_bus

        # Act
        sut(BUS, historic_frame(step_03, historic), str(climate_year), str(out),
            ROOFTOP.get_climate_weights(None))

        # Assert
        with xr.open_dataset(out / f"{BUS}.nc") as written:
            assert list(written.data_vars) == ["tilt-35_S"]
            assert float(written["tilt-35_S"].mean()) == pytest.approx(2.0)

    def test_an_unpaired_orientation_stops_the_scenario_year(
        self, step_03: ModuleType, tmp_path: Path
    ) -> None:
        """Raised in the parent, from the worker's return value, naming it.

        A spawned pool worker does not inherit the framework's log handlers,
        which is why the count travels back rather than being logged there.
        """
        # Arrange
        historic = tmp_path / "h.nc"
        write_historic(historic)
        config, climate_year_dir = scenario_year_config(tmp_path, historic)
        write_climate_year(climate_year_dir / f"{BUS}.nc", {"tilt-35_S": 2.0})
        message = (
            "1 installed orientation(s) at 1 of 1 buses have no climate "
            "series to be downscaled from, for RCP26 - 2030: tilt-0_S x1"
        )
        sut = step_03._downscale_scenario_year

        # Act & Assert
        with pytest.raises(RuntimeError, match=re.escape(message)):
            sut(config, "RCP26", 2030)


class TestAFlatRoofIsDownscaledFromTheNearestClimateTilt:
    """Tilt 0 reads climate tilt 3, and keeps its own shape and name.

    The substitution is on the climate side only. The historic tilt-0 series
    supplies the within-block shape, and the result is written as `tilt-0_*`,
    so step 04 still matches tilt 0 exactly.
    """

    def test_the_flat_roof_takes_its_own_shape_and_the_tilt_3_target(
        self, step_03: ModuleType
    ) -> None:
        """Historic tilt 0 is 1, 2, 3; climate tilt 3 asks for a mean of 4.

        The factor is 4 / 2 = 2, so the flat roof becomes 2, 4, 6 -- its own
        1:2:3 shape at tilt 3's level. Written out by hand.
        """
        # Arrange
        index = pd.date_range("2016-01-01 00:00", periods=3, freq="h", name="timestamp")
        historic = pd.DataFrame({"tilt-0_S": [1.0, 2.0, 3.0]}, index=index)
        climate_year = pd.DataFrame(
            {"tilt-3_S": [4.0]},
            index=pd.DatetimeIndex([pd.Timestamp("2016-01-01 01:30")], name="timestamp"),
        )
        column_weights = {"tilt-0_S": ROOFTOP.get_climate_weights(None)("tilt-0_S", "Bus")}
        sut = step_03._reconstruct_hourly_profiles

        # Act
        result = sut(historic, step_03._get_weighted_climate_series(climate_year, column_weights), ["tilt-0_S"])

        # Assert
        assert list(result.profiles.columns) == ["tilt-0_S"]
        assert result.profiles["tilt-0_S"].tolist() == [2.0, 4.0, 6.0]

    def test_the_worker_writes_tilt_0_and_reports_the_substitution(
        self, step_03: ModuleType, tmp_path: Path
    ) -> None:
        # Arrange
        historic, climate_year = write_pair(tmp_path)
        out = tmp_path / "out"
        out.mkdir()
        sut = step_03._downscale_bus

        # Act
        result = sut(
            BUS, historic_frame(step_03, historic), str(climate_year), str(out),
            ROOFTOP.get_climate_weights(None),
        )

        # Assert
        assert result.unpaired == []
        assert result.substituted == {"tilt-0_S": "tilt-3_S"}
        with xr.open_dataset(out / f"{BUS}.nc") as written:
            assert sorted(written.data_vars) == ["tilt-0_S", "tilt-35_S"]
            assert float(written["tilt-0_S"].mean()) == pytest.approx(3.0)

    def test_a_climate_year_without_a_time_coordinate_is_refused(
        self, step_03: ModuleType, tmp_path: Path
    ) -> None:
        """Step 02 writes 'time'; no other datetime column is guessed at."""
        # Arrange
        historic, climate_year = write_pair(tmp_path)
        renamed = tmp_path / "renamed.nc"
        with xr.open_dataset(climate_year) as ds:
            ds.load().rename(time="date").to_netcdf(renamed)
        message = f"{renamed} has no 'time' coordinate; found ['date']"
        sut = step_03._downscale_bus

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut(
                BUS, historic_frame(step_03, historic), str(renamed), str(tmp_path),
                ROOFTOP.get_climate_weights(None),
            )

    def test_an_installed_substation_without_a_climate_year_is_refused(
        self, step_03: ModuleType, tmp_path: Path
    ) -> None:
        """Dropped, it would be missing from the output of a successful run."""
        # Arrange
        historic, climate_year = write_pair(tmp_path)
        config, climate_year_dir = scenario_year_config(tmp_path, historic)
        climate_year.rename(climate_year_dir / "Other_Bus_220.nc")
        message = (
            f"1 installed bus(es) have no climate-year file in "
            f"{climate_year_dir}: ['{BUS}']"
        )
        sut = step_03._downscale_scenario_year

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut(config, "RCP26", 2030)

    @pytest.mark.parametrize("n_workers", [1, 2], ids=["in process", "worker pool"])
    def test_a_worker_failure_stops_the_scenario_year_with_its_traceback(
        self, step_03: ModuleType, tmp_path: Path, n_workers: int
    ) -> None:
        """Raised, not turned into a message: the worker's error is chained."""
        # Arrange
        historic, climate_year = write_pair(tmp_path)
        config, climate_year_dir = scenario_year_config(
            tmp_path, historic, n_workers=n_workers
        )
        broken = climate_year_dir / f"{BUS}.nc"
        with xr.open_dataset(climate_year) as ds:
            ds.load().rename(time="date").to_netcdf(broken)
        sut = step_03._downscale_scenario_year

        # Act
        failure = f"{BUS} failed for RCP26 - 2030"
        with pytest.raises(RuntimeError, match=re.escape(failure)) as raised:
            sut(config, "RCP26", 2030)

        # Assert
        cause = raised.value.__cause__
        assert isinstance(cause, ValueError)
        assert str(cause) == f"{broken} has no 'time' coordinate; found ['date']"
        traceback = "".join(format_exception(type(cause), cause, cause.__traceback__))
        assert "_downscale_bus" in traceback

    def test_a_location_with_nothing_installed_is_refused(
        self, step_03: ModuleType, tmp_path: Path
    ) -> None:
        """No column at all would otherwise write no file and report nothing."""
        # Arrange
        _, climate_year = write_pair(tmp_path)
        empty = pd.DataFrame(index=pd.date_range("2016-01-01", periods=3, freq="h"))
        message = f"{BUS} has no installed orientation to downscale"
        sut = step_03._downscale_bus

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut(BUS, empty, str(climate_year), str(tmp_path), ROOFTOP.get_climate_weights(None))

    def test_the_parent_logs_the_substitution_with_its_extent(
        self, step_03: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """An approximation every flat roof carries, so every run says so."""
        # Arrange
        historic, climate_year = write_pair(tmp_path)
        config, climate_year_dir = scenario_year_config(tmp_path, historic)
        climate_year.rename(climate_year_dir / f"{BUS}.nc")
        sut = step_03._downscale_scenario_year

        # Act
        with caplog.at_level("WARNING"):
            sut(config, "RCP26", 2030)

        # Assert
        assert "downscaled from a climate series other than their own" in caplog.text
        assert "tilt-0_S from tilt-3_S x1" in caplog.text


class TestTheClimateSeriesComesFromTheTechnologysWeights:
    """A historic column's target is whatever its technology's weights sum.

    Rooftop's weights are all one variable at weight 1; a sum of two is what
    a bifacial device will need, and must not need new code here.
    """

    @staticmethod
    def climate_year() -> pd.DataFrame:
        return pd.DataFrame(
            {
                "tilt-90_E": np.array([2.0, 4.0], dtype=np.float32),
                "tilt-90_W": np.array([1.0, 3.0], dtype=np.float32),
            },
            index=pd.DatetimeIndex(
                ["2016-01-01 01:30", "2016-01-01 04:30"], name="timestamp"
            ),
        )

    def test_two_variables_are_their_weighted_sum(
        self, step_03: ModuleType
    ) -> None:
        # Arrange
        column_weights = {"tilt-90_T2": {"tilt-90_E": 1.0, "tilt-90_W": 0.85}}

        # Act
        result = step_03._get_weighted_climate_series(self.climate_year(), column_weights)

        # Assert: 2 + 0.85 * 1 and 4 + 0.85 * 3, by hand
        assert list(result.columns) == ["tilt-90_T2"]
        assert result["tilt-90_T2"].tolist() == pytest.approx([2.85, 6.55])

    def test_one_variable_at_weight_one_is_that_variable_exactly(
        self, step_03: ModuleType
    ) -> None:
        """Every rooftop column: the output must not move by a single bit."""
        # Arrange
        climate_year = self.climate_year()
        column_weights = {"tilt-90_E": {"tilt-90_E": 1.0}}

        # Act
        result = step_03._get_weighted_climate_series(climate_year, column_weights)

        # Assert
        assert result["tilt-90_E"].dtype == np.float32
        assert np.array_equal(result["tilt-90_E"].values, climate_year["tilt-90_E"].values)
        assert result.index.equals(climate_year.index)

    def test_the_worker_downscales_a_column_from_its_weights(
        self, step_03: ModuleType, tmp_path: Path
    ) -> None:
        """tilt-35_S is read as tilt-35_S + 0.5 * tilt-3_S = 2 + 1.5, and keeps its name."""
        # Arrange
        historic, climate_year = write_pair(tmp_path)
        out = tmp_path / "out"
        out.mkdir()
        weights_of = lambda column, bus: (  # noqa: E731
            {"tilt-35_S": 1.0, "tilt-3_S": 0.5}
            if column == "tilt-35_S"
            else ROOFTOP.get_climate_weights(None)(column, bus)
        )

        # Act
        result = step_03._downscale_bus(
            BUS, historic_frame(step_03, historic), str(climate_year), str(out), weights_of,
        )

        # Assert
        assert result.unpaired == []
        assert result.substituted == {
            "tilt-0_S": "tilt-3_S",
            "tilt-35_S": "tilt-35_S + 0.5*tilt-3_S",
        }
        with xr.open_dataset(out / f"{BUS}.nc") as written:
            assert float(written["tilt-35_S"].mean()) == pytest.approx(3.5)

    def test_weights_missing_one_of_their_variables_are_unpaired(
        self, step_03: ModuleType, tmp_path: Path
    ) -> None:
        """Half a sum is not a target; the column is reported, not approximated."""
        # Arrange
        historic, climate_year = write_pair(tmp_path)
        out = tmp_path / "out"
        out.mkdir()
        weights_of = lambda column, bus: (  # noqa: E731
            {"tilt-35_S": 1.0, "tilt-90_W": 0.85}
            if column == "tilt-35_S"
            else ROOFTOP.get_climate_weights(None)(column, bus)
        )

        # Act
        result = step_03._downscale_bus(
            BUS, historic_frame(step_03, historic), str(climate_year), str(out), weights_of,
        )

        # Assert
        assert result.unpaired == ["tilt-35_S"]

    def test_the_parent_opens_the_reference_once(
        self, step_03: ModuleType, tmp_path: Path
    ) -> None:
        """The frames and the weights are read in the parent, from one open."""
        # Arrange
        opened = []
        historic, climate_year = write_pair(tmp_path)

        def read_historic_reference(path: str) -> xr.Dataset:
            opened.append(path)
            return ROOFTOP.read_historic_reference(path)

        config, climate_year_dir = scenario_year_config(
            tmp_path, historic,
            technology=dataclasses.replace(ROOFTOP, read_historic_reference=read_historic_reference),
        )
        climate_year.rename(climate_year_dir / f"{BUS}.nc")

        # Act
        step_03._downscale_scenario_year(config, "RCP26", 2030)

        # Assert
        assert opened == [str(historic)]

    def test_each_bus_is_downscaled_with_its_own_weights_from_the_reference(
        self, step_03: ModuleType, tmp_path: Path
    ) -> None:
        """A technology's mix may differ by bus and come from its reference.

        Bus_B's weight is the reference's `gain`, 0.5, so its constant target
        of 2.0 becomes 1.0 every hour; Bus_A's weight 1 keeps 2.0. One worker
        runs in this process, so the weights below need not pickle.
        """
        # Arrange
        times = pd.date_range("2016-01-01", periods=HOURS, freq="h")
        reference = tmp_path / "h.nc"
        dataset = xr.Dataset(
            {
                "specificPower": (
                    ("unit", "time", "azimuth", "tilt"), np.ones((2, HOURS, 1, 1))
                ),
                "Wp": (
                    ("unit", "azimuth", "tilt", "size_class"),
                    np.full((2, 1, 1, 1), 1000.0),
                ),
                "name": (
                    ("unit", "azimuth", "tilt", "size_class"),
                    np.array(
                        ["CH_RES_PV_Bus_A_35_180_1-10kW", "CH_RES_PV_Bus_B_35_180_1-10kW"]
                    ).reshape(2, 1, 1, 1),
                ),
                "gain": ((), 0.5),
            },
            coords={
                "unit": [0, 1], "time": times, "azimuth": [180], "tilt": [35],
                "size_class": [0],
            },
        )
        dataset["time"].attrs["tz"] = "UTC"
        dataset.to_netcdf(reference)

        def get_climate_weights(ds: xr.Dataset) -> Callable[[str, str], dict[str, float]]:
            gain = float(ds["gain"])
            return lambda column, bus: {column: 1.0 if bus == "Bus_A" else gain}

        config, climate_year_dir = scenario_year_config(
            tmp_path, reference,
            technology=dataclasses.replace(ROOFTOP, get_climate_weights=get_climate_weights),
        )
        for bus in ("Bus_A", "Bus_B"):
            write_climate_year(climate_year_dir / f"{bus}.nc", {"tilt-35_S": 2.0})

        # Act
        step_03._downscale_scenario_year(config, "RCP26", 2030)

        # Assert
        output_dir = Path(config.get_hourly_profiles_dir("RCP26", 2030))
        with xr.open_dataset(output_dir / "Bus_A.nc") as written:
            assert np.unique(written["tilt-35_S"].values).tolist() == [2.0]
        with xr.open_dataset(output_dir / "Bus_B.nc") as written:
            assert np.unique(written["tilt-35_S"].values).tolist() == [1.0]

    def test_the_parent_logs_the_blocks_it_spread_evenly(
        self, step_03: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A climate value at night has no historic shape anywhere in the pool.

        Tilt 35 south is lit from 06:00 to 18:00 and dark otherwise.
        """
        # Arrange
        historic = tmp_path / "h.nc"
        times = pd.date_range("2016-01-01", periods=HOURS, freq="h")
        light = ((times.hour >= 6) & (times.hour < 18)).astype(float)
        dataset = xr.Dataset(
            {
                "specificPower": (
                    ("unit", "time", "azimuth", "tilt"),
                    np.asarray(light).reshape(1, HOURS, 1, 1),
                ),
                "Wp": (("unit", "azimuth", "tilt", "size_class"), np.full((1, 1, 1, 1), 1000.0)),
                "name": (
                    ("unit", "azimuth", "tilt", "size_class"),
                    np.full((1, 1, 1, 1), f"CH_RES_PV_{BUS}_35_180_1-10kW"),
                ),
            },
            coords={"unit": [0], "time": times, "azimuth": [180], "tilt": [35], "size_class": [0]},
        )
        dataset["time"].attrs["tz"] = "UTC"
        dataset.to_netcdf(historic)
        config, climate_year_dir = scenario_year_config(tmp_path, historic)
        write_climate_year(climate_year_dir / f"{BUS}.nc", {"tilt-35_S": 0.5})
        sut = step_03._downscale_scenario_year

        # Act
        with caplog.at_level("WARNING"):
            sut(config, "RCP26", 2030)

        # Assert
        assert "spread evenly over their three hours" in caplog.text
        assert "tilt-35_S x" in caplog.text


class TestTheBlockRescaleFactorPreservesTheTargetMean:
    """Each block's mean equals its target, so step 02's annual correction
    passes through this step unchanged."""

    COLUMN = "tilt-35_S"
    CENTRES = ["2016-01-01 01:30", "2016-01-01 04:30",
               "2016-01-01 07:30", "2016-01-01 10:30"]
    TARGETS = [3.0, 7.5, 0.25, 12.0]

    def historic_frame(self, dtype: str) -> pd.DataFrame:
        """Three days of hourly values, none of them zero, none of them equal."""
        index = pd.date_range("2016-01-01 00:00", periods=72, freq="h")
        index.name = "timestamp"
        rng = np.random.default_rng(7)
        return pd.DataFrame(
            {self.COLUMN: (rng.random(72) * 10 + 1).astype(dtype)}, index=index
        )

    def climate_year_frame(self, dtype: str) -> pd.DataFrame:
        """Four block targets, deliberately spread over two orders of magnitude."""
        index = pd.DatetimeIndex([pd.Timestamp(c) for c in self.CENTRES])
        index.name = "timestamp"
        return pd.DataFrame(
            {self.COLUMN: np.array(self.TARGETS, dtype=dtype)}, index=index
        )

    @pytest.mark.parametrize("dtype", ["float32", "float64"])
    def test_every_reconstructed_block_has_its_target_mean(
        self, step_03: ModuleType, dtype: str
    ) -> None:
        """mean(artificial) == target_mean, for each block independently; the
        historic reference files are float32."""
        # Arrange
        sut = step_03._reconstruct_hourly_profiles

        # Act
        result = sut(
            self.historic_frame(dtype), self.climate_year_frame(dtype), [self.COLUMN]
        ).profiles.sort_index()

        # Assert
        for centre, target in zip(self.CENTRES, self.TARGETS):
            block = result.loc[
                [
                    pd.Timestamp(centre) + pd.Timedelta(minutes=offset)
                    for offset in (-90, -30, 30)
                ],
                self.COLUMN,
            ]
            assert block.mean() == pytest.approx(target, rel=1e-6)
            # Not three copies of the target: the historic shape survives.
            assert block.nunique() == 3


class TestTheFactorIsAllocatedAsFloat:
    """An integer climate year neither truncates the factor nor loses its NaN
    sentinel: the factor is float whatever the input's dtype."""

    COLUMN = "tilt-35_S"
    CENTRES = ["2016-01-01 01:30", "2016-01-01 04:30"]

    def historic_frame(self, dtype: str) -> pd.DataFrame:
        """Six hourly values in two blocks, with block means 2 and 3."""
        index = pd.date_range("2016-01-01 00:00", periods=6, freq="h", name="timestamp")
        return pd.DataFrame(
            {self.COLUMN: np.array([1, 2, 3, 2, 3, 4], dtype=dtype)}, index=index
        )

    def climate_year_frame(self, dtype: str) -> pd.DataFrame:
        """Targets 5 and 1, so the factors are 2.5 and 1/3, neither whole."""
        index = pd.DatetimeIndex([pd.Timestamp(c) for c in self.CENTRES], name="timestamp")
        return pd.DataFrame({self.COLUMN: np.array([5, 1], dtype=dtype)}, index=index)

    @pytest.mark.parametrize("dtype", ["int64", "int32"])
    def test_integer_blocks_keep_their_target_means(
        self, step_03: ModuleType, dtype: str
    ) -> None:
        """1, 2, 3 times 2.5 and 2, 3, 4 times 1/3, by hand."""
        # Arrange
        sut = step_03._reconstruct_hourly_profiles

        # Act
        result = sut(
            self.historic_frame(dtype), self.climate_year_frame(dtype), [self.COLUMN]
        ).profiles.sort_index()

        # Assert
        assert result[self.COLUMN].tolist() == pytest.approx(
            [2.5, 5.0, 7.5, 2 / 3, 1.0, 4 / 3]
        )

    @pytest.mark.parametrize("dtype", ["int64", "int32"])
    def test_no_cast_warning_is_raised(
        self, step_03: ModuleType, dtype: str, recwarn: pytest.WarningsRecorder
    ) -> None:
        """NaN cannot be stored in an integer array; numpy would warn and write 0."""
        # Arrange
        sut = step_03._reconstruct_hourly_profiles

        # Act
        sut(self.historic_frame(dtype), self.climate_year_frame(dtype), [self.COLUMN])

        # Assert
        assert not [
            w for w in recwarn
            if issubclass(w.category, RuntimeWarning) and "cast" in str(w.message)
        ]


class TestTwoBlockReconstruction:
    """Reconstruction with every hourly value written out by hand.

    Two blocks at different clock positions, so each matches only its own
    candidate pool, and with factors either side of 1 so a factor applied the
    wrong way round could not pass.
    """

    COLUMN = "tilt-35_S"

    def climate_year_frame(self) -> pd.DataFrame:
        """Targets of 6 and 3: one block is scaled up, the other down."""
        index = pd.DatetimeIndex(
            [pd.Timestamp("2016-01-01 01:30"), pd.Timestamp("2016-01-01 04:30")]
        )
        index.name = "timestamp"
        return pd.DataFrame({self.COLUMN: [6.0, 3.0]}, index=index)

    def test_the_hourly_values_are_the_historic_shape_rescaled(
        self, step_03: ModuleType
    ) -> None:
        """Block means 2 and 6, so factors 6/2 = 3 and 3/6 = 0.5, applied by hand.

        The 04:30 block, 4, 4, 10, is not a ramp, so an invented shape would show.
        """
        # Arrange
        sut = step_03._reconstruct_hourly_profiles

        # Act
        result = sut(
            two_block_historic(self.COLUMN), self.climate_year_frame(), [self.COLUMN]
        ).profiles.sort_index()

        # Assert
        assert result[self.COLUMN].tolist() == [3.0, 6.0, 9.0, 2.0, 2.0, 5.0]

    def test_the_values_land_on_the_hourly_interval_starts(
        self, step_03: ModuleType
    ) -> None:
        """A block centred at 01:30 covers [00:00, 03:00), whose three hourly
        intervals start at 00:00, 01:00 and 02:00."""
        # Arrange
        sut = step_03._reconstruct_hourly_profiles

        # Act
        result = sut(
            two_block_historic(self.COLUMN), self.climate_year_frame(), [self.COLUMN]
        ).profiles.sort_index()

        # Assert
        assert [str(t.time()) for t in result.index] == [
            "00:00:00", "01:00:00", "02:00:00",
            "03:00:00", "04:00:00", "05:00:00",
        ]


class TestTheTargetsAreBlockCentres:
    """The matching key assumes climate blocks labelled at their centres."""

    COLUMN = "tilt-35_S"

    @pytest.mark.parametrize(
        ("labels", "message"),
        [
            (
                ["2016-01-01 00:00", "2016-01-01 03:00"],
                "2 climate-year timestamps are not block centres, first "
                "2016-01-01 00:00:00; expected 0 days 01:30:00 after a multiple "
                "of 3 h",
            ),
            (
                ["2016-01-01 01:30", "2016-01-01 05:30"],
                "1 climate-year timestamps are not block centres, first "
                "2016-01-01 05:30:00; expected 0 days 01:30:00 after a multiple "
                "of 3 h",
            ),
        ],
        ids=["block left edges", "one label off centre"],
    )
    def test_a_target_that_is_not_a_block_centre_is_refused(
        self, step_03: ModuleType, labels: list[str], message: str
    ) -> None:
        """Without the check nothing matches, and every block is spread flat."""
        # Arrange
        index = pd.DatetimeIndex([pd.Timestamp(label) for label in labels], name="timestamp")
        climate_year = pd.DataFrame({self.COLUMN: 1.0}, index=index)
        sut = step_03._reconstruct_hourly_profiles

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut(two_block_historic(self.COLUMN), climate_year, [self.COLUMN])


class TestDownscalingReport:
    """The buses of a scenario-year, the report summed over them, and what
    the report logs and raises."""

    def test_the_report_sums_every_locations_result(self, step_03: ModuleType) -> None:
        # Arrange
        sut = step_03.DownscalingReport()
        results = [
            step_03.BusDownscalingResult(
                "A", ["tilt-0_N"], {"tilt-35_S": (2, 0.004)}, {"tilt-0_S": "tilt-3_S"}
            ),
            step_03.BusDownscalingResult(
                "B", [], {"tilt-35_S": (1, 0.001)}, {"tilt-0_S": "tilt-3_S"}
            ),
        ]

        # Act
        for result in results:
            sut.add(result)

        # Assert
        assert sut.bus_count == 2
        assert sut.unpaired_by_column == {"tilt-0_N": 1}
        assert sut.buses_with_unpaired == 1
        assert sut.flat_by_column == {"tilt-35_S": 3}
        assert sut.flat_max_share == {"tilt-35_S": 0.004}
        assert sut.buses_with_flat == 2
        assert sut.substituted_pairs == {("tilt-0_S", "tilt-3_S"): 2}
        assert sut.buses_with_substitution == 2

    def test_the_locations_are_every_installed_substation_sorted(
        self, step_03: ModuleType
    ) -> None:
        """A climate year without an installed unit is not downscaled."""
        # Arrange
        sut = step_03._get_buses_to_downscale
        climate_year_files = {"B": "b.nc", "A": "a.nc", "Extra": "extra.nc"}

        # Act
        result = sut({"B": [1], "A": [0]}, climate_year_files, "climate_year_2030")

        # Assert
        assert result == ["A", "B"]

    def test_a_reference_without_substations_is_refused(
        self, step_03: ModuleType
    ) -> None:
        # Arrange
        message = "The historic reference data has no bus for climate_year_2030"

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            step_03._get_buses_to_downscale({}, {"A": "a.nc"}, "climate_year_2030")

    def test_a_substituted_climate_series_is_logged_with_its_count(
        self, step_03: ModuleType, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Arrange
        report = step_03.DownscalingReport()
        report.add(
            step_03.BusDownscalingResult("A", [], {}, {"tilt-0_S": "tilt-3_S"})
        )
        sut = step_03._report_results

        # Act
        with caplog.at_level("WARNING"):
            sut(report, "RCP26 - 2030")

        # Assert
        assert "tilt-0_S from tilt-3_S x1" in caplog.text

    def test_an_unpaired_orientation_stops_the_scenario_year(
        self, step_03: ModuleType
    ) -> None:
        # Arrange
        report = step_03.DownscalingReport()
        report.add(step_03.BusDownscalingResult("A", ["tilt-0_N"], {}, {}))
        message = (
            "1 installed orientation(s) at 1 of 1 buses have no climate "
            "series to be downscaled from, for RCP26 - 2030: tilt-0_N x1"
        )
        sut = step_03._check_every_orientation_paired

        # Act & Assert
        with pytest.raises(RuntimeError, match=re.escape(message)):
            sut(report, "RCP26 - 2030")
