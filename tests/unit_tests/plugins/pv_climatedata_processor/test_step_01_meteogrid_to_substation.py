"""Tests for `step_01_meteogrid_to_substation.py`."""

import dataclasses
import logging
import os
import re
from pathlib import Path
from types import ModuleType

import dask
import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
import xarray as xr
from shapely.geometry import box

TIMES = np.array([np.datetime64("2018-01-01T00"),
                  np.datetime64("2018-01-01T01"),
                  np.datetime64("2018-01-01T02")])


def config_for(step_01: ModuleType, tmp_path: Path, **overrides) -> object:
    """A configuration pointing entirely inside tmp_path."""
    settings = dict(
        climate_scenario="RCP26",
        shapefile_path=str(tmp_path / "shapes.shp"),
        climate_data_dir=str(tmp_path),
        output_dir=str(tmp_path),
        source_years=[2018, 2030, 2039, 2052],
        export_substation_csv=False,
        use_dask=False,
        n_workers=1,
        chunk_size={"time": 2000},
        climate_file_template="pv_{scenario}.nc",
    )
    settings.update(overrides)
    return step_01.Step01Config(**settings)


class TestTheVoronoiBuffer:
    def test_each_bus_voronoi_is_widened_by_the_buffer(
        self, step_01: ModuleType, tmp_path: Path
    ) -> None:
        # Arrange
        gpd.GeoDataFrame(
            {"BusName": ["Bus_A"]}, geometry=[box(7.0, 46.0, 7.1, 46.1)],
            crs="EPSG:4326",
        ).to_file(tmp_path / "shapes.shp")
        sut = config_for(step_01, tmp_path)

        # Act
        result = step_01._read_substation_shapefile(sut)

        # Assert
        buffer = step_01.VORONOI_BUFFER_DEGREES
        assert result.total_bounds == pytest.approx(
            [7.0 - buffer, 46.0 - buffer, 7.1 + buffer, 46.1 + buffer]
        )


class TestGetBusClimateSeries:
    """One bus's variables, averaged over its grid points."""

    def dataset(self) -> xr.Dataset:
        """Two grid points carrying 1.0 and 3.0, so the mean is 2.0."""
        values = np.zeros((3, 1, 2))
        values[:, 0, 0] = 1.0
        values[:, 0, 1] = 3.0
        return xr.Dataset(
            {"tilt_15_azimuth_S": (("time", "lat", "lon"), values)},
            coords={"time": [0, 1, 2], "lat": [46.0], "lon": [7.0, 8.0]},
        )

    def metadata(self) -> dict:
        return {
            "SwissgridN": "CH0001",
            "Country": "CH",
            "SubRegion": "ZH",
            "X_Coord": 2600000.0,
            "Y_Coord": 1200000.0,
        }

    @pytest.mark.parametrize(
        ("grid_indices", "expected"),
        [([(0, 1)], [3.0, 3.0, 3.0]), ([(0, 0), (0, 1)], [2.0, 2.0, 2.0])],
        ids=["one_point", "two_points"],
    )
    def test_a_substation_is_the_mean_of_its_grid_points(
        self, step_01: ModuleType, tmp_path: Path, grid_indices: list, expected: list
    ) -> None:
        """Only `time` survives as a coordinate, however many points are averaged."""
        # Arrange
        bus = step_01.BusVoronoi("Test_Bus_220", grid_indices, self.metadata())

        # Act
        result = step_01._get_bus_climate_series(
            self.dataset(), bus, TIMES, config_for(step_01, tmp_path)
        )

        # Assert
        assert result["tilt-15_S"].values.tolist() == expected
        assert list(result.coords) == ["time"]

    def test_every_variable_is_averaged(
        self, step_01: ModuleType, tmp_path: Path
    ) -> None:
        """Each variable is renamed to step 02's form, e.g. tilt_15_azimuth_S to tilt-15_S."""
        # Arrange
        ds = self.dataset()
        ds["tilt_35_azimuth_E"] = ds["tilt_15_azimuth_S"] * 10

        # Act
        result = step_01._get_bus_climate_series(
            ds, step_01.BusVoronoi("Test_Bus_220", [(0, 0), (0, 1)], self.metadata()),
            TIMES, config_for(step_01, tmp_path),
        )

        # Assert
        assert list(result.data_vars) == ["tilt-15_S", "tilt-35_E"]
        assert result["tilt-15_S"].values.tolist() == [2.0, 2.0, 2.0]
        assert result["tilt-35_E"].values.tolist() == [20.0, 20.0, 20.0]

    def test_the_substation_attributes_are_attached_in_order(
        self, step_01: ModuleType, tmp_path: Path
    ) -> None:
        # Arrange
        bus = step_01.BusVoronoi("Test_Bus_220", [(0, 0)], self.metadata())

        # Act
        result = step_01._get_bus_climate_series(
            self.dataset(), bus, TIMES, config_for(step_01, tmp_path)
        )

        # Assert
        assert list(result.attrs.items()) == [
            ("BusName", "Test_Bus_220"),
            ("SwissgridN", "CH0001"),
            ("Country", "CH"),
            ("SubRegion", "ZH"),
            ("X_Coord", 2600000.0),
            ("Y_Coord", 1200000.0),
            ("Climate_scenario", "RCP26"),
            ("n_grid_points", 1),
        ]


class TestGetBusVoronois:
    def test_each_substations_attributes_are_read_from_the_shapefile(
        self, step_01: ModuleType
    ) -> None:
        # Arrange
        ds = xr.Dataset(coords={"lat": [46.05], "lon": [7.05]})
        shapes = gpd.GeoDataFrame(
            {
                "BusName": ["Bus_A"], "SwissgridN": ["CH0001"], "Country": ["CH"],
                "SubRegion": ["ZH"], "X_Coord": [2600000], "Y_Coord": [1200000],
            },
            geometry=[box(7.0, 46.0, 7.1, 46.1)], crs="EPSG:4326",
        )

        # Act
        result = step_01._get_bus_voronois(ds, shapes)

        # Assert
        assert result == [step_01.BusVoronoi("Bus_A", [(0, 0)], {
            "SwissgridN": "CH0001", "Country": "CH", "SubRegion": "ZH",
            "X_Coord": 2600000.0, "Y_Coord": 1200000.0,
        })]
        assert all(
            isinstance(result[0].metadata[name], float)
            for name in step_01.BUS_COORDINATE_FIELDS
        )


class TestWriteBusClimateSeries:
    """NetCDF always, and a CSV beside it when `export_substation_csv` is set."""

    def bus_dataset(self) -> xr.Dataset:
        return xr.Dataset(
            {"tilt-15_S": ("time", np.array([1.0, 2.0, 3.0]))},
            coords={"time": [0, 1, 2]},
        )

    @pytest.mark.parametrize("export_csv", [False, True])
    def test_netcdf_always_and_csv_when_asked(
        self, step_01: ModuleType, tmp_path: Path, export_csv: bool
    ) -> None:
        # Arrange
        sut = config_for(step_01, tmp_path, export_substation_csv=export_csv)

        # Act
        step_01._write_bus_climate_series(self.bus_dataset(), "Test_Bus_220", sut)

        # Assert
        assert (tmp_path / "Test_Bus_220.nc").exists()
        assert (tmp_path / "Test_Bus_220.csv").exists() == export_csv


class TestWriteBusesWithoutClimateData:
    """Buses the climate grid never reached are recorded, not ignored."""

    def shapes(self, step_01: ModuleType):
        return pd.DataFrame(
            {"BusName": ["Bus_A", "Bus_B", "Bus_C"], "SwissgridN": ["1", "2", "3"]}
        )

    def test_the_absent_substations_are_written(
        self, step_01: ModuleType, tmp_path: Path
    ) -> None:
        # Arrange
        sut = config_for(step_01, tmp_path)

        # Act
        step_01._write_buses_without_climate_data(self.shapes(step_01), {"Bus_A"}, sut)

        # Assert
        written = pd.read_csv(tmp_path / "missing_BusNames_RCP26.csv")
        assert written["BusName"].tolist() == ["Bus_B", "Bus_C"]

    def test_nothing_is_written_when_every_substation_has_data(
        self, step_01: ModuleType, tmp_path: Path
    ) -> None:
        # Arrange
        sut = config_for(step_01, tmp_path)

        # Act
        step_01._write_buses_without_climate_data(
            self.shapes(step_01), {"Bus_A", "Bus_B", "Bus_C"}, sut
        )

        # Assert
        assert not (tmp_path / "missing_BusNames_RCP26.csv").exists()

    def test_substations_without_data_are_a_warning(
        self, step_01: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Not a milestone: those buses produce no profile downstream."""
        # Arrange
        config = config_for(step_01, tmp_path)

        # Act
        with caplog.at_level(logging.DEBUG, logger=step_01.__name__):
            step_01._write_buses_without_climate_data(self.shapes(step_01), {"Bus_A"}, config)

        # Assert
        warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        assert warnings == ["2 buses have no data"]

    def test_no_missing_substation_is_logged_at_info(
        self, step_01: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Arrange
        config = config_for(step_01, tmp_path)

        # Act
        with caplog.at_level(logging.DEBUG, logger=step_01.__name__):
            step_01._write_buses_without_climate_data(
                self.shapes(step_01), {"Bus_A", "Bus_B", "Bus_C"}, config
            )

        # Assert
        assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
            (logging.INFO, "All buses have data")
        ]


class TestGridIndices:
    """Each grid point carries the indices of its own latitude and longitude."""

    @pytest.mark.parametrize(
        ("lats", "lons"),
        [
            # Deliberately not square, so a transposition cannot pass.
            ([46.0, 46.5, 47.0], [7.0, 7.5, 8.0, 8.5]),
            ([46.0], [7.0]),
        ],
        ids=["three_by_four", "one_by_one"],
    )
    def test_every_point_indexes_back_to_its_own_coordinates(
        self, step_01: ModuleType, lats: list, lons: list
    ) -> None:
        # Arrange
        lats, lons = np.array(lats), np.array(lons)

        # Act
        result = step_01._flatten_grid_points(lats, lons)

        # Assert
        assert len(result.lats) == len(lats) * len(lons)
        assert np.array_equal(lats[result.lat_indices], result.lats)
        assert np.array_equal(lons[result.lon_indices], result.lons)

    def test_a_shapefile_carrying_the_index_columns_is_refused(
        self, step_01: ModuleType
    ) -> None:
        """sjoin would rename both sides, and the indices would be read wrong."""
        # Arrange
        ds = xr.Dataset(
            {"tilt_15_azimuth_S": (("time", "lat", "lon"), np.zeros((1, 1, 1)))},
            coords={"time": [0], "lat": [46.0], "lon": [7.0]},
        )
        shapes = pd.DataFrame({"BusName": ["Bus_A"], "lat_idx": [0]})

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(
            "The substation shapefile already carries ['lat_idx'], which the grid "
            "index columns need; the spatial join would rename them"
        )):
            step_01._get_bus_voronois(ds, shapes)


class TestRunWritesAsItAggregates:
    """Each bus is written as soon as it is built, so only one is held
    in memory at a time."""

    def pipeline(self, step_01: ModuleType, tmp_path: Path, monkeypatch):
        """Drive `run` over two buses with the I/O replaced."""
        values = np.zeros((2, 1, 2))
        values[:, 0, 0] = 1.0
        values[:, 0, 1] = 3.0
        ds = xr.Dataset(
            {"tilt_15_azimuth_S": (("time", "lat", "lon"), values)},
            coords={"time": [0, 1], "lat": [46.0], "lon": [7.0, 8.0]},
        )
        times = np.array(
            [np.datetime64("2018-01-01T00"), np.datetime64("2018-01-01T01")]
        )
        shapes = pd.DataFrame({"BusName": ["Bus_A", "Bus_B", "Bus_C"]})
        metadata = {
            "SwissgridN": "CH0001",
            "Country": "CH",
            "SubRegion": "ZH",
            "X_Coord": 2600000.0,
            "Y_Coord": 1200000.0,
        }
        mapping = [
            step_01.BusVoronoi("Bus_A", [(0, 0)], metadata),
            step_01.BusVoronoi("Bus_B", [(0, 1)], metadata),
        ]

        monkeypatch.setattr(step_01, "_read_substation_shapefile", lambda config: shapes)
        monkeypatch.setattr(
            step_01, "_read_climate_dataset", lambda config: (ds, times)
        )
        monkeypatch.setattr(
            step_01, "_get_bus_voronois", lambda ds, shapes: mapping
        )
        return config_for(step_01, tmp_path)

    def test_each_bus_is_written_before_the_next_is_aggregated(
        self, step_01: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Build, write, release, repeat: only one bus is held in memory."""
        # Arrange
        sut = self.pipeline(step_01, tmp_path, monkeypatch)
        calls = []
        real_aggregate = step_01._get_bus_climate_series

        def spy_aggregate(ds, bus, *args, **kwargs):
            calls.append(("aggregate", bus.bus_name))
            return real_aggregate(ds, bus, *args, **kwargs)

        def spy_write(bus_ds, bus_name, config):
            calls.append(("write", bus_name))

        monkeypatch.setattr(step_01, "_get_bus_climate_series", spy_aggregate)
        monkeypatch.setattr(step_01, "_write_bus_climate_series", spy_write)

        # Act
        step_01.run(sut)

        # Assert
        assert calls == [
            ("aggregate", "Bus_A"),
            ("write", "Bus_A"),
            ("aggregate", "Bus_B"),
            ("write", "Bus_B"),
        ]

    def test_dask_settings_apply_inside_the_step_only(
        self, step_01: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Arrange
        sut = dataclasses.replace(
            self.pipeline(step_01, tmp_path, monkeypatch), use_dask=True, n_workers=3
        )
        seen = []
        real_aggregate = step_01._get_bus_climate_series

        def spy_aggregate(*args, **kwargs):
            seen.append(
                (dask.config.get("scheduler", None), dask.config.get("num_workers", None))
            )
            return real_aggregate(*args, **kwargs)

        monkeypatch.setattr(step_01, "_get_bus_climate_series", spy_aggregate)
        before = (dask.config.get("scheduler", None), dask.config.get("num_workers", None))

        # Act
        step_01.run(sut)

        # Assert
        assert seen and all(settings == ("threads", 3) for settings in seen)
        assert (
            dask.config.get("scheduler", None), dask.config.get("num_workers", None)
        ) == before

    def test_every_substation_with_grid_points_is_written(
        self, step_01: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """`run` writes one NetCDF file per bus that has grid points."""
        # Arrange
        sut = self.pipeline(step_01, tmp_path, monkeypatch)

        # Act
        step_01.run(sut)

        # Assert
        assert (tmp_path / "Bus_A.nc").exists()
        assert (tmp_path / "Bus_B.nc").exists()

    def test_run_reports_the_substations_it_did_not_write(
        self, step_01: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Arrange
        sut = self.pipeline(step_01, tmp_path, monkeypatch)

        # Act
        step_01.run(sut)

        # Assert
        written = pd.read_csv(tmp_path / "missing_BusNames_RCP26.csv")
        assert written["BusName"].tolist() == ["Bus_C"]


# Two model runs' climate file names, as their templates give them.
CNRM_TEMPLATE = (
    "pv_CNRM-ALADIN63_CNRM-CERFACS-CNRM-CM5_r1i1p1_"
    "{scenario}_all_tilts_azimuths.nc"
)
MPI_TEMPLATE = "pv_MPI-ESM-LR_r1i1p1_{scenario}_all_tilts_azimuths.nc"


class TestTheClimateFilePath:
    @pytest.mark.parametrize(
        ("template", "scenario", "expected"),
        [
            (
                CNRM_TEMPLATE, "RCP26",
                "pv_CNRM-ALADIN63_CNRM-CERFACS-CNRM-CM5_r1i1p1_"
                "rcp26_all_tilts_azimuths.nc",
            ),
            (
                CNRM_TEMPLATE, "RCP85",
                "pv_CNRM-ALADIN63_CNRM-CERFACS-CNRM-CM5_r1i1p1_"
                "rcp85_all_tilts_azimuths.nc",
            ),
            (MPI_TEMPLATE, "RCP26", "pv_MPI-ESM-LR_r1i1p1_rcp26_all_tilts_azimuths.nc"),
            (MPI_TEMPLATE, "RCP45", "pv_MPI-ESM-LR_r1i1p1_rcp45_all_tilts_azimuths.nc"),
        ],
    )
    def test_two_model_names_across_two_scenarios(
        self, step_01: ModuleType, template: str, scenario: str, expected: str
    ) -> None:
        """Every expected filename written out in full, not composed; the
        scenario is lower-cased."""
        # Arrange
        sut = step_01.Step01Config(
            climate_scenario=scenario,
            shapefile_path="voronoi.shp",
            climate_data_dir="pv_climate_data",
            output_dir="out",
            source_years=[2018],
            climate_file_template=template,
            export_substation_csv=False, use_dask=False, n_workers=1,
            chunk_size={"time": 2000},
        )

        # Act
        result = sut.climate_file_path

        # Assert
        assert result == os.path.join("pv_climate_data", expected)
