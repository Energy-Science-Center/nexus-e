import numpy as np
import pytest
import rasterio
import rioxarray  # noqa: F401  (registers the .rio accessor)
import xarray as xr
from rasterio.transform import from_origin

from src.plugins.wind_processing.nexus_input.step05_wind_turbine_placement import (
    WindTurbinePlacement,
)

ANY_CRS = "EPSG:2056"
UNKNOWN_ZONE = 0


def make_raster(values: list[list[float]]) -> xr.DataArray:
    """Return a 3x3 raster with 100 m pixels in the Swiss CRS."""
    raster = xr.DataArray(
        np.array(values, dtype=float),
        dims=("y", "x"),
        coords={"y": [300.0, 200.0, 100.0], "x": [100.0, 200.0, 300.0]},
    )
    return raster.rio.write_crs(ANY_CRS)


@pytest.fixture
def placement() -> WindTurbinePlacement:
    """Return a placement with two turbine types: zone 1 (rotor 100 m) and zone 2 (rotor 50 m)."""
    placement = WindTurbinePlacement.__new__(WindTurbinePlacement)
    placement._zone_to_turbine = {1: "turbine_a", 2: "turbine_b"}
    placement._rotor_diameter_map = {"turbine_a": 100.0, "turbine_b": 50.0}
    return placement


def make_placement_config(turbines: list[dict]) -> dict:
    """Return the smallest step 5 config that WindTurbinePlacement.__init__ reads."""
    return {
        "turbines": turbines,
        "processing": {
            "wind_data_year": 2019,
            "placement_id": "any_id",
        },
        "paths": {"cf_lookup_rasters": {}},
    }


class TestTurbineMaps:

    def test_maps_are_built_from_the_turbine_attributes(self):
        # Arrange
        config = make_placement_config(
            [
                {"name": "turbine_a", "capacity_mw": 2.0, "rotor_diameter_m": 90,
                 "band": 1, "landscape_zone": 3},
                {"name": "turbine_b", "capacity_mw": 4.0, "rotor_diameter_m": 120},
            ],
        )

        # Act
        placement = WindTurbinePlacement(config)

        # Assert
        assert placement._capacity_map == {"turbine_a": 2.0, "turbine_b": 4.0}
        assert placement._band_map == {"turbine_a": 1}
        assert placement._zone_to_turbine == {3: "turbine_a"}
        assert placement._rotor_diameter_map == {"turbine_a": 90, "turbine_b": 120}

    def test_missing_rotor_diameter_raises(self):
        # Arrange
        config = make_placement_config([{"name": "turbine_a", "capacity_mw": 2.0}])

        # Act & Assert
        with pytest.raises(ValueError, match="rotor_diameter_m"):
            WindTurbinePlacement(config)


class TestBuildZoneComposite:

    def test_each_pixel_takes_the_cf_and_rotor_diameter_of_its_zone(
        self, placement: WindTurbinePlacement
    ):
        # Arrange: the unknown zone at the top right lies next to zone 2 only.
        landscape = placement._fill_unknown_zones(
            make_raster([[1, 2, UNKNOWN_ZONE], [1, 2, 2], [1, 1, 2]])
        )
        cf_by_zone = {1: make_raster([[0.3] * 3] * 3), 2: make_raster([[0.2] * 3] * 3)}

        # Act
        composite = placement._build_zone_composite(landscape, cf_by_zone)

        # Assert
        np.testing.assert_allclose(
            composite.values, [[0.3, 0.2, 0.2], [0.3, 0.2, 0.2], [0.3, 0.3, 0.2]]
        )
        np.testing.assert_allclose(
            placement.rotor_diameter_da.values,
            [[100, 50, 50], [100, 50, 50], [100, 100, 50]],
        )
        assert composite.rio.crs.to_string() == ANY_CRS


def write_wind_tif(path, band_values: list[float]):
    """Write a 3x3 wind raster (100 m pixels, Swiss CRS) with one constant band per value."""
    with rasterio.open(
        path, "w", driver="GTiff", height=3, width=3, count=len(band_values), dtype="float64",
        crs=ANY_CRS, transform=from_origin(50, 350, 100, 100),
    ) as dst:
        for i, value in enumerate(band_values, start=1):
            dst.write(np.full((3, 3), value), i)
    return str(path)


def write_landscape_tif(path):
    """Write the landscape zones 1 (left column) and 2 (the other columns) on the same grid."""
    with rasterio.open(
        path, "w", driver="GTiff", height=3, width=3, count=1, dtype="int16",
        crs=ANY_CRS, transform=from_origin(50, 350, 100, 100),
    ) as dst:
        dst.write(np.array([[1, 2, 2]] * 3, dtype="int16"), 1)
    return str(path)


class TestBuildCompositeRaster:

    @pytest.fixture
    def placement_with_bands(self, placement: WindTurbinePlacement) -> WindTurbinePlacement:
        placement._band_map = {"turbine_a": 1, "turbine_b": 2}
        return placement

    def test_minimum_bands_give_the_minimum_raster_of_the_zone_turbines(
        self, tmp_path, placement_with_bands: WindTurbinePlacement
    ):
        # Arrange: bands 1-3 are the mean CF, bands 4-6 the minimum CF over the years
        wind_tif = write_wind_tif(tmp_path / "wind.tif", [0.30, 0.20, 0.10, 0.25, 0.17, 0.05])
        landscape_tif = write_landscape_tif(tmp_path / "landscape.tif")

        # Act
        mean_raster = placement_with_bands._build_composite_raster(wind_tif, landscape_tif)

        # Assert
        np.testing.assert_allclose(mean_raster.values, [[0.30, 0.20, 0.20]] * 3)
        np.testing.assert_allclose(
            placement_with_bands.cf_min_raster.values, [[0.25, 0.17, 0.17]] * 3
        )

    def test_raster_without_minimum_bands_gives_no_minimum_raster(
        self, tmp_path, placement_with_bands: WindTurbinePlacement
    ):
        # Arrange
        wind_tif = write_wind_tif(tmp_path / "wind.tif", [0.30, 0.20, 0.10])
        landscape_tif = write_landscape_tif(tmp_path / "landscape.tif")

        # Act
        placement_with_bands._build_composite_raster(wind_tif, landscape_tif)

        # Assert
        assert placement_with_bands.cf_min_raster is None


class TestExtractValidCells:

    def test_cells_below_the_threshold_are_excluded_and_a_cell_at_it_is_kept(
        self, placement: WindTurbinePlacement
    ):
        # Arrange
        placement.config = {"processing": {"CF_threshold": 0.15}}
        placement.cf_min_raster = None
        placement.rotor_diameter_da = make_raster([[100.0] * 3] * 3)
        placement.wind_raster = make_raster([[0.10, 0.15, 0.16], [0.20, 0.14, 0.30], [0.0, 0.5, 0.15]])
        mask = make_raster([[1.0] * 3] * 3)

        # Act
        _, cf_values, _ = placement._extract_valid_cells(mask)

        # Assert
        assert sorted(cf_values) == [0.15, 0.15, 0.16, 0.20, 0.30, 0.5]

    def test_cells_below_the_threshold_in_any_year_are_excluded(
        self, placement: WindTurbinePlacement
    ):
        # Arrange: the mean is 0.30 everywhere; the minimum is below the threshold in one cell
        # and missing in another.
        placement.config = {"processing": {"CF_threshold": 0.16}}
        placement.rotor_diameter_da = make_raster([[100.0] * 3] * 3)
        placement.wind_raster = make_raster([[0.30] * 3] * 3)
        placement.cf_min_raster = make_raster(
            [[0.20, 0.16, 0.14], [0.30, np.nan, 0.17], [0.30, 0.30, 0.159]]
        )
        mask = make_raster([[1.0] * 3] * 3)

        # Act
        points, _, _ = placement._extract_valid_cells(mask)

        # Assert: the cells with 0.14, NaN and 0.159 are dropped, 0.16 is kept
        assert len(points) == 6


def place_turbines_brute_force(
    grid_cells: np.ndarray, cf_values: np.ndarray, min_distances: np.ndarray
) -> list[tuple[float, float, float]]:
    """Reference: the same greedy rule, comparing every cell with every placed turbine."""
    placed = []
    for i in np.argsort(cf_values)[::-1]:
        x, y = grid_cells[i]
        if min_distances[i] > 0 and any(
            np.sqrt((x - px) ** 2 + (y - py) ** 2) < min_distances[i] for px, py, _ in placed
        ):
            continue
        placed.append((x, y, cf_values[i]))
    return placed


class TestPlaceTurbinesGreedy:

    @pytest.mark.parametrize(
        ("min_distance", "expected_x"),
        [
            # 100 m is too close to 0 m, 300 m too close to 200 m.
            (150.0, [0.0, 200.0]),
            # A distance equal to the minimum distance is allowed.
            (100.0, [0.0, 100.0, 200.0, 300.0]),
            # No minimum distance: every cell gets a turbine.
            (0.0, [0.0, 100.0, 200.0, 300.0]),
        ],
    )
    def test_cells_in_a_row(self, min_distance: float, expected_x: list[float]):
        # Arrange: four cells 100 m apart, CF falling from left to right.
        grid_cells = np.array([[0.0, 0.0], [100.0, 0.0], [200.0, 0.0], [300.0, 0.0]])
        cf_values = np.array([0.4, 0.3, 0.2, 0.1])
        min_distances = np.full(4, min_distance)

        # Act
        placed = WindTurbinePlacement._place_turbines_greedy(grid_cells, cf_values, min_distances)

        # Assert
        assert [x for x, _, _ in placed] == expected_x

    def test_equals_the_brute_force_rule_on_a_random_grid(self):
        # Arrange: 40 x 40 cells of 100 m, rounded CFs (ties) and mixed minimum distances.
        rng = np.random.default_rng(0)
        xs, ys = np.meshgrid(np.arange(40) * 100.0 + 2.6e6, np.arange(40) * 100.0 + 1.2e6)
        grid_cells = np.column_stack([xs.ravel(), ys.ravel()])
        cf_values = np.round(rng.random(len(grid_cells)), 2)
        min_distances = rng.choice([0.0, 450.0, 690.0, 800.0], len(grid_cells))

        # Act
        placed = WindTurbinePlacement._place_turbines_greedy(grid_cells, cf_values, min_distances)

        # Assert
        assert placed == place_turbines_brute_force(grid_cells, cf_values, min_distances)
