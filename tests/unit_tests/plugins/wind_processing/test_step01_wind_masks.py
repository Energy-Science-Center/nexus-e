from pathlib import Path

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

from src.plugins.wind_processing.preprocessing.step01_wind_masks import (
    apply_landscape_mask,
    build_mask_jobs,
    remap_excluded_classes,
    write_wind_mask,
)

ANY_CRS = "EPSG:2056"


def write_tif(path: Path, values: list[list[float]]) -> Path:
    """Write a one-band 3x3 float raster with 100 m pixels."""
    with rasterio.open(
        path, "w", driver="GTiff", height=3, width=3, count=1, dtype="float32",
        crs=ANY_CRS, transform=from_origin(0, 300, 100, 100),
    ) as dst:
        dst.write(np.array(values, dtype="float32"), 1)
    return path


@pytest.fixture
def mask_folders(tmp_path: Path) -> tuple[str, str]:
    """Two biodiversity and two landscape TIFs; return (biodiversity folder, landscape folder)."""
    bio_dir = tmp_path / "bio"
    landscape_dir = tmp_path / "landscape"
    for folder, stems in ((bio_dir, ["bio_a", "bio_b"]), (landscape_dir, ["land_a", "land_b"])):
        folder.mkdir()
        for stem in stems:
            (folder / f"{stem}.tif").touch()
    return str(bio_dir), str(landscape_dir)


class TestBuildMaskJobs:

    def test_pairs_use_their_name(self, mask_folders: tuple[str, str]):
        # Arrange
        pair = {"name": "any_name", "biodiversity": "bio_a", "landscape": "land_b"}

        # Act
        jobs = build_mask_jobs(*mask_folders, [pair])

        # Assert
        assert [(bio.name, landscape.name, name) for bio, landscape, name in jobs] == [
            ("bio_a.tif", "land_b.tif", "any_name.tif")
        ]

    def test_pair_with_missing_tif_raises(self, mask_folders: tuple[str, str]):
        # Arrange
        pair = {"name": "any_name", "biodiversity": "bio_a", "landscape": "any_missing_mask"}

        # Act & Assert
        with pytest.raises(FileNotFoundError):
            build_mask_jobs(*mask_folders, [pair])

    def test_no_pairs_raises(self, mask_folders: tuple[str, str]):
        # Act & Assert
        with pytest.raises(ValueError):
            build_mask_jobs(*mask_folders, [])


class TestWriteWindMask:

    def test_protected_and_excluded_areas_become_zero(self, tmp_path: Path):
        # Arrange: biodiversity values 2 and 3 are protected; the landscape mask excludes
        # the first pixel of the middle row.
        bio_tif = write_tif(tmp_path / "bio.tif", [[1, 2, 3], [1, 1, 1], [1, 1, 1]])
        landscape_tif = write_tif(tmp_path / "land.tif", [[1, 1, 1], [0, 1, 1], [1, 1, 1]])
        output_tif = tmp_path / "out.tif"

        # Act
        write_wind_mask(str(bio_tif), str(landscape_tif), str(output_tif))

        # Assert
        with rasterio.open(output_tif) as src:
            np.testing.assert_array_equal(src.read(1), [[1, 0, 0], [0, 1, 1], [1, 1, 1]])


class TestRemapExcludedClasses:

    def test_excluded_classes_become_zero_and_others_stay(self):
        # Arrange
        band = np.array([[1, 2], [3, 1]], dtype="float32")

        # Act
        result = remap_excluded_classes(band)

        # Assert
        np.testing.assert_array_equal(result, [[1, 0], [0, 1]])
        np.testing.assert_array_equal(band, [[1, 2], [3, 1]])


class TestApplyLandscapeMask:

    def test_landscape_zero_forces_zero(self):
        # Arrange
        reprojected = np.array([[1, 1], [1, 1]], dtype="float32")
        ref_band = np.array([[0, 1], [1, 0]], dtype="float32")

        # Act
        result = apply_landscape_mask(reprojected, ref_band)

        # Assert
        np.testing.assert_array_equal(result, [[0, 1], [1, 0]])

    def test_nan_becomes_one_only_where_landscape_is_one(self):
        # Arrange
        reprojected = np.array([[np.nan, np.nan], [np.nan, 0]], dtype="float32")
        ref_band = np.array([[1, 0], [1, 1]], dtype="float32")

        # Act
        result = apply_landscape_mask(reprojected, ref_band)

        # Assert: the NaN under landscape 0 becomes 0, not 1; the other NaNs become 1.
        np.testing.assert_array_equal(result, [[1, 0], [1, 0]])


def write_grid_tif(path: Path, values: list[list[float]], x0: float, y0: float) -> Path:
    """Write a one-band float32 raster with 100 m pixels, upper-left corner (x0, y0), nodata -9999."""
    array = np.array(values, dtype="float32")
    with rasterio.open(
        path, "w", driver="GTiff", height=array.shape[0], width=array.shape[1], count=1,
        dtype="float32", crs=ANY_CRS, transform=from_origin(x0, y0, 100, 100), nodata=-9999,
    ) as dst:
        dst.write(array, 1)
    return path


BIO_4X4 = [[1, 2, 3, 1], [1, 1, 2, 1], [3, 1, 1, 1], [1, 1, 1, 2]]
LANDSCAPE_4X4 = [[1, 1, 1, 1], [1, 1, 1, 0], [1, 0, 1, 1], [1, 1, 1, 1]]
EXPECTED_4X4 = [[1, 0, 0, 1], [1, 1, 0, 0], [0, 0, 1, 1], [1, 1, 1, 0]]


class TestWriteWindMaskCharacterization:
    """Pins the output of write_wind_mask on synthetic rasters (grid, CRS, dtype, nodata, values)."""

    def test_same_crs_keeps_grid_and_metadata(self, tmp_path: Path):
        # Arrange
        bio_tif = write_grid_tif(tmp_path / "bio.tif", BIO_4X4, 0, 400)
        landscape_tif = write_grid_tif(tmp_path / "land.tif", LANDSCAPE_4X4, 0, 400)
        output_tif = tmp_path / "out.tif"

        # Act
        write_wind_mask(str(bio_tif), str(landscape_tif), str(output_tif))

        # Assert
        with rasterio.open(output_tif) as src:
            np.testing.assert_array_equal(src.read(1), EXPECTED_4X4)
            assert src.crs == rasterio.crs.CRS.from_string(ANY_CRS)
            assert src.transform == from_origin(0, 400, 100, 100)
            assert src.dtypes == ("float32",)
            assert src.nodata == -9999
            assert (src.count, src.height, src.width) == (1, 4, 4)

    def test_other_dst_crs_changes_grid_to_that_crs(self, tmp_path: Path):
        # Arrange
        bio_tif = write_grid_tif(tmp_path / "bio.tif", BIO_4X4, 2600000, 1200400)
        landscape_tif = write_grid_tif(tmp_path / "land.tif", LANDSCAPE_4X4, 2600000, 1200400)
        output_tif = tmp_path / "out.tif"

        # Act
        write_wind_mask(str(bio_tif), str(landscape_tif), str(output_tif), "EPSG:4326")

        # Assert
        with rasterio.open(output_tif) as src:
            assert src.crs == rasterio.crs.CRS.from_string("EPSG:4326")
            assert src.dtypes == ("float32",)
            assert src.nodata == -9999
            assert src.read(1).shape == (src.height, src.width)
            assert set(np.unique(src.read(1))) <= {0.0, 1.0}

    def test_pixels_outside_bio_extent_become_zero(self, tmp_path: Path):
        # Arrange: the biodiversity raster covers only the upper-left 2x2 of the landscape grid.
        bio_tif = write_grid_tif(tmp_path / "bio.tif", [[1, 2], [1, 1]], 0, 400)
        landscape_tif = write_grid_tif(tmp_path / "land.tif", LANDSCAPE_4X4, 0, 400)
        output_tif = tmp_path / "out.tif"

        # Act
        write_wind_mask(str(bio_tif), str(landscape_tif), str(output_tif))

        # Assert: inside the bio extent the rules apply; the reprojection leaves 0 (no NaN)
        # outside it, so the NaN fix does not change these pixels.
        with rasterio.open(output_tif) as src:
            output = src.read(1)
        np.testing.assert_array_equal(output[:2, :2], [[1, 0], [1, 1]])
        assert not output[:, 2:].any() and not output[2:, :].any()
