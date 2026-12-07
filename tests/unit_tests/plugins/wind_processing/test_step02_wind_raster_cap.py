from pathlib import Path

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

from src.plugins.wind_processing.preprocessing import step02_wind_raster_cap
from src.plugins.wind_processing.preprocessing.step02_wind_raster_cap import (
    N_BANDS,
    cap_cf_tif,
    compute_mean_min_tif,
)
from src.plugins.wind_processing.common.wind_cf import asymptotic_cap_cf

NODATA = -1.0
CAP = 0.30


def write_raster(path: Path, band_values: list[float]) -> Path:
    """Write a 1x3 raster per band value: nodata, the value, and the value plus 0.2."""
    with rasterio.open(
        path, "w", driver="GTiff", height=1, width=3, count=len(band_values), dtype="float64",
        crs="EPSG:2056", transform=from_origin(0, 1, 1, 1), nodata=NODATA,
    ) as dst:
        for i, value in enumerate(band_values, start=1):
            dst.write(np.array([[NODATA, value, value + 0.2]]), i)
    return path


class TestCapCfTif:

    @pytest.mark.parametrize("band_values", [[0.1], [0.1, 0.2, 0.3]])
    def test_every_band_is_capped_and_nodata_is_kept(self, tmp_path: Path, band_values):
        # Arrange
        path_in = write_raster(tmp_path / "in.tif", band_values)

        # Act
        path_out = cap_cf_tif(path_in, tmp_path / "out" / "out.tif", CAP)

        # Assert
        with rasterio.open(path_out) as src:
            assert src.count == len(band_values)
            for i, value in enumerate(band_values, start=1):
                band = src.read(i)
                assert band[0, 0] == NODATA
                assert band[0, 1] == pytest.approx(asymptotic_cap_cf(np.array(value), CAP))
                assert band[0, 2] == pytest.approx(asymptotic_cap_cf(np.array(value + 0.2), CAP))
            assert src.nodata == NODATA

    def test_values_up_to_the_threshold_are_unchanged(self, tmp_path: Path):
        # Arrange
        path_in = write_raster(tmp_path / "in.tif", [0.05])

        # Act
        path_out = cap_cf_tif(path_in, tmp_path / "out.tif", CAP)

        # Assert: 0.05 and 0.25 are not above the threshold 0.25
        with rasterio.open(path_out) as src:
            np.testing.assert_allclose(src.read(1)[0, 1:], [0.05, 0.25])

    def test_cap_and_threshold_are_written_as_tags(self, tmp_path: Path):
        # Arrange
        path_in = write_raster(tmp_path / "in.tif", [0.1])

        # Act
        path_out = cap_cf_tif(path_in, tmp_path / "out.tif", CAP)

        # Assert
        with rasterio.open(path_out) as src:
            assert float(src.tags()["cf_cap"]) == CAP
            assert float(src.tags()["cf_cap_threshold"]) == 0.25

    def test_output_path_equal_to_input_raises_and_keeps_the_input(self, tmp_path: Path):
        # Arrange
        path_in = write_raster(tmp_path / "in.tif", [0.4])

        # Act & Assert
        with pytest.raises(ValueError, match="input"):
            cap_cf_tif(path_in, tmp_path / "." / "in.tif", CAP)
        with rasterio.open(path_in) as src:
            assert src.read(1)[0, 1] == pytest.approx(0.4)

    def test_missing_input_raises(self, tmp_path: Path):
        # Act & Assert
        with pytest.raises(FileNotFoundError):
            cap_cf_tif(tmp_path / "missing.tif", tmp_path / "out.tif", CAP)


def write_constant_raster(path: Path, value: float) -> Path:
    """Write a 2x2 raster with N_BANDS bands of one value; the top-left pixel is nodata."""
    band = np.full((2, 2), value)
    band[0, 0] = NODATA
    with rasterio.open(
        path, "w", driver="GTiff", height=2, width=2, count=N_BANDS, dtype="float64",
        crs="EPSG:2056", transform=from_origin(0, 2, 1, 1), nodata=NODATA,
    ) as dst:
        for i in range(1, N_BANDS + 1):
            dst.write(band, i)
    return path


class TestComputeMeanMinTif:

    def test_mean_of_two_rasters(self, tmp_path: Path):
        # Arrange
        path_a = write_constant_raster(tmp_path / "a.tif", 0.2)
        path_b = write_constant_raster(tmp_path / "b.tif", 0.4)

        # Act
        path_out = compute_mean_min_tif(path_a, path_b, tmp_path / "mean.tif")

        # Assert
        with rasterio.open(path_out) as src:
            band = src.read(N_BANDS)
        assert band[0, 0] == NODATA
        assert band[1, 1] == pytest.approx(0.3)

    def test_minimum_bands_follow_the_mean_bands(self, tmp_path: Path):
        # Arrange: per band the first raster is the lower one in band 1 and the higher in band 2
        path_a = write_raster(tmp_path / "a.tif", [0.10, 0.40, 0.30])
        path_b = write_raster(tmp_path / "b.tif", [0.30, 0.20, 0.30])

        # Act
        path_out = compute_mean_min_tif(path_a, path_b, tmp_path / "mean_min.tif")

        # Assert: bands 1-3 mean, bands 4-6 minimum; the nodata pixel stays nodata
        with rasterio.open(path_out) as src:
            assert src.count == 2 * N_BANDS
            means = [src.read(i)[0, 1] for i in range(1, N_BANDS + 1)]
            minima = [src.read(N_BANDS + i)[0, 1] for i in range(1, N_BANDS + 1)]
            assert src.read(N_BANDS + 1)[0, 0] == NODATA
        assert means == pytest.approx([0.20, 0.30, 0.30])
        assert minima == pytest.approx([0.10, 0.20, 0.30])

    def test_the_file_describes_what_each_band_holds(self, tmp_path: Path):
        # Arrange
        path_a = write_constant_raster(tmp_path / "a.tif", 0.2)
        path_b = write_constant_raster(tmp_path / "b.tif", 0.4)

        # Act
        path_out = compute_mean_min_tif(path_a, path_b, tmp_path / "mean_min.tif")

        # Assert
        with rasterio.open(path_out) as src:
            descriptions = src.descriptions
            tags = src.tags()
        assert descriptions[0] == "mean CF of the input years, input band 1"
        assert descriptions[N_BANDS] == "minimum CF of the input years, input band 1"
        assert descriptions[-1] == f"minimum CF of the input years, input band {N_BANDS}"
        assert tags["band_layout"].startswith(f"bands 1-{N_BANDS}: mean")
        assert tags["input_files"] == "a.tif, b.tif"


def make_step_config(input_dir: Path, output_dir: Path) -> dict:
    return {
        "paths": {"input_dir": str(input_dir), "output_dir": str(output_dir)},
        "processing": {
            "log_level": "INFO",
            "cf_cap": CAP,
            "raster_files": ["year_a.tif", "year_b.tif", "single.tif"],
            "mean": {"inputs": ["year_a.tif", "year_b.tif"], "output": "mean.tif"},
        },
    }


class TestMain:

    @pytest.fixture
    def input_dir(self, tmp_path: Path) -> Path:
        """Two three-band year rasters (CF 0.3 and 0.5) and a one-band raster."""
        directory = tmp_path / "originals"
        directory.mkdir()
        write_raster(directory / "year_a.tif", [0.3, 0.3, 0.3])
        write_raster(directory / "year_b.tif", [0.5, 0.5, 0.5])
        write_raster(directory / "single.tif", [0.4])
        return directory

    def test_listed_rasters_are_written_capped_to_the_output_folder(
        self, tmp_path: Path, input_dir: Path
    ):
        # Arrange
        output_dir = tmp_path / "capped"
        config = make_step_config(input_dir, output_dir)

        # Act
        step02_wind_raster_cap.main(config)

        # Assert
        with rasterio.open(output_dir / "year_b.tif") as src:
            assert src.read(2)[0, 1] == pytest.approx(asymptotic_cap_cf(np.array(0.5), CAP))
        with rasterio.open(output_dir / "single.tif") as src:
            assert src.count == 1
        with rasterio.open(input_dir / "year_b.tif") as src:
            assert src.read(1)[0, 1] == pytest.approx(0.5)

    def test_mean_raster_is_the_mean_of_the_capped_rasters(
        self, tmp_path: Path, input_dir: Path
    ):
        # Arrange
        output_dir = tmp_path / "capped"
        config = make_step_config(input_dir, output_dir)

        # Act
        step02_wind_raster_cap.main(config)

        # Assert: the mean of the capped 0.3 and 0.5, not the capped mean 0.4
        expected = asymptotic_cap_cf(np.array([0.3, 0.5]), CAP).mean()
        with rasterio.open(output_dir / "mean.tif") as src:
            assert src.read(1)[0, 1] == pytest.approx(expected)
        assert expected != pytest.approx(asymptotic_cap_cf(np.array(0.4), CAP))

    def test_input_folder_equal_to_output_folder_raises(
        self, tmp_path: Path, input_dir: Path
    ):
        # Arrange
        config = make_step_config(input_dir, input_dir)

        # Act & Assert
        with pytest.raises(ValueError, match="input"):
            step02_wind_raster_cap.main(config)
