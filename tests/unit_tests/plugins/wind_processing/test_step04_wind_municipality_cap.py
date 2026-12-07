from pathlib import Path

import numpy as np
import pytest

from src.plugins.wind_processing.preprocessing import step04_wind_municipality_cap
from src.plugins.wind_processing.common.wind_constants import (
    MUNICIPALITY_NC_FILE_NAME,
    MUNICIPALITY_SUMMARY_FILE_NAME,
)
from src.plugins.wind_processing.preprocessing.step04_wind_municipality_cap import (
    cap_municipality_nc,
)
from src.plugins.wind_processing.preprocessing.step03_wind_municipality_csv_to_nc import (
    MunicipalityWindDataProcessor,
)
from src.plugins.wind_processing.common.wind_municipality_nc import (
    read_municipality_data,
    write_municipality_nc,
)

CAP = 0.3
YEAR = 2019
ANY_TURBINE = "any_turbine"


@pytest.fixture
def uncapped_nc(processed: MunicipalityWindDataProcessor, tmp_path: Path) -> Path:
    """NetCDF of one municipality with CF 0.3 in every bin, written by step 3 (no cf_cap)."""
    path = tmp_path / "uncapped" / MUNICIPALITY_NC_FILE_NAME.format(
        year=YEAR, turbine_type=ANY_TURBINE
    )
    write_municipality_nc(processed, str(path), dataset_name="current")
    return path


class TestCapMunicipalityNc:

    def test_result_equals_capping_the_processor_before_writing(
        self, processed: MunicipalityWindDataProcessor, uncapped_nc: Path, tmp_path: Path
    ):
        # Arrange
        capped_nc = tmp_path / "capped" / uncapped_nc.name
        expected = processed.apply_cf_cap(CAP)

        # Act
        cap_municipality_nc(uncapped_nc, capped_nc, CAP, YEAR)

        # Assert
        result = read_municipality_data(str(capped_nc))
        for container in ("annual_cum", "annual_incr", "winter_cum", "winter_incr"):
            for metric, values in getattr(expected, container).items():
                np.testing.assert_allclose(
                    result[container][metric], values, equal_nan=True,
                    err_msg=f"{container} {metric}",
                )

    def test_capped_file_stores_cf_cap_and_stays_below_it(
        self, uncapped_nc: Path, tmp_path: Path
    ):
        # Arrange
        capped_nc = tmp_path / "capped" / uncapped_nc.name

        # Act
        cap_municipality_nc(uncapped_nc, capped_nc, CAP, YEAR)

        # Assert
        result = read_municipality_data(str(capped_nc))
        assert result["cf_cap"] == CAP
        assert result["annual_incr"]["CF_mean"].max() < CAP

    def test_input_file_is_unchanged(self, uncapped_nc: Path, tmp_path: Path):
        # Arrange
        content_before = uncapped_nc.read_bytes()

        # Act
        cap_municipality_nc(uncapped_nc, tmp_path / "capped" / uncapped_nc.name, CAP, YEAR)

        # Assert
        assert uncapped_nc.read_bytes() == content_before

    def test_already_capped_file_raises(self, uncapped_nc: Path, tmp_path: Path):
        # Arrange
        capped_nc = tmp_path / "capped" / uncapped_nc.name
        cap_municipality_nc(uncapped_nc, capped_nc, CAP, YEAR)

        # Act & Assert
        with pytest.raises(ValueError, match="already capped"):
            cap_municipality_nc(capped_nc, tmp_path / "again" / uncapped_nc.name, CAP, YEAR)

    def test_output_equal_to_input_raises(self, uncapped_nc: Path):
        # Act & Assert
        with pytest.raises(ValueError, match="differ"):
            cap_municipality_nc(uncapped_nc, uncapped_nc, CAP, YEAR)

    def test_missing_input_raises(self, tmp_path: Path):
        # Act & Assert
        with pytest.raises(FileNotFoundError):
            cap_municipality_nc(tmp_path / "missing.nc", tmp_path / "out.nc", CAP, YEAR)


class TestMain:

    def test_listed_turbine_types_are_capped_with_their_summary(
        self, uncapped_nc: Path, tmp_path: Path
    ):
        # Arrange
        output_dir = tmp_path / "capped"
        config = {
            "time": {"years": [YEAR]},
            "paths": {"input_dir": str(uncapped_nc.parent), "output_dir": str(output_dir)},
            "processing": {"log_level": "INFO", "cf_cap": CAP, "turbine_types": [ANY_TURBINE]},
        }

        # Act
        step04_wind_municipality_cap.main(config)

        # Assert
        assert (output_dir / uncapped_nc.name).exists()
        summary_name = MUNICIPALITY_SUMMARY_FILE_NAME.format(turbine_type=ANY_TURBINE, year=YEAR)
        assert (output_dir / summary_name).exists()
