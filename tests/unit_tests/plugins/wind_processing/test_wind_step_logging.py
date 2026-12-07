import logging
import warnings

import numpy as np
import pytest
import rioxarray  # noqa: F401  (registers the .rio accessor)
import xarray as xr

from src.plugins.wind_processing.common.wind_step_logging import configure_step_logging


class TestConfigureStepLogging:

    @pytest.fixture(autouse=True)
    def restore_root_logger(self):
        root = logging.getLogger()
        handlers, level = root.handlers[:], root.level
        yield
        root.handlers[:], root.level = handlers, level

    def test_info_goes_to_stdout_and_warning_to_stderr(self, capsys):
        # Arrange
        configure_step_logging("INFO")

        # Act
        logging.info("progress")
        logging.warning("something odd")

        # Assert
        captured = capsys.readouterr()
        assert captured.out.strip() == "progress"
        assert captured.err.strip() == "something odd"

    def test_log_level_is_applied(self, capsys):
        # Arrange
        configure_step_logging("WARNING")

        # Act
        logging.info("progress")

        # Assert
        assert capsys.readouterr().out == ""

    def test_swiss_crs_cf_warning_is_ignored_and_other_warnings_stay(self):
        # Arrange
        raster = xr.DataArray(
            np.zeros((2, 2)), dims=("y", "x"), coords={"y": [2.0, 1.0], "x": [1.0, 2.0]}
        )

        # Act & Assert
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            configure_step_logging("INFO")
            raster.rio.write_crs("EPSG:2056")
            with pytest.raises(UserWarning, match="any other warning"):
                warnings.warn("any other warning", UserWarning)
