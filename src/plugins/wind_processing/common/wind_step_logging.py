"""
Module: wind_step_logging
Author: Jara Späte

Description:
Logging setup of the wind processing step scripts.
"""

import logging
import sys
import warnings


def configure_step_logging(level: str, log_format: str = "%(message)s") -> None:
    """Send log records below WARNING to stdout and WARNING and above to stderr.

    The orchestrator logs a step's stdout as INFO and its stderr as WARNING. The pyproj warning
    that the Swiss oblique Mercator CRS (EPSG:2056) loses one parameter in the CF metadata of a
    raster is dropped: the CRS itself is kept and no value changes.
    """
    warnings.filterwarnings(
        "ignore", message="angle from rectified to skew grid parameter lost", category=UserWarning
    )
    formatter = logging.Formatter(log_format)
    info_handler = logging.StreamHandler(sys.stdout)
    info_handler.addFilter(lambda record: record.levelno < logging.WARNING)
    warning_handler = logging.StreamHandler(sys.stderr)
    warning_handler.setLevel(logging.WARNING)
    for handler in (info_handler, warning_handler):
        handler.setFormatter(formatter)
    root = logging.getLogger()
    root.handlers = [info_handler, warning_handler]
    root.setLevel(level)
