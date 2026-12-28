"""The Swiss winter half-year net import limit of a CentIv run (Config.winterNetImport)."""

import logging

from .model_year import FULL_YEAR_HOURS

WINTER_NET_IMPORT_TARGET_NAME = "NetImport_WinterHalf_Target"
"""TargetName of the winter half-year net import limit in the database procedure getSwissAnnualTargets."""


class MissingWinterNetImportLimit(ValueError):
    """A full-year run has no winter net import limit from either the playlist or the database."""


def winter_net_import_limit(playlist_limit: float | None, database_target: float | None,
                            timeperiods: int) -> float:
    """Return the winter half-year net import limit of the run in TWh; 0 switches the limit off.

    A run shorter than a full year gets 0. Otherwise a limit set by the playlist replaces the database target.
    Raises MissingWinterNetImportLimit when a full-year run has neither.
    """
    if timeperiods != FULL_YEAR_HOURS:
        logging.warning(f"winterNetImport is set to 0 because timeperiods is {timeperiods}, not {FULL_YEAR_HOURS}")
        return 0
    if playlist_limit is not None:
        logging.info(f"winterNetImport of {playlist_limit} TWh from the playlist replaces the database target "
                     f"of {database_target} TWh")
        return playlist_limit
    if database_target is None:
        raise MissingWinterNetImportLimit(
            f"The playlist sets no winterNetImport and the database holds no {WINTER_NET_IMPORT_TARGET_NAME}, "
            f"so the run has no winter net import limit.")
    return database_target
