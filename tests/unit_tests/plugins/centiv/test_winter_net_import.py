import re

import pytest

from plugins.centiv.cgep.create_scenario_fast import Config
from plugins.centiv.cgep.model_year import FULL_YEAR_HOURS
from plugins.centiv.cgep.winter_net_import import MissingWinterNetImportLimit, winter_net_import_limit

ONE_WEEK_HOURS = 168


class TestWinterNetImportLimit:
    def test_reads_the_database_target_unless_a_playlist_sets_a_limit(self) -> None:
        # Arrange
        playlist_limit = Config().winterNetImport

        # Act
        limit = winter_net_import_limit(playlist_limit, database_target=7.0, timeperiods=FULL_YEAR_HOURS)

        # Assert
        assert limit == 7.0

    def test_a_limit_set_by_the_playlist_replaces_the_database_target(self) -> None:
        # Arrange
        playlist_limit = Config(winterNetImport=5.0).winterNetImport

        # Act
        limit = winter_net_import_limit(playlist_limit, database_target=7.0, timeperiods=FULL_YEAR_HOURS)

        # Assert
        assert limit == 5.0

    def test_a_playlist_limit_of_zero_switches_the_limit_off(self) -> None:
        # Arrange
        playlist_limit = 0.0

        # Act
        limit = winter_net_import_limit(playlist_limit, database_target=7.0, timeperiods=FULL_YEAR_HOURS)

        # Assert
        assert limit == 0

    @pytest.mark.parametrize("playlist_limit", [None, 5.0])
    def test_a_run_shorter_than_a_year_has_no_limit(self, playlist_limit: float | None) -> None:
        # Arrange: the winter half-year exists only in a full-year run

        # Act
        limit = winter_net_import_limit(playlist_limit, database_target=7.0, timeperiods=ONE_WEEK_HOURS)

        # Assert
        assert limit == 0

    def test_a_short_run_needs_no_database_target(self) -> None:
        # Arrange
        database_target = None

        # Act
        limit = winter_net_import_limit(None, database_target, timeperiods=ONE_WEEK_HOURS)

        # Assert
        assert limit == 0

    def test_a_playlist_limit_needs_no_database_target(self) -> None:
        # Arrange
        database_target = None

        # Act
        limit = winter_net_import_limit(5.0, database_target, timeperiods=FULL_YEAR_HOURS)

        # Assert
        assert limit == 5.0

    def test_a_full_year_without_playlist_limit_or_database_target_raises(self) -> None:
        # Arrange
        expected_message = (
            "The playlist sets no winterNetImport and the database holds no NetImport_WinterHalf_Target, "
            "so the run has no winter net import limit."
        )

        # Act & Assert
        with pytest.raises(MissingWinterNetImportLimit, match=re.escape(expected_message)):
            winter_net_import_limit(None, None, timeperiods=FULL_YEAR_HOURS)
