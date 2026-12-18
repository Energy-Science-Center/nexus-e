import pytest

# Package import: create_scenario_fast uses relative imports.
from src.plugins.centiv.cgep.create_scenario_fast import Config, ConventionalHydroOnlyError, ExportSettingsError


class TestHydroLevel:
    @pytest.mark.parametrize("setting", ["force_hydro_october_level", "force_hydro_reserve"])
    @pytest.mark.parametrize("cascade_level", [0, 7])
    def test_conventional_only_setting_at_a_cascade_level_raises(self, setting: str, cascade_level: int) -> None:
        # Arrange / Act / Assert
        with pytest.raises(ConventionalHydroOnlyError, match=f"not with level {cascade_level}"):
            Config(hydro_aggregation_level=cascade_level, **{setting: True})

    def test_conventional_only_settings_with_conventional_hydro_are_accepted(self) -> None:
        # Arrange / Act
        config = Config(hydro_aggregation_level=-1, force_hydro_october_level=True, force_hydro_reserve=True)

        # Assert
        assert config.force_hydro_october_level and config.force_hydro_reserve

    def test_cascade_level_without_conventional_only_settings_is_accepted(self) -> None:
        # Arrange / Act
        config = Config(hydro_aggregation_level=0)

        # Assert
        assert config.hydro_aggregation_level == 0


class TestConfig:
    def test_rescale_without_matrix_handover_raises(self) -> None:
        # Arrange / Act / Assert
        with pytest.raises(ValueError, match="matrix_handover"):
            Config(rescale_matrix=True)

    def test_rescale_with_matrix_handover_is_accepted(self) -> None:
        # Arrange / Act
        config = Config(rescale_matrix=True, matrix_handover=True)

        # Assert
        assert config.rescale_matrix

    def test_writes_excel_unless_a_playlist_switches_it_off(self) -> None:
        # Arrange: a Config with every field at its default

        # Act
        config = Config()

        # Assert
        assert config.export_excel is True

    @pytest.mark.parametrize("switched_off", ["export_parquet", "export_raw_model_details"])
    def test_refuses_to_drop_excel_without_the_other_copies(self, switched_off: str) -> None:
        # Arrange
        export_settings = {"export_excel": False, switched_off: False}

        # Act & Assert
        with pytest.raises(ExportSettingsError):
            Config(**export_settings)
