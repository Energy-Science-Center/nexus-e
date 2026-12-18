import pytest

# Package import: create_scenario_fast uses relative imports.
from src.plugins.centiv.cgep.create_scenario_fast import Config, ExportSettingsError


class TestConfig:
    def test_sets_no_solver_options_unless_a_playlist_does(self) -> None:
        # Arrange: a Config with every field at its default

        # Act
        config = Config()

        # Assert
        assert config.solver_options == {}
        assert config.resolve_solver_options == {}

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
