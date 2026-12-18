# Package import: create_scenario_fast uses relative imports.
import pytest
from src.plugins.centiv.cgep.create_scenario_fast import Config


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
