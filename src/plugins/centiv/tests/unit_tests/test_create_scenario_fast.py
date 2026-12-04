# Package import: create_scenario_fast uses relative imports.
from src.plugins.centiv.cgep.create_scenario_fast import Config


class TestConfig:
    def test_sets_no_solver_options_unless_a_playlist_does(self) -> None:
        # Arrange: a Config with every field at its default

        # Act
        config = Config()

        # Assert
        assert config.solver_options == {}
        assert config.resolve_solver_options == {}
