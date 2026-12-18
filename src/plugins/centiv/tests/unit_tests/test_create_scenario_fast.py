import pytest

# Package import: create_scenario_fast uses relative imports.
from src.plugins.centiv.cgep.create_scenario_fast import Config, ConventionalHydroOnlyError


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
