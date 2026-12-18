import re

import pytest

# Package import: create_scenario_fast uses relative imports.
from src.plugins.centiv.cgep.create_scenario_fast import Config, ConventionalHydroOnlyError, ExportSettingsError
from src.plugins.centiv.cgep.matrix_handover import SolverSettingsError

INTEGER_SETTINGS = ["continvest_required", "continvestnuclear_required", "contnuclear_required"]
"""Config settings whose False value adds integer variables to the model."""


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


class TestConfigSolverSettings:
    def test_passes_the_model_as_a_matrix_and_rescales_by_default(self) -> None:
        # Arrange: a Config with every field at its default

        # Act
        config = Config()

        # Assert
        assert config.pass_model_to_gurobi_as_matrix is True
        assert config.rescale_model_before_solve is True
        assert config.pause_garbage_collection is True

    def test_rescale_without_the_direct_hand_over_raises(self) -> None:
        # Arrange
        expected_message = ("rescale_model_before_solve = True needs pass_model_to_gurobi_as_matrix = True: "
                            "only the matrix hand-over to Gurobi rescales.")

        # Act & Assert
        with pytest.raises(SolverSettingsError, match=re.escape(expected_message)):
            Config(pass_model_to_gurobi_as_matrix=False, rescale_model_before_solve=True)

    def test_solve_through_pyomo_without_rescaling_is_accepted(self) -> None:
        # Arrange
        pyomo_route = {"pass_model_to_gurobi_as_matrix": False, "rescale_model_before_solve": False}

        # Act
        config = Config(**pyomo_route)

        # Assert
        assert not config.pass_model_to_gurobi_as_matrix

    @pytest.mark.parametrize("integer_setting", INTEGER_SETTINGS)
    def test_matrix_hand_over_of_a_model_with_integer_variables_raises(self, integer_setting: str) -> None:
        # Arrange
        expected_message = (
            f"pass_model_to_gurobi_as_matrix = True needs a model without integer variables, but "
            f"{integer_setting} = False. Set pass_model_to_gurobi_as_matrix = False to solve through Pyomo.")

        # Act & Assert
        with pytest.raises(SolverSettingsError, match=re.escape(expected_message)):
            Config(**{integer_setting: False})

    @pytest.mark.parametrize("integer_setting", INTEGER_SETTINGS)
    def test_model_with_integer_variables_is_accepted_through_pyomo(self, integer_setting: str) -> None:
        # Arrange
        pyomo_route = {"pass_model_to_gurobi_as_matrix": False, "rescale_model_before_solve": False}

        # Act
        config = Config(**pyomo_route, **{integer_setting: False})

        # Assert
        assert getattr(config, integer_setting) is False


class TestConfigExportSettings:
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
