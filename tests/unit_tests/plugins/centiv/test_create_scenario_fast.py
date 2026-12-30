import gc
import re
from pathlib import Path
from unittest.mock import Mock

import pytest

from plugins.centiv.cgep.create_scenario_fast import CentIvModule, Config
from plugins.centiv.cgep.matrix_handover import SolverSettingsError

INTEGER_SETTINGS = ["continvest_required", "continvestnuclear_required", "contnuclear_required"]
"""Config settings whose False value adds integer variables to the model."""


class TestConfigSolverSettings:
    def test_default_threads_match_the_cores_of_the_euler_script(self) -> None:
        # Arrange
        euler_script = Path(__file__).parents[4] / "euler_run.sbatch"
        cores = re.search(r"^#SBATCH --cpus-per-task=(\d+)$", euler_script.read_text(encoding="utf-8"), re.MULTILINE)

        # Act
        config = Config()

        # Assert
        assert cores is not None
        assert config.threads == int(cores.group(1)) == 16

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


def centiv_module_whose_optimization(get_optimization: Mock) -> CentIvModule:
    """Return a CentIvModule without database: every DataImport step is a mock, GetOptimization as given."""
    centiv_module = CentIvModule.__new__(CentIvModule)
    centiv_module.config = Config()
    centiv_module._CentIvModule__data_context = Mock()
    centiv_module.model = Mock(GetOptimization=get_optimization)
    return centiv_module


class TestRunRestoresGarbageCollection:
    def test_enables_the_collector_again_after_an_error(self) -> None:
        # Arrange
        gc.enable()
        def pause_then_fail(config: Config) -> None:
            gc.disable()
            raise RuntimeError("any error inside the build")
        sut = centiv_module_whose_optimization(Mock(side_effect=pause_then_fail))

        # Act
        with pytest.raises(RuntimeError, match="any error inside the build"):
            sut.run()

        # Assert
        assert gc.isenabled()

    def test_leaves_a_collector_that_was_off_off(self) -> None:
        # Arrange
        gc.disable()
        sut = centiv_module_whose_optimization(Mock())

        # Act
        try:
            sut.run()
            collector_enabled = gc.isenabled()
        finally:
            gc.enable()

        # Assert
        assert not collector_enabled
