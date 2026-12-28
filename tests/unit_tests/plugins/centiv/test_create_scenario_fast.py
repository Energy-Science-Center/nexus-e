import gc
import re
from pathlib import Path
from unittest.mock import Mock

import pytest

from plugins.centiv.cgep.create_scenario_fast import CentIvModule, Config
from plugins.centiv.cgep.hydro_october_level import InvalidOctoberLevelFraction, OctoberLevelNeedsConventionalHydro
from plugins.centiv.cgep.hydro_reserve import InvalidReserveSetting, ReserveNeedsConventionalHydro
from plugins.centiv.cgep.matrix_handover import SolverSettingsError
from plugins.centiv.cgep.ntc_line_losses import LossesWithSingleElectricNode, WinterImportAfterLossesWithoutLosses
from plugins.centiv.cgep.save_results import ExportSettingsError

INTEGER_SETTINGS = ["continvest_required", "continvestnuclear_required", "contnuclear_required"]
"""Config settings whose False value adds integer variables to the model."""


class TestConfigConventionalHydroOnly:
    @pytest.mark.parametrize(("setting", "expected_error"), [
        ("force_hydro_october_level", OctoberLevelNeedsConventionalHydro),
        ("force_hydro_reserve", ReserveNeedsConventionalHydro),
    ])
    @pytest.mark.parametrize("cascade_level", [0, 7])
    def test_conventional_only_setting_at_a_cascade_level_raises(
        self, setting: str, expected_error: type[ValueError], cascade_level: int,
    ) -> None:
        # Arrange
        expected_message = (
            f"{setting} works only with the conventional hydro model "
            f"(hydro_aggregation_level = -1), not with level {cascade_level}.")

        # Act & Assert
        with pytest.raises(expected_error, match=re.escape(expected_message)):
            Config(hydro_aggregation_level=cascade_level, **{setting: True})

    def test_conventional_only_settings_with_conventional_hydro_are_accepted(self) -> None:
        # Arrange
        hydro_settings = {"force_hydro_october_level": True, "hydro_october_level_fraction": 0.95,
                          "force_hydro_reserve": True}

        # Act
        config = Config(hydro_aggregation_level=-1, **hydro_settings)

        # Assert
        assert config.force_hydro_october_level and config.force_hydro_reserve

    def test_cascade_level_without_conventional_only_settings_is_accepted(self) -> None:
        # Arrange
        cascade_level = 0

        # Act
        config = Config(hydro_aggregation_level=cascade_level)

        # Assert
        assert config.hydro_aggregation_level == cascade_level


class TestConfigOctoberLevelFraction:
    @pytest.mark.parametrize("fraction", [0.95, 1.0])
    def test_accepts_a_share_of_emax(self, fraction: float) -> None:
        # Arrange
        october_settings = {"force_hydro_october_level": True, "hydro_october_level_fraction": fraction}

        # Act
        config = Config(**october_settings)

        # Assert
        assert config.hydro_october_level_fraction == fraction

    @pytest.mark.parametrize("fraction", [None, 0.0, -0.5, 1.2, float("nan")])
    def test_rejects_a_missing_fraction_or_one_outside_zero_to_one(self, fraction: float | None) -> None:
        # Arrange
        expected_message = (
            f"force_hydro_october_level is on, so hydro_october_level_fraction must be above 0 and at most 1 "
            f"(a share of Emax), got {fraction!r}.")

        # Act & Assert
        with pytest.raises(InvalidOctoberLevelFraction, match=re.escape(expected_message)):
            Config(force_hydro_october_level=True, hydro_october_level_fraction=fraction)

    def test_does_not_read_the_fraction_with_the_flag_off(self) -> None:
        # Arrange
        out_of_range_fraction = 1.2

        # Act
        config = Config(force_hydro_october_level=False, hydro_october_level_fraction=out_of_range_fraction)

        # Assert
        assert config.hydro_october_level_fraction == out_of_range_fraction


class TestConfigNtcLineLosses:
    def test_line_losses_with_a_single_electric_node_raises(self) -> None:
        # Arrange
        expected_message = ("force_line_losses_ntc = True needs single_electric_node = False: the single-node CH "
                            "balance sums the border lines itself, without NTC losses.")

        # Act & Assert
        with pytest.raises(LossesWithSingleElectricNode, match=re.escape(expected_message)):
            Config(force_line_losses_ntc=True, single_electric_node=True)

    def test_line_losses_on_a_network_of_several_nodes_are_accepted(self) -> None:
        # Arrange
        multi_node_settings = {"force_line_losses_ntc": True, "single_electric_node": False}

        # Act
        config = Config(**multi_node_settings)

        # Assert
        assert config.force_line_losses_ntc

    def test_winter_import_after_losses_without_losses_raises(self) -> None:
        # Arrange
        expected_message = ("winter_net_import_after_line_losses = True needs force_line_losses_ntc = True: without "
                            "NTC losses, imports are the same before and after them.")

        # Act & Assert
        with pytest.raises(WinterImportAfterLossesWithoutLosses, match=re.escape(expected_message)):
            Config(winter_net_import_after_line_losses=True, force_line_losses_ntc=False)

    def test_winter_import_after_losses_with_losses_is_accepted(self) -> None:
        # Arrange
        after_loss_settings = {"winter_net_import_after_line_losses": True, "force_line_losses_ntc": True}

        # Act
        config = Config(**after_loss_settings)

        # Assert
        assert config.winter_net_import_after_line_losses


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


class TestConfigHydroReserve:
    @pytest.mark.parametrize("integer_setting", INTEGER_SETTINGS)
    def test_reserve_with_integer_variables_raises(self, integer_setting: str) -> None:
        # Arrange: the Pyomo route, so that only the reserve objects to the integer variables
        pyomo_route = {"pass_model_to_gurobi_as_matrix": False, "rescale_model_before_solve": False}
        expected_message = (
            f"force_hydro_reserve needs the duals of a linear program, but {integer_setting} "
            f"= False adds integer variables.")

        # Act & Assert
        with pytest.raises(InvalidReserveSetting, match=re.escape(expected_message)):
            Config(force_hydro_reserve=True, **pyomo_route, **{integer_setting: False})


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
