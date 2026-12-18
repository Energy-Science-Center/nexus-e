from pathlib import Path
from unittest.mock import Mock

import pytest
import src.nexus_e.config as config
import src.nexus_e.simulation as simulation


def get_default_test_config() -> config.Config:
    return config.Config()

class TestSimulationModule:
        
    def test_raise_exception_when_unknown_module_is_demanded(self):
        # Arrange
        module_config = config.Module(name=None, parameters={})
        test_config = get_default_test_config()
        sut = simulation.CorePluginFactory(test_config)

        # Assert
        with pytest.raises(simulation.UnknownModule, match="None"):
            # Act
            sut.get_module(module_config)


class TestCentivExcelFiles:
    @pytest.mark.parametrize("excel_reader", ["postprocess", "update_investments"])
    def test_refuses_a_playlist_whose_module_reads_the_missing_excel_files(self, excel_reader: str) -> None:
        # Arrange
        playlist = [config.Module(name="centiv", parameters={"export_excel": False}),
                    config.Module(name=excel_reader)]

        # Act & Assert
        with pytest.raises(simulation.MissingExcelFiles):
            simulation.check_centiv_excel_files(playlist, commons={})

    def test_reads_the_switch_from_the_common_parameters_too(self) -> None:
        # Arrange
        playlist = [config.Module(name="centiv"), config.Module(name="postprocess")]

        # Act & Assert
        with pytest.raises(simulation.MissingExcelFiles):
            simulation.check_centiv_excel_files(playlist, commons={"export_excel": False})

    @pytest.mark.parametrize("playlist", [
        pytest.param([config.Module(name="centiv"), config.Module(name="postprocess")],
                     id="excel_written_by_default"),
        pytest.param([config.Module(name="centiv", parameters={"export_excel": False})],
                     id="no_module_reads_the_excel_files"),
    ])
    def test_accepts_a_playlist_without_the_conflict(self, playlist: list[config.Module]) -> None:
        # Arrange: the playlist comes from the parametrization

        # Act & Assert: no exception
        simulation.check_centiv_excel_files(playlist, commons={})

    def test_stops_the_simulation_before_its_first_module(self, monkeypatch: pytest.MonkeyPatch,
                                                          tmp_path: Path) -> None:
        # Arrange: run() writes config.toml and the results folder to the working directory
        monkeypatch.chdir(tmp_path)
        playlist = [config.Module(name="centiv", parameters={"export_excel": False}),
                    config.Module(name="postprocess")]
        monkeypatch.setattr(config, "load_playlist", lambda playlist_name: playlist)
        module_factory = Mock()
        sut = simulation.Simulation(get_default_test_config())

        # Act & Assert
        with pytest.raises(simulation.MissingExcelFiles):
            sut.run(module_factory)
        module_factory.get_module.assert_not_called()
