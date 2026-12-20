import re
from types import ModuleType
from typing import Any

import pytest

import nexus_e.config as config
import nexus_e.simulation as simulation
from nexus_e_interface import Scenario


class RecordingPlugin:
    """Plugin that declares two parameters and keeps the parameters it is given."""

    def __init__(self, parameters: dict, scenario: Scenario):
        self.parameters = parameters

    def run(self) -> dict[str, Any]:
        return {}

    @classmethod
    def get_default_parameters(cls) -> dict:
        return {"timeperiods": 8760, "resolution_in_days": 8}


@pytest.fixture
def factory_with_recording_plugin(monkeypatch: pytest.MonkeyPatch) -> simulation.CorePluginFactory:
    """Return a factory whose every module name loads RecordingPlugin."""
    plugin_module = ModuleType("any_plugin_module")
    plugin_module.NexusePlugin = RecordingPlugin
    monkeypatch.setattr(simulation.importlib, "import_module", lambda name: plugin_module)
    settings = config.Config()
    settings.modules.commons = {"resolution_in_days": 1, "any_commons_key_of_another_module": 0}
    return simulation.CorePluginFactory(settings)


class TestCorePluginFactory:
    def test_raise_when_the_playlist_gives_a_parameter_the_module_does_not_know(
        self, factory_with_recording_plugin: simulation.CorePluginFactory
    ):
        # Arrange
        module_config = config.Module(
            name="any_module", parameters={"timeperiods": 168, "any_misspelt_key": 1}
        )
        expected_message = (
            "Module 'any_module' does not accept the playlist parameters ['any_misspelt_key']. "
            "Known parameters: ['resolution_in_days', 'timeperiods']"
        )

        # Act & Assert
        with pytest.raises(simulation.UnknownParameter, match=re.escape(expected_message)):
            factory_with_recording_plugin.get_module(module_config)

    def test_drop_a_commons_key_that_only_another_module_uses(
        self, factory_with_recording_plugin: simulation.CorePluginFactory
    ):
        # Arrange
        module_config = config.Module(name="any_module", parameters={})

        # Act
        module = factory_with_recording_plugin.get_module(module_config)

        # Assert
        assert module.parameters == {"resolution_in_days": 1}

    def test_let_the_playlist_override_a_commons_value(
        self, factory_with_recording_plugin: simulation.CorePluginFactory
    ):
        # Arrange
        module_config = config.Module(
            name="any_module", parameters={"resolution_in_days": 2, "timeperiods": 168}
        )

        # Act
        module = factory_with_recording_plugin.get_module(module_config)

        # Assert
        assert module.parameters == {"resolution_in_days": 2, "timeperiods": 168}
