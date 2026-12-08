"""Export finished Nexus-e results to external data models; currently the
CROSS data model of the SWEET CoSi cross-model comparison.

The plugin reads finished, postprocessed result schemas from the output
database server and writes one submission table, as csv and/or parquet,
ready for upload to CROSSHub. Every output row is a CrossVariable, so the
output format is typed rather than implicit in DataFrame column names.
Usage: the python-workflow-modules page of the project wiki.

Failure contract: no silent fallbacks. A missing schema, table, year column,
mapping entry or vocabulary identifier raises rather than producing a quietly
incomplete file.
"""

import logging
from pathlib import Path

from nexus_e_interface.plugin import Plugin
from nexus_e_interface.scenario import Scenario

from .exporter import (
    Config,
    ConfigurationError,
    Format,
    ResultsExporter,
    Run,
)


class NexusePlugin(Plugin):
    """Export finished Nexus-e results; export_format selects the target.

    The class name is mandated by the nexus_e_interface.Plugin ABC. The
    `scenario` argument is accepted for interface compatibility and stored,
    but unused: this plugin reads the result schemas named in its runs
    configuration, not the pipeline's scenario database.
    """

    def __init__(self, parameters: dict, scenario: Scenario = None):
        """Validate the playlist parameters and prepare both engine URLs."""
        self.settings = Config(**parameters)
        self.scenario = scenario
        if not self.settings.scenario_group:
            raise ConfigurationError("export_results: scenario_group is required.")
        if not self.settings.results_folder:
            raise ConfigurationError(
                "export_results: results_folder is empty; it is injected by "
                "CoreModuleFactory — run the plugin through a playlist."
            )
        if not self.settings.runs:
            raise ConfigurationError(
                "export_results: no runs configured. Add at least one "
                "[[modules.parameters.runs]] entry naming a result schema."
            )
        try:
            self.runs = [Run(**entry) for entry in self.settings.runs]
        except TypeError as error:
            raise ConfigurationError(
                f"export_results: each [[modules.parameters.runs]] entry needs "
                f"exactly the keys schema, input_database, scenario_name, "
                f"scenario_variant and year. Original error: {error}"
            ) from error
        logging.getLogger("mysql.connector").setLevel(logging.WARNING)
        self._output_engine_url = (
            f"mysql+mysqlconnector://{self.settings.user}:"
            f"{self.settings.password}@{self.settings.host}:"
            f"{self.settings.port}/"
        )
        self._input_engine_url = (
            f"mysql+mysqlconnector://{self.settings.input_user}:"
            f"{self.settings.input_password}@{self.settings.input_host}:"
            f"{self.settings.input_port}/"
        )

    @classmethod
    def get_default_parameters(cls) -> dict:
        """Expose the Config defaults, as the Plugin interface requires."""
        return Config().__dict__

    def run(self) -> None:
        """Dispatch to the exporter selected by export_format and run it."""
        if self.settings.export_format == Format.CROSS:
            from .cross import CrossExporter

            exporter: ResultsExporter = CrossExporter(
                settings=self.settings,
                runs=self.runs,
                data_folder=Path(__file__).parent / "cross_data",
                output_engine_url=self._output_engine_url,
                input_engine_url=self._input_engine_url,
            )
        else:
            raise ConfigurationError(
                f"export_results: no exporter implements format "
                f"{self.settings.export_format.value!r}; available: "
                f"{[f.value for f in Format]}."
            )
        exporter.export_all_variables()
        if self.settings.graph_files:
            from .pathfinder_graphs import (
                PathfinderGraphs,
            )

            PathfinderGraphs(
                settings=self.settings, runs=self.runs, engine_url=self._output_engine_url
            ).export_all()
