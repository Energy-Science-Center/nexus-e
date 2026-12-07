import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).parents[4]
MODULES = [
    "wind_data_processor",
    "common.wind_cf",
    "common.wind_config",
    "common.wind_constants",
    "common.wind_step_logging",
    "preprocessing.step01_wind_masks",
    "nexus_input.wind_matching_validation",
    "preprocessing.step04_wind_municipality_cap",
    "preprocessing.step03_wind_municipality_csv_to_nc",
    "common.wind_municipality_nc",
    "common.wind_municipality_summary",
    "nexus_input.step06_wind_node_nc",
    "nexus_input.step07_wind_node_nc_to_nexuse",
    "nexus_input.wind_placement_municipality_summary",
    "preprocessing.step02_wind_raster_cap",
    "nexus_input.step05_wind_turbine_placement",
    "tools.step10_wind_capacity_potential",
    "tools.step11_wind_node_nc_comparison",
    "tools.step09_wind_node_nc_plots",
    "tools.step08_wind_node_nc_summary",
]


class TestImport:

    def test_import_leaves_the_root_logger_unchanged(self):
        # Arrange: a fresh interpreter, so no other test has configured logging yet. It prints
        # each module with the number of root handlers after importing it.
        script = "import importlib, logging\n" + "".join(
            f"importlib.import_module('src.plugins.wind_processing.{module}')\n"
            f"print('{module}', len(logging.getLogger().handlers))\n"
            for module in MODULES
        )

        # Act
        result = subprocess.run(
            [sys.executable, "-c", script],
            cwd=REPO_ROOT, capture_output=True, text=True, check=True,
        )

        # Assert
        assert result.stdout.split() == [
            value for module in MODULES for value in (module, "0")
        ]
