"""Step 04: write the gens and profiles tables Nexus-e reads, for one climate scenario.

The installations are aggregated into gens (`gens_aggregation`), priced
(`gens_costs`) and written (`gens_table`, `profiles_table`). Terms as in the
README (Terms).
"""

import logging
import os
from collections.abc import Collection
from dataclasses import dataclass

from .gens_aggregation import GENS_FILE, INSTALLATIONS_FILE, aggregate_to_gens
from .gens_costs import read_gens_costs
from .gens_table import read_gen_defaults, write_gens_table
from .grids import (
    read_grid_buses,
    attach_input_buses,
)
from .paths import (
    CONFIGURATION_DATA_DIR,
    GRID_DATA_DIR,
    INPUT_DATA_DIR,
    MODULE_DIR,
    diagnostics_dir,
    export_output_dir,
    run_folder,
)
from .profiles_table import read_profile_defaults, write_profiles_table
from .technologies.profile import (
    TechnologyProfile,
)
from .technologies.historic_reference_files import (
    locate_historic_reference,
)

logger = logging.getLogger(__name__)

@dataclass
class Step04Config:
    """Everything one run of this step needs, for one climate scenario.

    `base_dir` holds the input data. `output_root` holds step 03's output and
    receives this step's.
    """

    climate_scenario: str
    data_source_scenario: str
    target_years: list[int]
    export_to_zengarden: bool
    pv_optimization_folder: str
    price_variant: str
    aggregate_pv_generators: bool
    output_root: str
    # Empty means the default inside `base_dir`, filled in on construction.
    input_data_path: str
    grid_data_path: str
    # The grid the gens attach to, with its bus table
    # `<grid_data_path>/<grid>/nodeCodes_<grid>.xlsx`.
    grid: str
    # strgrid2017's substations, whose coordinates place an input bus in a bus
    # voronoi of another grid.
    substation_shapefile: str
    # The technology's historic reference file as declared, None for its default.
    # Some technologies read their installations from it.
    historic_reference_path: str | None
    technology: TechnologyProfile
    base_dir: str = str(MODULE_DIR)

    def __post_init__(self) -> None:
        """Fill each input path left empty with its default inside `base_dir`."""
        if not self.input_data_path:
            self.input_data_path = os.path.join(
                self.base_dir,
                INPUT_DATA_DIR,
                self.data_source_scenario,
                self.pv_optimization_folder,
            )
        if not self.grid_data_path:
            self.grid_data_path = os.path.join(self.base_dir, GRID_DATA_DIR)


class ExportContext:
    """One run's config, and the paths step 04 derives from it.

    It creates no folder: each is created just before something is written to it.
    """

    def __init__(self, config: Step04Config) -> None:
        """Derive the run folder, and the paths of the export and the diagnostics."""
        self.config = config
        if config.export_to_zengarden:
            logger.info("ZenGarden export mode enabled")

        # The historic reference file names the run folder, and some technologies
        # read their installations from it.
        self.historic_reference_path = locate_historic_reference(
            config.historic_reference_path, config.technology
        )
        self.run_folder = run_folder(
            config.technology.key, self.historic_reference_path
        )
        self.output_dir = export_output_dir(
            config.output_root,
            config.grid,
            self.run_folder,
            config.climate_scenario,
            config.target_years,
            config.pv_optimization_folder,
            config.export_to_zengarden,
        )
        self.config_dir = os.path.join(config.base_dir, CONFIGURATION_DATA_DIR)

        # In the output tree, never beside NewUnits.xlsx, so the input tree can stay
        # read-only and shared.
        self.diagnostics_dir = diagnostics_dir(
            config.output_root, config.grid, self.run_folder, config.climate_scenario
        )
        self.installations_file = os.path.join(self.diagnostics_dir, INSTALLATIONS_FILE)
        self.gens_file = os.path.join(
            self.diagnostics_dir, GENS_FILE
        )

    def attach_input_buses(self, input_buses: Collection[str]) -> dict[str, str]:
        """Return the bus of the run's grid each strgrid2017 input bus attaches to."""
        return attach_input_buses(
            input_buses, grid_data_dir=self.config.grid_data_path,
            grid=self.config.grid,
            substation_shapefile=self.config.substation_shapefile,
        )

    def read_grid_buses(self) -> set[str]:
        """Return the names of the buses of the run's grid."""
        return read_grid_buses(self.config.grid_data_path, self.config.grid)

    def create_output_dir(self) -> str:
        """Create the export folder, and return it.

        Called just before writing, so a context that is only inspected creates nothing.
        """
        os.makedirs(self.output_dir, exist_ok=True)
        return self.output_dir

    def create_diagnostics_dir(self) -> str:
        """Create the diagnostics folder, and return it."""
        os.makedirs(self.diagnostics_dir, exist_ok=True)
        return self.diagnostics_dir


def run(config: Step04Config) -> None:
    """Write the gens and profiles tables for one climate scenario."""
    logger.info(
        "Starting Nexus PV Pipeline: scenario %s, target years %s",
        config.climate_scenario, config.target_years,
    )
    ctx = ExportContext(config)
    # Handed on directly, so a failed aggregation cannot be covered by an earlier
    # run's gens.
    gens = aggregate_to_gens(ctx)
    write_gens_table(
        ctx, gens,
        read_gens_costs(ctx.config_dir, config.price_variant),
        read_gen_defaults(ctx.config_dir, config.technology.key),
    )
    write_profiles_table(ctx, gens, read_profile_defaults(ctx.config_dir))
