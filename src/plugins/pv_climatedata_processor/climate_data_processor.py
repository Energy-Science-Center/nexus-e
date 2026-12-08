"""The PV climate data module: its settings, and the five steps run in order.

Terms as in the README (Terms).
"""

import dataclasses
import enum
import logging
import os
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import nexus_e_interface

from .definitions import (
    DEFAULT_CLIMATE_SOURCE_YEARS,
    DEFAULT_DATA_SOURCE_SCENARIO,
    DEFAULT_GRID,
    DEFAULT_PRICE_VARIANT,
    DEFAULT_PV_OPTIMIZATION_FOLDER,
    DEFAULT_TARGET_YEARS,
    PRICE_VARIANTS,
    PV_OPTIMIZATION_FOLDERS,
)
from .paths import (
    CLIMATE_FILE_SCENARIO_FIELD,
    DEFAULT_CLIMATE_FILE_TEMPLATE,
    DEFAULT_GRID_DATA_DIR,
    DEFAULT_OUTPUT_DIR,
    DEFAULT_SUBSTATION_SHAPEFILE,
    MODULE_DIR,
    bus_climate_dir,
    grid_bus_table,
)
from .technologies import (
    DEFAULT_TECHNOLOGY,
    TECHNOLOGIES,
    get_technology_key,
)
from .technologies.rooftop import ROOFTOP
from .technologies.profile import (
    TechnologyInputs,
    TechnologyProfile,
)
from .technologies.historic_reference_files import (
    locate_historic_reference,
)
from . import (
    step_01_meteogrid_to_substation as step_01,
    step_02_filter_and_scale as step_02,
    step_03_temporal_downscaling as step_03,
    step_04_nexus_gen_and_profile as step_04,
    step_05_validation as step_05,
)

logger = logging.getLogger(__name__)

BOOLEAN_FIELDS = (
    "export_substation_csv",
    "use_dask",
    "export_to_zengarden",
)


class Step(enum.IntEnum):
    """The five steps, in the order they run.

    Each reads what the one before wrote, so a run can resume from an earlier
    run's output, but never skip a step.
    """

    METEOGRID = 1
    FILTER = 2
    DOWNSCALING = 3
    NEXUS_GEN = 4
    VALIDATION = 5


@dataclass
class Config:
    """The module's settings, as a playlist gives them.

    Each field is described where it is declared, and checked on construction.
    """

    # The steps run: every one from `first_step` to `last_step`, in order
    # (meteogrid, filter, downscaling, nexus_gen, validation). Starting after
    # meteogrid resumes from an earlier run's output.
    first_step: str = "meteogrid"
    last_step: str = "validation"

    # Write the export in ZenGarden's format instead of the standard one (step 04)
    # and validate it (step 05), so `last_step` must be nexus_gen or validation.
    export_to_zengarden: bool = False

    rcp_scenarios: list[str] = field(default_factory=lambda: ["RCP26"])
    years: list[int] = field(default_factory=lambda: list(DEFAULT_TARGET_YEARS))
    data_source_scenario: str = DEFAULT_DATA_SOURCE_SCENARIO

    # The input folders and files, relative to the module folder. Empty means the
    # default inside it (README, Configuration). The folder of the climate files:
    path_climate_data: str = ""
    # The substation shapefile: strgrid2017's substations and their bus voronois.
    path_gis_data: str = ""
    # The folder holding each grid's bus table, `<grid>/nodeCodes_<grid>.xlsx`.
    path_grid_data: str = ""
    # The folder holding rooftop's NewUnits.xlsx.
    path_input_data: str = ""
    # Where every step writes, and the later steps read: one folder per stage
    # inside it. Empty means `output/` in this module's folder.
    path_output: str = ""
    # Each technology's historic reference file, e.g. { agri = "/data/agri.nc" }.
    # One left out uses its `default_historic_reference`. Only technologies this
    # run processes may be named, and those whose file they read (rooftop's for
    # alpine).
    path_technology_references: dict[str, str] = field(default_factory=dict)
    pv_optimization_folder: str = DEFAULT_PV_OPTIMIZATION_FOLDER  # winteropt or ewopt
    price_variant: str = DEFAULT_PRICE_VARIANT  # Low, Reference or High
    # Aggregate each bus's installations into one gen per class, or keep one gen
    # per installation: true or false for every technology, or per technology as
    # { openfield = false }. A technology the table leaves out is aggregated.
    aggregate_pv_generators: bool | dict[str, bool] = True

    # --- Step 01: how the climate grid is read and written -------------------

    # Also write each bus's climate series as a CSV beside its NetCDF file, a copy
    # for people of about the same size. Step 02 reads the NetCDF.
    export_substation_csv: bool = False
    # Read the climate dataset lazily, in chunks, instead of loading it whole.
    # Off means the full array must fit in memory.
    use_dask: bool = True
    # Workers for step 01's dask and step 03's process pool. The default leaves two
    # cores of a twelve-core machine for everything else.
    n_workers: int = 10
    # The chunk shape handed to xarray, dimension name to chunk length. Chunking
    # `time` keeps the whole series out of memory.
    chunk_size: dict[str, int] = field(
        default_factory=lambda: {"time": 2000}
    )
    # The climate file's name inside `path_climate_data`. `{scenario}` becomes the
    # lower-case climate scenario. The default is the CNRM-ALADIN63 run.
    climate_file_template: str = DEFAULT_CLIMATE_FILE_TEMPLATE
    # The source years of each climate scenario, for 2020, 2030, 2040 and 2050 in
    # order. They belong to the climate run, so another climate file needs its own.
    climate_source_years: dict[str, list[int]] = field(
        default_factory=lambda: {
            climate_scenario: list(years)
            for climate_scenario, years in DEFAULT_CLIMATE_SOURCE_YEARS.items()
        }
    )
    # The climate years the bias correction and the winter shares are taken
    # over, as [first, last], both included. Step 01 keeps only the source years,
    # so only those inside count: with the defaults, 2018 alone.
    calibration_years: list[int] = field(default_factory=lambda: [2000, 2020])

    # The transmission grid the gens attach to: a folder of path_grid_data
    # holding its bus table, nodeCodes_<grid>.xlsx.
    grid: str = DEFAULT_GRID

    # --- Technologies ---------------------------------------------------------
    # The technologies to process, by their key in TECHNOLOGIES. What each one is
    # lives there. The playlist only selects.
    technologies: list[str] = field(default_factory=lambda: [DEFAULT_TECHNOLOGY])

    def __post_init__(self) -> None:
        """Check the settings, which the annotations do not enforce.

        A playlist is written by hand, and a wrong value would otherwise run to the
        end and produce results for something other than what was asked.
        """
        self._check_booleans()
        self._check_steps()
        self._check_climate_years()
        self._check_scenarios_and_years()
        self._check_calibration_window()
        self._check_choices()
        self._check_reading()
        self._normalise_technologies()
        self._normalise_technology_references()
        self._normalise_aggregation()

    def _check_booleans(self) -> None:
        """Refuse a boolean setting that is not true or false."""
        for name in BOOLEAN_FIELDS:
            value = getattr(self, name)
            if not isinstance(value, bool):
                raise TypeError(
                    f"{name} must be true or false, got {value!r}"
                )

    def _check_steps(self) -> None:
        """Refuse a backwards step range, or a ZenGarden export no step writes."""
        first = _get_step("first_step", self.first_step)
        last = _get_step("last_step", self.last_step)
        if first > last:
            raise ValueError(
                f"first_step {self.first_step!r} comes after last_step "
                f"{self.last_step!r}"
            )
        # A run that stops before step 04 neither writes nor checks the
        # ZenGarden export, so the setting would be accepted and do nothing.
        if self.export_to_zengarden and last < Step.NEXUS_GEN:
            raise ValueError(
                f"export_to_zengarden needs last_step 'nexus_gen' or "
                f"'validation', got {self.last_step!r}"
            )

    def _check_climate_years(self) -> None:
        """Refuse source or calibration years that are not whole years in order."""
        if not isinstance(self.climate_source_years, dict) or not all(
            isinstance(years, list)
            and all(isinstance(y, int) and not isinstance(y, bool) for y in years)
            for years in self.climate_source_years.values()
        ):
            raise TypeError(
                f"climate_source_years must map each scenario to a list of "
                f"years, got {self.climate_source_years!r}"
            )

        calibration = self.calibration_years
        if not (
            isinstance(calibration, list) and len(calibration) == 2
            and all(isinstance(y, int) and not isinstance(y, bool) for y in calibration)
        ):
            raise TypeError(
                f"calibration_years must be [first, last] as whole numbers, "
                f"got {calibration!r}"
            )
        if calibration[0] > calibration[1]:
            raise ValueError(f"calibration_years ends before it starts: {calibration}")

    def _check_scenarios_and_years(self) -> None:
        """Refuse an unknown climate scenario, or target years that are not whole."""
        if not self.rcp_scenarios:
            raise ValueError("rcp_scenarios must name at least one scenario")
        unknown = [s for s in self.rcp_scenarios if s not in self.climate_source_years]
        if unknown:
            raise ValueError(
                f"Unknown climate scenarios: {unknown}. "
                f"Valid options: {sorted(self.climate_source_years)}"
            )

        if not self.years:
            raise ValueError("years must name at least one target year")
        # isinstance(True, int) is True, so booleans are excluded explicitly.
        non_integer = [
            y for y in self.years if not isinstance(y, int) or isinstance(y, bool)
        ]
        if non_integer:
            raise TypeError(f"years must be whole numbers, got {non_integer!r}")
        # Whether the climate file has data for each target year is not checked here.

    def _check_calibration_window(self) -> None:
        """Refuse calibration years that hold none of a scenario's source years.

        Step 01 keeps only the source years, so step 02 would find no climate
        year to calibrate on. Checked only for a run that includes step 02.
        """
        if not self.runs(Step.FILTER):
            return
        first, last = self.calibration_years
        without_source_year = {
            scenario: years
            for scenario, years in self.climate_source_years.items()
            if scenario in self.rcp_scenarios
            and not any(first <= year <= last for year in years)
        }
        if without_source_year:
            raise ValueError(
                f"calibration_years {self.calibration_years} holds none of the source "
                f"years step 01 keeps, so step 02 has no climate year to calibrate "
                f"on: {without_source_year}"
            )

    def _check_choices(self) -> None:
        """Refuse a price variant or optimisation folder the module does not know."""
        if self.price_variant not in PRICE_VARIANTS:
            raise ValueError(
                f"price_variant must be one of {list(PRICE_VARIANTS)}, got "
                f"{self.price_variant!r}"
            )

        if self.pv_optimization_folder not in PV_OPTIMIZATION_FOLDERS:
            raise ValueError(
                f"pv_optimization_folder must be one of "
                f"{list(PV_OPTIMIZATION_FOLDERS)}, got {self.pv_optimization_folder!r}"
            )

    def _check_reading(self) -> None:
        """Refuse settings with which step 01 cannot read the climate file."""
        # isinstance(True, int) is True, so booleans are excluded explicitly.
        if not isinstance(self.n_workers, int) or isinstance(self.n_workers, bool):
            raise TypeError(f"n_workers must be a whole number, got {self.n_workers!r}")
        if self.n_workers < 1:
            raise ValueError(f"n_workers must be at least 1, got {self.n_workers}")

        # Without the placeholder, every climate scenario would read the same file and
        # write identical, plausible results under its own name.
        if CLIMATE_FILE_SCENARIO_FIELD not in self.climate_file_template:
            raise ValueError(
                f"climate_file_template must contain "
                f"{CLIMATE_FILE_SCENARIO_FIELD!r} so that each scenario reads "
                f"its own file, got {self.climate_file_template!r}"
            )

        if not isinstance(self.chunk_size, dict) or not self.chunk_size:
            raise ValueError(
                f"chunk_size must name at least one dimension, got "
                f"{self.chunk_size!r}"
            )
        bad_chunks = {
            dimension: length
            for dimension, length in self.chunk_size.items()
            if not isinstance(length, int)
            or isinstance(length, bool)
            or length < 1
        }
        if bad_chunks:
            raise ValueError(
                f"chunk_size lengths must be whole numbers of at least 1, got "
                f"{bad_chunks!r}"
            )

    def _normalise_technologies(self) -> None:
        """Replace each named technology by its registry key, refusing repeats."""
        # A bare string would be iterated letter by letter.
        if not isinstance(self.technologies, list):
            raise TypeError(
                f"technologies must be a list, got {self.technologies!r}"
            )
        if not self.technologies:
            raise ValueError("technologies must name at least one technology")
        # One spelling from here on, in the code and in every output.
        self.technologies = [get_technology_key(t) for t in self.technologies]
        # A technology processed twice would overwrite its first output.
        repeated = sorted(
            {t for t in self.technologies if self.technologies.count(t) > 1}
        )
        if repeated:
            raise ValueError(f"technologies names {repeated} more than once")

    def _normalise_technology_references(self) -> None:
        """Key `path_technology_references` by registry key, for this run only."""
        if not isinstance(self.path_technology_references, dict):
            raise TypeError(
                f"path_technology_references must map a technology to a file, got "
                f"{self.path_technology_references!r}"
            )
        by_key: dict[str, str] = {}
        for label, path in self.path_technology_references.items():
            key = get_technology_key(label)
            if key in by_key:
                raise ValueError(
                    f"path_technology_references names {key!r} twice, once "
                    f"as {label!r}"
                )
            by_key[key] = path
        self.path_technology_references = by_key
        # A historic reference no technology of this run reads would look calibrated
        # without being used.
        referenced = set(self._get_referenced_technologies())
        not_read = sorted(set(self.path_technology_references) - referenced)
        if not_read:
            raise ValueError(
                f"path_technology_references names {not_read}, which this run "
                f"neither processes nor reads; technologies is {self.technologies}"
            )
        blank = sorted(
            t for t, path in self.path_technology_references.items()
            if not isinstance(path, str) or not path.strip()
        )
        if blank:
            raise ValueError(
                f"path_technology_references gives no file for {blank}; leave a "
                f"technology out to use its default historic reference"
            )

    def _normalise_aggregation(self) -> None:
        """Key a per-technology `aggregate_pv_generators` by registry key."""
        # Per technology, so one run can aggregate rooftop by class and keep
        # open-field's installations as they are.
        if isinstance(self.aggregate_pv_generators, dict):
            per_technology: dict[str, bool] = {}
            for label, value in self.aggregate_pv_generators.items():
                key = get_technology_key(label)
                if key in per_technology:
                    raise ValueError(
                        f"aggregate_pv_generators names {key!r} twice, once as "
                        f"{label!r}"
                    )
                if not isinstance(value, bool):
                    raise TypeError(
                        f"aggregate_pv_generators.{label} must be true or "
                        f"false, got {value!r}"
                    )
                per_technology[key] = value
            not_run = sorted(set(per_technology) - set(self.technologies))
            if not_run:
                raise ValueError(
                    f"aggregate_pv_generators names {not_run}, which this run "
                    f"does not process; technologies is {self.technologies}"
                )
            self.aggregate_pv_generators = per_technology
        elif not isinstance(self.aggregate_pv_generators, bool):
            raise TypeError(
                f"aggregate_pv_generators must be true or false, or a table of "
                f"technologies, got {self.aggregate_pv_generators!r}"
            )

    def check_inputs(self) -> None:
        """Refuse a grid without a bus table, or a missing historic reference file.

        Called before step 01, so the run stops there rather than hours later.
        """
        grid_data_dir = (
            MODULE_DIR / self.path_grid_data if self.path_grid_data
            else DEFAULT_GRID_DATA_DIR
        )
        if not os.path.isfile(grid_bus_table(grid_data_dir, self.grid)):
            available = sorted(
                p.name for p in Path(grid_data_dir).iterdir()
                if os.path.isfile(grid_bus_table(grid_data_dir, p.name))
            ) if Path(grid_data_dir).is_dir() else []
            raise ValueError(
                f"grid {self.grid!r} has no bus table in {grid_data_dir}; "
                f"grids there: {available}"
            )

        for technology in self._get_referenced_technologies():
            try:
                locate_historic_reference(
                    self.path_technology_references.get(technology),
                    TECHNOLOGIES[technology],
                )
            except (ValueError, FileNotFoundError) as error:
                raise type(error)(f"{technology}: {error}") from None

    def _get_referenced_technologies(self) -> list[str]:
        """Return the technologies whose historic reference files this run reads.

        Each technology processed, then each other one they read, in that order.
        """
        referenced = list(self.technologies)
        for technology in self.technologies:
            for other in TECHNOLOGIES[technology].reads_historic_references_of:
                if other not in referenced:
                    referenced.append(other)
        return referenced

    def runs(self, step: Step) -> bool:
        """Return whether `step` lies between `first_step` and `last_step`."""
        return (
            _get_step("first_step", self.first_step)
            <= step
            <= _get_step("last_step", self.last_step)
        )

    def aggregates(self, technology: str) -> bool:
        """Return whether step 04 aggregates this technology's installations."""
        if isinstance(self.aggregate_pv_generators, dict):
            return self.aggregate_pv_generators.get(technology, True)
        return self.aggregate_pv_generators


def _get_step(setting: str, name: object) -> Step:
    """Return the step a playlist names, or raise a ValueError listing the five."""
    if isinstance(name, str) and name.upper() in Step.__members__:
        return Step[name.upper()]
    raise ValueError(
        f"{setting} must be one of {[step.name.lower() for step in Step]}, "
        f"got {name!r}"
    )


class ClimateDataProcessor(nexus_e_interface.Plugin):
    """Run the five PV climate data steps in order, for each climate scenario."""

    def __init__(
        self,
        parameters: dict[str, Any],
        scenario: nexus_e_interface.Scenario = None,
    ) -> None:
        """Build the module from its playlist section.

        `scenario` is part of the plug-in signature and unused: the climate
        scenarios are this module's own setting, `Config.rcp_scenarios`.
        """
        # Passed straight through: an unknown key is a mistake in the playlist, and
        # must not be dropped silently.
        self.__settings = Config(**parameters)

    @classmethod
    def get_default_parameters(cls) -> dict[str, Any]:
        """Return the module's default parameters, as the plug-in contract requires."""
        return dataclasses.asdict(Config())

    def run(self) -> None:
        """Run the configured range of steps in order, stopping at a failing step."""
        settings = self.__settings
        settings.check_inputs()
        logger.info(
            "Starting ClimateDataProcessor, steps %s to %s",
            settings.first_step, settings.last_step,
        )
        if not settings.runs(Step.METEOGRID):
            logger.info(
                "Resuming at %s: it reads what an earlier run of the steps "
                "before it wrote", settings.first_step,
            )

        if settings.runs(Step.METEOGRID):
            self.map_meteogrid_to_buses()

        if settings.runs(Step.FILTER):
            self.filter_and_scale_climate_data()

        if settings.runs(Step.DOWNSCALING):
            self.downscale_to_hourly_profiles()

        if settings.runs(Step.NEXUS_GEN):
            self.write_gens_and_profiles_tables()

        if settings.runs(Step.VALIDATION):
            self.validate_export()

    def _get_technology_inputs(self) -> TechnologyInputs:
        """Return the files every technology reads besides its own, as configured."""
        settings = self.__settings
        return TechnologyInputs(
            substation_shapefile=Path(
                self._get_module_path(settings.path_gis_data)
                or DEFAULT_SUBSTATION_SHAPEFILE
            ),
            grid_data_dir=Path(
                self._get_module_path(settings.path_grid_data) or DEFAULT_GRID_DATA_DIR
            ),
            rooftop_historic_reference=settings.path_technology_references.get(
                ROOFTOP.key
            ),
        )

    def _get_technologies(self) -> Iterator[tuple[TechnologyProfile, str]]:
        """Yield each technology, bound to the inputs, with its historic reference file.

        The file is located by the rule `Config` checked, so a step reads the file
        that check found.
        """
        inputs = self._get_technology_inputs()
        for key in self.__settings.technologies:
            technology = TECHNOLOGIES[key].bind_inputs(inputs)
            historic_reference_path = locate_historic_reference(
                self.__settings.path_technology_references.get(key), technology
            )
            logger.info(
                "Technology %s, historic reference %s", key, historic_reference_path
            )
            yield technology, historic_reference_path

    def _get_module_path(self, configured: str) -> str:
        """Return a configured path, a relative one resolved against the module folder.

        An empty path stays empty, so the step uses its own default.
        """
        return str(MODULE_DIR / configured) if configured else ""

    def _get_output_root(self) -> str:
        """Return the folder every step writes into and reads back from."""
        return (
            self._get_module_path(self.__settings.path_output)
            or str(DEFAULT_OUTPUT_DIR)
        )

    # The five steps. Steps 01, 04 and 05 take one climate scenario at a time,
    # steps 02 and 03 take them all.

    def map_meteogrid_to_buses(self) -> None:
        """Step 01: average the climate grid over each bus voronoi."""
        settings = self.__settings
        for climate_scenario in settings.rcp_scenarios:
            logger.info("Starting step 01 for %s", climate_scenario)
            step_01.run(step_01.Step01Config(
                climate_scenario=climate_scenario,
                shapefile_path=str(self._get_technology_inputs().substation_shapefile),
                climate_data_dir=(
                    self._get_module_path(settings.path_climate_data)
                    or step_01.DEFAULT_CLIMATE_DATA_DIR
                ),
                output_dir=bus_climate_dir(self._get_output_root(), climate_scenario),
                source_years=list(settings.climate_source_years[climate_scenario]),
                export_substation_csv=settings.export_substation_csv,
                use_dask=settings.use_dask,
                n_workers=settings.n_workers,
                chunk_size=dict(settings.chunk_size),
                climate_file_template=settings.climate_file_template,
            ))
            logger.info("Finished step 01 for %s", climate_scenario)

    def filter_and_scale_climate_data(self) -> None:
        """Step 02: bias-correct the installed orientations, write the climate years."""
        for technology, historic_reference_path in self._get_technologies():
            logger.info("Starting step 02")
            step_02.run(step_02.Step02Config(
                climate_scenarios=list(self.__settings.rcp_scenarios),
                target_years=list(self.__settings.years),
                source_years={
                    climate_scenario: list(years)
                    for climate_scenario, years
                    in self.__settings.climate_source_years.items()
                },
                historic_reference_path=historic_reference_path,
                technology=technology,
                output_root=self._get_output_root(),
                calibration_years=tuple(self.__settings.calibration_years),
            ))
            logger.info("Finished step 02")

    def downscale_to_hourly_profiles(self) -> None:
        """Step 03: reconstruct the hourly profiles from the three-hour blocks."""
        for technology, historic_reference_path in self._get_technologies():
            logger.info("Starting step 03")
            step_03.run(step_03.Step03Config(
                climate_scenarios=list(self.__settings.rcp_scenarios),
                target_years=list(self.__settings.years),
                historic_reference_path=historic_reference_path,
                n_workers=self.__settings.n_workers,
                technology=technology,
                output_root=self._get_output_root(),
            ))
            logger.info("Finished step 03")

    def write_gens_and_profiles_tables(self) -> None:
        """Step 04: write the gens and profiles tables, per climate scenario."""
        settings = self.__settings
        data_source_scenario = str(settings.data_source_scenario)
        for technology, historic_reference_path in self._get_technologies():
            for climate_scenario in settings.rcp_scenarios:
                logger.info("Starting step 04 for %s", climate_scenario)
                step_04.run(step_04.Step04Config(
                    climate_scenario=climate_scenario,
                    data_source_scenario=data_source_scenario,
                    target_years=list(settings.years),
                    export_to_zengarden=settings.export_to_zengarden,
                    pv_optimization_folder=settings.pv_optimization_folder,
                    price_variant=settings.price_variant,
                    aggregate_pv_generators=settings.aggregates(technology.key),
                    input_data_path=self._get_module_path(settings.path_input_data),
                    grid_data_path=self._get_module_path(settings.path_grid_data),
                    grid=settings.grid,
                    substation_shapefile=str(
                        self._get_technology_inputs().substation_shapefile
                    ),
                    historic_reference_path=historic_reference_path,
                    technology=technology,
                    output_root=self._get_output_root(),
                ))
                logger.info("Finished step 04 for %s", climate_scenario)

    def validate_export(self) -> None:
        """Step 05: check that the exported tables agree, per climate scenario."""
        settings = self.__settings
        for technology, historic_reference_path in self._get_technologies():
            for climate_scenario in settings.rcp_scenarios:
                logger.info("Starting step 05 for %s", climate_scenario)
                step_05.run(step_05.Step05Config(
                    climate_scenario=climate_scenario,
                    target_years=list(settings.years),
                    export_to_zengarden=settings.export_to_zengarden,
                    technology=technology,
                    historic_reference_path=historic_reference_path,
                    grid=settings.grid,
                    pv_optimization_folder=settings.pv_optimization_folder,
                    output_root=self._get_output_root(),
                ))
                logger.info("Finished step 05 for %s", climate_scenario)
