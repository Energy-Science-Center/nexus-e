"""Loading helpers for the `pv_climatedata_processor` step scripts, and
builders for their configurations.

The five step scripts are named `step_01_…` to `step_05_…`, so they are
valid module names, and they are imported through the package, as
`climate_data_processor` imports them. Each takes its configuration as an
argument to `run`, so importing one starts nothing.
"""

import dataclasses
import importlib
import os
from pathlib import Path
from types import ModuleType, SimpleNamespace

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from src.plugins.pv_climatedata_processor.gens_costs import ClassCosts, GensCosts
from src.plugins.pv_climatedata_processor.paths import (
    DEFAULT_ROOFTOP_HISTORIC_REFERENCE,
    DEFAULT_SUBSTATION_SHAPEFILE,
    MODULE_DIR,
)
from src.plugins.pv_climatedata_processor.technologies import (
    TECHNOLOGIES,
)
from src.plugins.pv_climatedata_processor.technologies import historic_reference_files
from src.plugins.pv_climatedata_processor.technologies.profile import TechnologyProfile
from src.plugins.pv_climatedata_processor.technologies.rooftop import (
    ROOFTOP_GENERATOR_NAMES,
)
from src.plugins.pv_climatedata_processor.step_02_filter_and_scale import Step02Config
from src.plugins.pv_climatedata_processor.step_03_temporal_downscaling import Step03Config
from src.plugins.pv_climatedata_processor.step_04_nexus_gen_and_profile import Step04Config
from src.plugins.pv_climatedata_processor.step_05_validation import Step05Config

PACKAGE = "src.plugins.pv_climatedata_processor"


@pytest.fixture(autouse=True)
def rooftop_default_reference(
    monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory
) -> Path:
    """Return rooftop's default historic reference, an empty stand-in no test opens.

    The real file is not in the repository, so each test locates historic
    references in a module folder of its own that holds the stand-in.
    """
    module_dir = tmp_path_factory.mktemp("module")
    reference = module_dir / DEFAULT_ROOFTOP_HISTORIC_REFERENCE
    reference.parent.mkdir(parents=True)
    reference.touch()
    monkeypatch.setattr(historic_reference_files, "MODULE_DIR", module_dir)
    return reference


def load_step(module_name: str) -> ModuleType:
    """Import one step module through the package and return it."""
    return importlib.import_module(f"{PACKAGE}.{module_name}")


@pytest.fixture(scope="session")
def step_01() -> ModuleType:
    """The meteogrid-to-substation step."""
    return load_step("step_01_meteogrid_to_substation")


@pytest.fixture(scope="session")
def step_02() -> ModuleType:
    """The filter-and-scale step."""
    return load_step("step_02_filter_and_scale")


@pytest.fixture(scope="session")
def step_03() -> ModuleType:
    """The temporal-downscaling step."""
    return load_step("step_03_temporal_downscaling")


@pytest.fixture(scope="session")
def step_04() -> ModuleType:
    """The generator-and-profile step."""
    return load_step("step_04_nexus_gen_and_profile")


@pytest.fixture(scope="session")
def step_05() -> ModuleType:
    """The validation step."""
    return load_step("step_05_validation")


# The step configurations have no defaults: `Config` defines the run settings.
# The builders below give a test values for the settings it does not name, so
# it states only what it is about. Plain functions, imported by the tests.

ROOFTOP = TECHNOLOGIES["rooftop"]
# Inside a file, so a test that forgets to name its output root cannot read
# or write anything there.
TEST_OUTPUT_ROOT = os.path.join(os.devnull, "output")
CALIBRATION_YEARS = (2000, 2020)


def step_02_config(**settings) -> Step02Config:
    """A `Step02Config` with `settings`, and test values for the rest."""
    values = {
        "climate_scenarios": ["RCP26"],
        "target_years": [2020, 2030, 2040, 2050],
        "source_years": {
            "RCP26": [2018, 2030, 2039, 2052],
            "RCP45": [2018, 2029, 2039, 2051],
            "RCP85": [2018, 2032, 2039, 2051],
        },
        "historic_reference_path": None,
        "technology": ROOFTOP,
        "output_root": TEST_OUTPUT_ROOT,
        "calibration_years": CALIBRATION_YEARS,
    }
    return Step02Config(**{**values, **settings})


def step_03_config(**settings) -> Step03Config:
    """A `Step03Config` with `settings`, and test values for the rest."""
    values = {
        "climate_scenarios": ["RCP26"],
        "target_years": [2030, 2040, 2050],
        "output_root": TEST_OUTPUT_ROOT,
        "historic_reference_path": None,
        "n_workers": 1,
        "technology": ROOFTOP,
    }
    return Step03Config(**{**values, **settings})


def step_04_config(**settings) -> Step04Config:
    """A `Step04Config` with `settings`, and test values for the rest.

    The output root defaults to `output` inside the test's `base_dir`, or to
    `TEST_OUTPUT_ROOT` when the test names no `base_dir`.
    """
    output_root = (
        os.path.join(settings["base_dir"], "output") if "base_dir" in settings
        else TEST_OUTPUT_ROOT
    )
    values = {
        "data_source_scenario": "2009",
        "target_years": [2050],
        "export_to_zengarden": False,
        "pv_optimization_folder": "winteropt",
        "price_variant": "Reference",
        "aggregate_pv_generators": True,
        "output_root": output_root,
        "input_data_path": "",
        "grid_data_path": "",
        "grid": "strgrid2017",
        "substation_shapefile": str(DEFAULT_SUBSTATION_SHAPEFILE),
        "historic_reference_path": None,
        "technology": ROOFTOP,
    }
    return Step04Config(**{**values, **settings})


def step_05_config(**settings) -> Step05Config:
    """A `Step05Config` with `settings`, and test values for the rest."""
    values = {
        "climate_scenario": "RCP26",
        "target_years": [2050],
        "export_to_zengarden": False,
        "technology": ROOFTOP,
        "historic_reference_path": None,
        "grid": "strgrid2017",
        "pv_optimization_folder": "winteropt",
        "output_root": TEST_OUTPUT_ROOT,
    }
    return Step05Config(**{**values, **settings})


def no_default(**contract) -> TechnologyProfile:
    """A technology whose file lives outside the module, as agri's will."""
    fields = dict(
        key="synthetic",
        default_historic_reference=None,
        required_dims=("unit", "time"),
        required_vars=("Wp",),
        optional_vars=(),
        wp_dims=("unit",),
        aliases=(),
    )
    fields.update(contract)
    return dataclasses.replace(TECHNOLOGIES["rooftop"], **fields)


# Step 04's builders: the inputs its gens and profiles tables are written
# from, built inside a test's tmp_path. Plain functions and constants, imported
# by the tests of `gens_aggregation`, `gens_costs`, `gens_table`,
# `profiles_table` and step 05.


class InstallationsFromNames(dict):
    """The records rooftop's loader would have built, read back from the names.

    For the tests that build an aggregate by hand: they list rooftop member
    names, and this supplies what the aggregation would have recorded for
    each. A name rooftop's grammar refuses raises `ValueError`, as a member
    the run never loaded does.
    """

    def __missing__(self, gen_name: str) -> dict:
        return ROOFTOP_GENERATOR_NAMES.parse(gen_name)


def build_gens_costs(
    lookup: dict, currency: str = "CHF", fom_rate: float = 0.02, wacc: float = 0.05,
    chf_to_eur: float = 1.0,
) -> GensCosts:
    """Prices by class and year, each class in `currency` with one O&M rate and WACC.

    Built directly, without the configuration CSVs `read_gens_costs` reads,
    which take no part in the calculations under test.
    """
    return GensCosts(
        class_costs={
            pv_class: ClassCosts(costs, currency, fom_rate, wacc)
            for pv_class, costs in lookup.items()
        },
        price_variant="Reference",
        eur_per_currency={"CHF": chf_to_eur, "EUR": 1.0},
        lifetime=30,
    )


REAL_CONFIGURATION = MODULE_DIR / "configuration_data"


# Rooftop's run from its default reference, as `run_folder` names it.
ROOFTOP_RUN = os.path.join("rooftop", "2016_flat_ew_optimized")


def profile_dir(tmp_path: Path) -> Path:
    """The profile folder `write_profiles_table` derives for RCP26 in 2030."""
    folder = tmp_path / "03_temporal_downscaling" / ROOFTOP_RUN / "RCP26" / "artificial_2030"
    folder.mkdir(parents=True, exist_ok=True)
    return folder


def write_profile(folder: Path, columns: dict, bus: str = "Test_Bus_220") -> None:
    """One bus profile file, a full non-leap year of constant values."""
    times = pd.date_range("2015-01-01 00:00", "2015-12-31 23:00", freq="h")
    xr.Dataset(
        {
            name: ("timestamp", np.full(len(times), value))
            for name, value in columns.items()
        },
        coords={"timestamp": times},
    ).to_netcdf(folder / f"{bus}.nc")


# As the committed pv_profile_defaults.csv gives them.
PROFILE_DEFAULTS = {"Country": "CH", "Type": "SolarGen", "Resolution": 1, "Unit": "MWh"}


def profile_context(tmp_path: Path) -> SimpleNamespace:
    """The context `write_profiles_table` reads, everything inside tmp_path."""
    output_dir = tmp_path / "out"
    output_dir.mkdir(exist_ok=True)
    return SimpleNamespace(
        config=SimpleNamespace(
            technology=TECHNOLOGIES["rooftop"],
            target_years=[2030],
            climate_scenario="RCP26",
            base_dir=str(tmp_path),
            output_root=str(tmp_path),
            export_to_zengarden=False,
        ),
        run_folder=ROOFTOP_RUN,
        output_dir=str(output_dir),
        # The stages create the export directory immediately before writing.
        create_output_dir=lambda: str(output_dir),
    )


# The generator defaults the gens table tests write with.
GEN_DEFAULTS = {
    "GenType": "PV",
    "Technology": "RoofPV",
    "Country": "CH",
    "EndYearOffset": 30,
    "Pmin": 0.0,
    "UnitType": "PV",
    "CandidateUnit": 0,
    "status": "new",
    "VOM_Cost": 0.0,
    "GenEffic": 1.0,
    "CO2Rate": 0.0,
    "FuelType": "Solar",
    "CO2Type": "CO2",
    "Qmax": 0.0,
    "Qmin": 0.0,
    "InvCost_E": 0.0,
    "InvCost_Charge": 0.0,
    "StartCost": 0.0,
    "TotVarCost": 0.0,
    "RU": 0.0,
    "RD": 0.0,
    "RU_start": 0.0,
    "RD_shutd": 0.0,
    "UT": 0,
    "DT": 0,
    "Pini": 0.0,
    "Tini": 0.0,
    "meanErrorForecast24h": 0.0,
    "sigmaErrorForecast24h": 0.0,
}


def generator_context(tmp_path: Path, buses: dict) -> SimpleNamespace:
    """The context `write_gens_table` reads, everything inside tmp_path.

    `buses` maps bus name to Swissgrid node code, written to strgrid2017's
    node table.
    """
    grid_dir = tmp_path / "grid_data"
    (grid_dir / "strgrid2017").mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        [
            {
                "NodeId": name,
                "AfemNodeNum": number,
                "NodeCode": code,
                "CantonCode": "ZH",
            }
            for number, (name, code) in enumerate(buses.items(), start=1)
        ]
    ).to_excel(grid_dir / "strgrid2017" / "nodeCodes_strgrid2017.xlsx", index=False)

    output_dir = tmp_path / "out"
    output_dir.mkdir(exist_ok=True)
    return SimpleNamespace(
        config=SimpleNamespace(
            technology=TECHNOLOGIES["rooftop"],
            grid="strgrid2017",
            target_years=[2030],
            export_to_zengarden=False,
            grid_data_path=str(grid_dir),
        ),
        output_dir=str(output_dir),
        create_output_dir=lambda: str(output_dir),
    )
