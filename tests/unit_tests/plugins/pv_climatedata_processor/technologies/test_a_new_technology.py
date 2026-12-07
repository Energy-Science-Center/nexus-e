"""A new technology is one registry entry, and no step changes.

This registers a technology that exists nowhere in the module -- it differs
from rooftop in every function it supplies -- and runs the real steps 02, 03
and 04 on a small, complete synthetic year. A step that assumed rooftop would
fail here.

What the new technology touches: one `TECHNOLOGIES` entry (here through
`monkeypatch.setitem`; in a real registration, in `technologies/__init__.py`),
plus the data files a technology needs anyway.
No step is edited, and the last test checks that no step names a technology.

The technology's functions live at module level, not in lambdas: step 03
hands the technology to its worker processes by pickling it.
"""

import dataclasses
import os
import re
from pathlib import Path
from types import ModuleType

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from src.plugins.pv_climatedata_processor import (
    climate_data_processor as processor,
)
from src.plugins.pv_climatedata_processor import definitions
from src.plugins.pv_climatedata_processor import paths
from src.plugins.pv_climatedata_processor import technologies
from src.plugins.pv_climatedata_processor.technologies import profile, historic_reference_files
from ..conftest import step_02_config, step_03_config, step_04_config

KEY = "testpv"
SCENARIO = "RCP26"      # 2030's source year is 2030; the statistic reads 2018
YEAR = 2030
UNIT_BUSES = {11: "Bus_A", 12: "Bus_B"}
BUSES = ["Bus_A", "Bus_B", "Bus_C"]   # Bus_C has climate data and no installation

# The installed orientations, as (unit, azimuth, tilt): capacity in W.
INSTALLED = {(11, 90, 90): 2000.0, (11, 180, 45): 1000.0, (12, 90, 90): 3000.0}

NAMES = profile.NameGrammar(
    prefix="CH_RES_TestPV_",
    # The class first and the bus in the middle -- rooftop's is the other way
    # round -- so a step reading names by position would read them wrong.
    fields=("PV Size Class", "BusName", "Azimuth", "Tilt"),
    open_field="BusName",
)

# The east face is read with half the west face behind it, the way a
# bifacial device would be.
WEIGHTS = {"tilt-90_E": {"tilt-90_E": 1.0, "tilt-90_W": 0.5}}


def units_by_number(ds: xr.Dataset) -> dict[int, str]:
    """The reference has no `name`: a unit is known by its number."""
    return {i: UNIT_BUSES[int(unit)] for i, unit in enumerate(ds["unit"].values)}


def capacity_weighted_yield(ds: xr.Dataset) -> float:
    """2016's annual yield, weighted by capacity -- not rooftop's rule."""
    yearly = ds["specificPower"].sum("time")
    return float((yearly * ds["Wp"]).sum() / ds["Wp"].sum())


def east_with_west_rear(column: str) -> dict[str, float]:
    return WEIGHTS.get(column, {column: 1.0})


def installations_from_csv(input_data_path: str, reference: str) -> pd.DataFrame:
    """Its own file, not NewUnits.xlsx; its own names, parsed its own way."""
    units = pd.read_csv(os.path.join(input_data_path, "testpv_units.csv"))
    parsed = pd.DataFrame([NAMES.parse(n) for n in units["GenName"]], index=units.index)
    return pd.concat([units.rename(columns={"capacity_mw": "P_built"}), parsed], axis=1)


def priced_as_test_row(installation_class: str) -> str:
    return f"PV-test-{installation_class}"


PROFILE = profile.TechnologyProfile(
    key=KEY,
    default_historic_reference=None,
    required_dims=("unit", "time", "azimuth", "tilt"),
    required_vars=("Wp", "specificPower"),
    optional_vars=(),
    wp_dims=("unit", "azimuth", "tilt"),
    get_unit_buses=units_by_number,
    get_annual_yield=capacity_weighted_yield,
    get_climate_weights=profile.ByColumn(east_with_west_rear),
    read_installations=installations_from_csv,
    get_cost_key=priced_as_test_row,
    generator_names=NAMES,
    aliases=("test-pv",),
)


# The same technology, its file delivered in another shape -- time first,
# units called sites, capacity in kW, other names -- and read as the steps
# read through its own `read_historic_reference`, as alpine's node file is.
DELIVERED_OTHERWISE = "testpv3"


def open_delivered_otherwise(path: str) -> xr.Dataset:
    with xr.open_dataset(path) as delivered:
        return xr.Dataset(
            {
                "specificPower": delivered["power"].transpose("site", "time", "azimuth", "tilt"),
                "Wp": delivered["capacity_kw"] * 1000,
            }
        ).rename(site="unit").load()


PROFILE_DELIVERED_OTHERWISE = dataclasses.replace(
    PROFILE,
    key=DELIVERED_OTHERWISE,
    required_dims=("site", "time", "azimuth", "tilt"),
    required_vars=("power", "capacity_kw"),
    aliases=(),
    read_historic_reference=open_delivered_otherwise,
)


# ---------------------------------------------------------------------------
# A synthetic, complete year
# ---------------------------------------------------------------------------

def daylight(hours: pd.DatetimeIndex, peak: float) -> np.ndarray:
    """Zero at night, a sine over 06:00-18:00, a little different every day."""
    h = hours.hour.values + hours.minute.values / 60
    day = np.clip(np.sin(np.pi * (h - 6) / 12), 0, None)
    return peak * day * (1.0 + 0.2 * np.sin(hours.dayofyear.values / 9.0))


PEAKS = {  # W/Wp at noon, per climate variable
    "tilt-90_E": 0.50, "tilt-90_W": 0.40, "tilt-45_S": 0.80, "tilt-15_S": 0.90,
}


def block_centres(year: int) -> pd.DatetimeIndex:
    """3-hourly, centred on :30 of the middle hour, as the projection is."""
    start = pd.Timestamp(f"{year}-01-01 01:30")
    return pd.date_range(start, periods=2920, freq="3h")


def write_climate(folder: Path) -> None:
    """Step 01's output: one file per bus, 2018 and 2030, every variable."""
    folder.mkdir(parents=True)
    times = block_centres(2018).append(block_centres(YEAR))
    for i, bus in enumerate(BUSES):
        scale = 1.2 + 0.1 * i
        xr.Dataset(
            {
                variable: ("time", (scale * daylight(times, peak)).astype(np.float32))
                for variable, peak in PEAKS.items()
            },
            coords={"time": times},
        ).to_netcdf(folder / f"{bus}.nc")


def write_reference(path: Path, installed: dict = INSTALLED) -> None:
    """The historic reference file: numbered units, a 3-D Wp, no names at all."""
    units, azimuths, tilts = [11, 12], [90, 180, 270], [45, 90]
    times = pd.date_range("2016-01-01", "2016-12-31 23:00", freq="h")
    power = np.zeros((2, len(times), 3, 2))
    wp = np.zeros((2, 3, 2))
    labels = {90: "E", 180: "S", 270: "W"}
    for u, unit in enumerate(units):
        for a, azimuth in enumerate(azimuths):
            for t, tilt in enumerate(tilts):
                peak = PEAKS.get(f"tilt-{tilt}_{labels[azimuth]}", 0.3)
                power[u, :, a, t] = daylight(times, peak)
                wp[u, a, t] = installed.get((unit, azimuth, tilt), 0.0)
    xr.Dataset(
        {
            "specificPower": (("unit", "time", "azimuth", "tilt"), power),
            "Wp": (("unit", "azimuth", "tilt"), wp),
        },
        coords={"unit": units, "time": times, "azimuth": azimuths, "tilt": tilts},
    ).to_netcdf(path)


def write_step_04_inputs(base: Path, input_dir: Path, grid_dir: Path) -> None:
    input_dir.mkdir()
    pd.DataFrame(
        [
            {"GenName": "CH_RES_TestPV_T9_Bus_A_90_90", "capacity_mw": 2.0},
            {"GenName": "CH_RES_TestPV_T9_Bus_A_180_45", "capacity_mw": 1.0},
            {"GenName": "CH_RES_TestPV_T9_Bus_B_90_90", "capacity_mw": 3.0},
        ]
    ).to_csv(input_dir / "testpv_units.csv", index=False)

    (grid_dir / "strgrid2017").mkdir(parents=True)
    pd.DataFrame(
        [
            {"NodeId": "Bus_A", "AfemNodeNum": 1, "NodeCode": "TA1", "CantonCode": "ZH"},
            {"NodeId": "Bus_B", "AfemNodeNum": 2, "NodeCode": "TB1", "CantonCode": "BE"},
        ]
    ).to_excel(grid_dir / "strgrid2017" / "nodeCodes_strgrid2017.xlsx", index=False)

    config_dir = base / "configuration_data"
    config_dir.mkdir()
    real = Path(processor.__file__).parent / "configuration_data"
    for name in ("pv_financial_parameters.csv", "pv_profile_defaults.csv"):
        (config_dir / name).write_bytes((real / name).read_bytes())
    # Like its price row, a technology's generator defaults are data: a
    # column of its own, here rooftop's with its own Technology.
    defaults = pd.read_csv(real / "pv_generator_defaults.csv", dtype=str, keep_default_na=False)
    for key in (KEY, "testpv2", DELIVERED_OTHERWISE):
        defaults[key] = defaults["rooftop"]
        defaults.loc[defaults["Parameter"] == "Technology", key] = "PV-test"
    defaults.to_csv(config_dir / "pv_generator_defaults.csv", index=False)
    pd.DataFrame(
        [
            {"PV_Size_Class": "PV-test-T9", "Year": y, "Variant": "Reference",
             "Cost_per_kW": 1000, "Currency": "CHF", "FOM_rate": 0.016059, "WACC": 0.05}
            for y in (2020, 2030, 2040, 2050)
        ]
    ).to_csv(config_dir / "pv_investment_costs.csv", index=False)


# ---------------------------------------------------------------------------
# The run
# ---------------------------------------------------------------------------

def run_pipeline(
    base: Path, key: str, reference: Path, step_02, step_03, step_04,
    n_workers: int = 1,
) -> dict:
    """Run the real steps 02, 03 and 04 for the technology registered as `key`.

    One worker runs step 03 in this process; `run` below uses two, so one
    run in this module goes through a real pool, technology pickled and all.
    """
    technology = technologies.TECHNOLOGIES[key]
    located = historic_reference_files.locate_historic_reference(str(reference), technology)

    step_02.run(
        step_02_config(
            climate_scenarios=[SCENARIO], target_years=[YEAR],
            historic_reference_path=located, technology=technology, output_root=str(base),
        )
    )
    step_03.run(
        step_03_config(
            climate_scenarios=[SCENARIO], target_years=[YEAR], output_root=str(base),
            historic_reference_path=located, technology=technology, n_workers=n_workers,
        )
    )
    step_04.run(
        step_04_config(
            climate_scenario=SCENARIO, target_years=[YEAR], base_dir=str(base),
            output_root=str(base),
            input_data_path=str(base / "input"), grid_data_path=str(base / "grid"),
            technology=technology,
            historic_reference_path=located,
        )
    )

    run = paths.run_folder(key, located)
    output = Path(paths.export_output_dir(
        str(base), definitions.DEFAULT_GRID, run, SCENARIO, [YEAR], "winteropt"
    ))
    return {
        "base": base, "output": output,
        "climate_year": base / "02_filter_and_scale" / run / SCENARIO / f"climate_year_{YEAR}",
        "artificial": base / "03_temporal_downscaling" / run / SCENARIO / f"artificial_{YEAR}",
        "generators": pd.read_csv(output / "NexusInput_genstab_newPV.csv"),
        "profiles": pd.read_csv(output / "NexusInput_profiles_newPV_mv.csv"),
        "reference": reference,
    }


def snapshot(run: dict) -> dict[Path, bytes]:
    """Return every file a run wrote, with its content, to compare after another run."""
    return {
        path: path.read_bytes()
        for folder in (run["climate_year"], run["artificial"], run["output"])
        for path in sorted(folder.rglob("*")) if path.is_file()
    }


@pytest.fixture(scope="module")
def registered():
    """The new technology, and a second copy of it under another key."""
    patch = pytest.MonkeyPatch()
    patch.setitem(technologies.TECHNOLOGIES, KEY, PROFILE)
    patch.setitem(technologies.TECHNOLOGIES, "testpv2", dataclasses.replace(PROFILE, key="testpv2", aliases=()))
    patch.setitem(technologies.TECHNOLOGIES, DELIVERED_OTHERWISE, PROFILE_DELIVERED_OTHERWISE)
    yield
    patch.undo()


@pytest.fixture(scope="module")
def run(tmp_path_factory, registered, step_02: ModuleType, step_03: ModuleType, step_04: ModuleType):
    """Register the technology and run steps 02, 03 and 04, once for all tests."""
    base = tmp_path_factory.mktemp("new_technology")
    reference = base / "delivered_under_some_name_v3.nc"
    write_reference(reference)
    write_climate(base / "01_substation_data" / SCENARIO)
    write_step_04_inputs(base, base / "input", base / "grid")
    # Selected the way a playlist selects it, through any accepted spelling.
    key = technologies.get_technology_key("Test PV")
    return run_pipeline(base, key, reference, step_02, step_03, step_04, n_workers=2)


@pytest.fixture(scope="module")
def second_run(run, step_02: ModuleType, step_03: ModuleType, step_04: ModuleType):
    """A second technology run afterwards, in the same folders, as a playlist would.

    Everything the first run wrote is read first, so the test can say whether
    the second changed any of it.
    """
    first = snapshot(run)
    second = run_pipeline(run["base"], "testpv2", run["reference"], step_02, step_03, step_04)
    return first, second


class TestANewTechnologyRunsThroughTheWholePipeline:
    def test_step_02_keeps_every_variable_its_weights_name(self, run) -> None:
        """Bus_A's east face needs the west series too; Bus_C has no unit."""
        # Act
        kept = {
            path.stem: sorted(xr.open_dataset(path).data_vars)
            for path in sorted(run["climate_year"].glob("*.nc"))
        }

        # Assert
        assert kept == {
            "Bus_A": ["tilt-45_S", "tilt-90_E", "tilt-90_W"],
            "Bus_B": ["tilt-90_E", "tilt-90_W"],
        }

    def test_step_02_calibrates_with_the_technologys_statistic(self, run) -> None:
        """Climate year = raw 2030 climate x historic / climate, by the new rule.

        The historic side is `capacity_weighted_yield`; the climate side is
        step 02's mean over the installed orientations, each its weighted
        series -- the east face with half the west behind it, not the west
        face as an orientation of its own -- in 2018, x3 for 3-hourly.
        """
        # Arrange
        with xr.open_dataset(run["reference"]) as ds:
            historic = capacity_weighted_yield(ds)
        raw = run["base"] / "01_substation_data" / SCENARIO
        pooled = []
        for bus, columns in {"Bus_A": ["tilt-45_S", "tilt-90_E"],
                             "Bus_B": ["tilt-90_E"]}.items():
            with xr.open_dataset(raw / f"{bus}.nc") as ds:
                year = ds.sel(time="2018")
                pooled += [
                    sum(w * float(year[v].sum()) * 3 for v, w in east_with_west_rear(c).items())
                    for c in columns
                ]
        factor = historic / np.mean(pooled)

        # Act
        with xr.open_dataset(raw / "Bus_B.nc") as source, \
                xr.open_dataset(run["climate_year"] / "Bus_B.nc") as climate_year:
            ratio = climate_year["tilt-90_W"].values / source["tilt-90_W"].sel(time=str(YEAR)).values

        # Assert
        daytime = np.isfinite(ratio)
        assert ratio[daytime] == pytest.approx(factor, rel=1e-5)

    def test_step_03_downscales_from_the_weights_under_the_historic_name(self, run) -> None:
        """The east face's target is E + 0.5 W, and the block means are kept."""
        # Arrange
        with xr.open_dataset(run["climate_year"] / "Bus_B.nc") as climate_year:
            target = (climate_year["tilt-90_E"] + 0.5 * climate_year["tilt-90_W"]).values

        # Act
        with xr.open_dataset(run["artificial"] / "Bus_B.nc") as artificial:
            names = sorted(artificial.data_vars)
            hourly = artificial["tilt-90_E"].values

        # Assert: one column, named for the historic orientation
        assert names == ["tilt-90_E"]
        assert hourly.size == 8760
        # Each three-hour block reproduces its target mean, so the year does
        assert hourly.sum() == pytest.approx(3 * target.sum(), rel=1e-5)

    def test_step_04_names_groups_and_prices_by_the_technology(self, run) -> None:
        """Grouped by (bus, class), named with its prefix, priced from its row,
        typed by its column of generator defaults.

        1000 CHF/kW at 1.1 EUR/CHF over 30 years at 5 %: the capital recovery
        factor is 0.06505143508027657, so 71556.57858830423 EUR/MW/yr.
        """
        # Arrange
        generators = run["generators"].set_index("GenName")

        # Assert: on the export of the run fixture, which ran the steps
        assert sorted(generators.index) == [
            "CH_RES_TestPV_Bus_A_T9", "CH_RES_TestPV_Bus_B_T9",
        ]
        assert generators["Pmax"].to_dict() == {
            "CH_RES_TestPV_Bus_A_T9": 3.0, "CH_RES_TestPV_Bus_B_T9": 3.0,
        }
        assert generators["SwissgridNodeCode"].to_dict() == {
            "CH_RES_TestPV_Bus_A_T9": "TA1", "CH_RES_TestPV_Bus_B_T9": "TB1",
        }
        assert generators["InvCost"].tolist() == pytest.approx(
            [71556.57858830423] * 2
        )
        assert set(generators["Technology"]) == {"PV-test"}

    def test_step_04_profiles_carry_step_03s_series_at_installed_capacity(self, run) -> None:
        """Bus_A: 2 MW east plus 1 MW south; Bus_B: 3 MW east."""
        # Arrange
        with xr.open_dataset(run["artificial"] / "Bus_A.nc") as a, \
                xr.open_dataset(run["artificial"] / "Bus_B.nc") as b:
            expected = {
                "CH_RES_TestPV_Bus_A_T9":
                    2.0 * float(a["tilt-90_E"].sum()) + 1.0 * float(a["tilt-45_S"].sum()),
                "CH_RES_TestPV_Bus_B_T9": 3.0 * float(b["tilt-90_E"].sum()),
            }

        # Act
        profiles = run["profiles"].set_index("name")

        # Assert
        assert sorted(profiles.index) == sorted(expected)
        for name, total in expected.items():
            assert profiles.loc[name, "SUM"] == pytest.approx(total, rel=1e-5)


class TestTechnologiesRunBackToBack:
    """Each technology writes under its own key, so one run cannot undo another."""

    def test_the_second_technology_leaves_the_first_ones_outputs_untouched(
        self, second_run
    ) -> None:
        # Arrange
        first, _ = second_run

        # Act
        changed = [path for path, content in first.items() if path.read_bytes() != content]

        # Assert
        assert first, "the first run wrote nothing to compare"
        assert changed == []

    def test_the_second_technology_has_its_own_complete_export(self, run, second_run) -> None:
        """Same inputs, so the same tables -- in a different place."""
        # Arrange
        _, second = second_run

        # Assert: on the exports of the run fixtures, which ran the steps
        assert second["output"] != run["output"]
        assert second["output"].parts[-5:-3] == ("testpv2", "delivered_under_some_name_v3")
        pd.testing.assert_frame_equal(second["profiles"], run["profiles"])
        pd.testing.assert_frame_equal(second["generators"], run["generators"])


@pytest.fixture(scope="module")
def delivered_otherwise_run(run, step_02: ModuleType, step_03: ModuleType, step_04: ModuleType):
    """The first run's reference, written in another shape, run as its own technology.

    The file carries none of the variables or dimensions the steps read:
    `power` and `capacity_kw` over `site`, not `specificPower` and `Wp` over `unit`.
    """
    reference = run["base"] / "delivered_otherwise.nc"
    with xr.open_dataset(run["reference"]) as ds:
        xr.Dataset(
            {
                "power": ds["specificPower"].transpose("time", "unit", "azimuth", "tilt"),
                "capacity_kw": ds["Wp"] / 1000,
            }
        ).rename(unit="site").to_netcdf(reference)
    return run_pipeline(run["base"], DELIVERED_OTHERWISE, reference, step_02, step_03, step_04)


class TestAFileDeliveredInAnotherShapeIsReadThroughItsReader:
    """Every step reads the reference through `read_historic_reference`: a file with
    none of the variables the steps read runs, and gives what the same data
    in the steps' own shape gives."""

    def test_its_exports_are_the_same_datas(self, run, delivered_otherwise_run) -> None:
        # Assert: on the exports of the run fixtures, which ran the steps
        pd.testing.assert_frame_equal(delivered_otherwise_run["profiles"], run["profiles"])
        pd.testing.assert_frame_equal(delivered_otherwise_run["generators"], run["generators"])


# A second scenario of the same technology: the same orientations, their
# capacity shared out differently, so its capacity-weighted statistic -- and
# with it the bias factor -- is its own.
SECOND_SCENARIO = {(11, 90, 90): 500.0, (11, 180, 45): 4000.0, (12, 90, 90): 500.0}


@pytest.fixture(scope="module")
def second_scenario_run(run, step_02: ModuleType, step_03: ModuleType, step_04: ModuleType):
    """The same technology from another declared file, in the first run's folders.

    Everything the first run wrote is read first, so the test can say whether
    the second scenario changed any of it.
    """
    first = snapshot(run)
    reference = run["base"] / "scenario_2_as_delivered.nc"
    write_reference(reference, SECOND_SCENARIO)
    second = run_pipeline(run["base"], KEY, reference, step_02, step_03, step_04)
    return first, second


class TestASecondScenarioIsConfigurationAlone:
    """Another file for the same technology is one playlist line: the file it
    declares is both its calibration reference and its data, and its results
    go beside the first file's, not over them."""

    def test_its_results_go_beside_the_first_files(self, run, second_scenario_run) -> None:
        """Run in the first run's folders, it leaves every file there as it was."""
        # Arrange
        first, second = second_scenario_run

        # Act
        changed = [path for path, content in first.items() if path.read_bytes() != content]

        # Assert
        assert first, "the first run wrote nothing to compare"
        assert changed == []
        assert second["output"].parts[-5:-3] == (KEY, "scenario_2_as_delivered")
        assert second["output"] != run["output"]

    def test_it_is_calibrated_on_its_own_file(self, run, second_scenario_run) -> None:
        """Its bias factor is its own file's statistic over the same climate."""
        # Arrange
        _, second = second_scenario_run

        def factor(result):
            with xr.open_dataset(result["reference"]) as ds:
                historic = capacity_weighted_yield(ds)
            with xr.open_dataset(result["base"] / "01_substation_data" / SCENARIO / "Bus_B.nc") as raw, \
                    xr.open_dataset(result["climate_year"] / "Bus_B.nc") as climate_year:
                ratio = climate_year["tilt-90_W"].values / raw["tilt-90_W"].sel(time=str(YEAR)).values
            return historic, float(np.nanmedian(ratio))

        # Act
        first_historic, first_factor = factor(run)
        second_historic, second_factor = factor(second)

        # Assert: the climate side is the same, so the factors differ as the files do
        assert second_historic != pytest.approx(first_historic)
        assert second_factor / first_factor == pytest.approx(second_historic / first_historic, rel=1e-5)


class TestTheStepsNameNoTechnology:
    def test_no_step_mentions_a_registered_technology_by_key(self) -> None:
        """A step that tested for a technology would have to name it.

        The registry's keys may appear in `climate_data_processor.py`, where
        the registry is; in a step, only through `DEFAULT_TECHNOLOGY`.
        """
        # Arrange
        module_dir = Path(processor.__file__).parent
        keys = sorted(technologies.TECHNOLOGIES)

        # Act
        mentions = {
            path.name: [key for key in keys if re.search(rf"['\"]{key}['\"]", path.read_text())]
            for path in sorted(module_dir.glob("step_0*.py"))
        }

        # Assert
        assert all(not found for found in mentions.values()), mentions
