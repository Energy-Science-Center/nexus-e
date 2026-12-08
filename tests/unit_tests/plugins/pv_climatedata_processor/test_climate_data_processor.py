"""Tests for `climate_data_processor.py`: the plug-in contract, the playlist
settings `Config` checks, and the config the orchestrator hands each step."""

import dataclasses
import importlib.util
import logging
import re
from collections.abc import Callable
from pathlib import Path

import nexus_e_interface
import pytest

from src.plugins.pv_climatedata_processor import ClimateDataProcessor
from src.plugins.pv_climatedata_processor import climate_data_processor as processor
from src.plugins.pv_climatedata_processor import paths
from src.plugins.pv_climatedata_processor import technologies

from src.plugins.pv_climatedata_processor.technologies.profile import TechnologyInputs

from .conftest import no_default


def _framework_importable() -> bool:
    """True when the CentIv submodule is checked out.

    `nexus_e.simulation` imports `CentIv.cgep` at module scope, and CI clones
    the repository without submodule contents, so the factory cannot be
    imported there. The tests that need it skip rather than fail.
    """
    try:
        return importlib.util.find_spec("CentIv.cgep") is not None
    except ModuleNotFoundError:
        return False


requires_framework = pytest.mark.skipif(
    not _framework_importable(),
    reason="CentIv submodule not checked out, so nexus_e.simulation cannot be imported",
)


@requires_framework
class TestFactoryRegistration:
    def test_factory_builds_the_module_from_its_playlist_name(self) -> None:
        """"pv_climatedata_processor" is the name used in climate_processor.toml."""
        # Arrange
        import nexus_e.config as config
        import nexus_e.simulation as simulation

        sut = simulation.CoreModuleFactory(settings=config.Config())
        module_config = config.Module(
            name="pv_climatedata_processor",
            parameters={"first_step": "filter"},
        )

        # Act
        result = sut.get_module(module_config)

        # Assert
        assert isinstance(result, ClimateDataProcessor)


class TestPluginContract:
    def test_get_default_config_returns_every_default(self) -> None:
        """What the framework shows for the module; hard-coded, not read back
        from `Config`."""
        # Arrange
        sut = ClimateDataProcessor(config={})

        # Act
        result = sut.get_default_parameters()

        # Assert
        assert result == {
            "aggregate_pv_generators": True,
            "calibration_years": [2000, 2020],
            "chunk_size": {"time": 2000},
            "climate_file_template": (
                "pv_CNRM-ALADIN63_CNRM-CERFACS-CNRM-CM5_r1i1p1_"
                "{scenario}_all_tilts_azimuths.nc"
            ),
            "climate_source_years": {
                "RCP26": [2018, 2030, 2039, 2052],
                "RCP45": [2018, 2029, 2039, 2051],
                "RCP85": [2018, 2032, 2039, 2051],
            },
            "data_source_scenario": "2009",
            "export_substation_csv": False,
            "export_to_zengarden": False,
            "first_step": "meteogrid",
            "grid": "strgrid2017",
            "last_step": "validation",
            "n_workers": 10,
            "path_climate_data": "",
            "path_gis_data": "",
            "path_grid_data": "",
            "path_input_data": "",
            "path_output": "",
            "path_technology_references": {},
            "price_variant": "Reference",
            "pv_optimization_folder": "winteropt",
            "rcp_scenarios": ["RCP26"],
            "technologies": ["rooftop"],
            "use_dask": True,
            "years": [2030, 2040, 2050],
        }

    def test_the_module_accepts_a_scenario_argument(self) -> None:
        """The plug-in contract passes a Scenario, which the module accepts."""
        # Act
        sut = ClimateDataProcessor(config={}, scenario=None)

        # Assert
        assert isinstance(sut, nexus_e_interface.Plugin)


STEPS = ("step_01", "step_02", "step_03", "step_04", "step_05")

# The four run settings `Step01Config` requires, for tests that build it directly.
STEP_01_RUN_SETTINGS = dict(
    export_substation_csv=False, use_dask=False, n_workers=1, chunk_size={"time": 2000}
)


def record_steps(monkeypatch: pytest.MonkeyPatch) -> list:
    """Replace every step's `run` with a recorder of (step, config).

    The orchestrator itself stays real, so what is recorded is exactly the
    config each step would have been handed.
    """
    calls: list = []
    for name in STEPS:
        monkeypatch.setattr(
            getattr(processor, name), "run",
            lambda config, name=name: calls.append((name, config)),
        )
    return calls


def make_processor(**overrides) -> ClimateDataProcessor:
    """The module for RCP26 and 2030, with `overrides` as further settings."""
    settings = {"rcp_scenarios": ["RCP26"], "years": [2030]}
    settings.update(overrides)
    return ClimateDataProcessor(settings)


def technology_and_reference(name: str, config) -> object:
    """What a step was told about its technology; step 01 has none."""
    if name == "step_01":
        return None
    return config.technology, config.historic_reference_path


def scenario_of(name: str, config) -> object:
    """The one climate scenario a single-scenario step was handed, if any."""
    if name == "step_01":
        return config.climate_scenario
    if name in ("step_04", "step_05"):
        return config.climate_scenario
    return None


class TestTheOrchestratorHandsEachStepItsConfig:
    """Each step is called directly, with a config built from the playlist."""

    def test_an_exception_reaches_the_caller_intact(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Arrange
        error = FileNotFoundError("any synthetic failure")

        def explode(config):
            raise error

        monkeypatch.setattr(processor.step_04, "run", explode)
        sut = make_processor()

        # Act
        with pytest.raises(FileNotFoundError) as raised:
            sut.write_gens_and_profiles_tables()

        # Assert
        assert raised.value is error

    @pytest.mark.parametrize(
        ("setting", "relative", "step", "field"),
        [
            ("path_climate_data", "some/relative/dir", "step_01", "climate_data_dir"),
            ("path_gis_data", "some/relative/dir", "step_01", "shapefile_path"),
            # Checked for the grid's bus table, so it must be a real folder.
            ("path_grid_data", "grid_data", "step_04", "grid_data_path"),
            ("path_input_data", "some/relative/dir", "step_04", "input_data_path"),
        ],
    )
    def test_a_relative_configured_path_means_the_module_folder(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
        setting: str, relative: str, step: str, field: str,
    ) -> None:
        """Resolved against the module's folder, wherever the process stands."""
        # Arrange
        monkeypatch.chdir(tmp_path)
        calls = record_steps(monkeypatch)
        sut = make_processor(**{setting: relative})

        # Act
        sut.run()

        # Assert
        [config] = [config for name, config in calls if name == step]
        assert getattr(config, field) == str(paths.MODULE_DIR / relative)

    def test_every_technology_reads_the_configured_shared_files(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        # Arrange
        calls = record_steps(monkeypatch)
        reference = tmp_path / "open.nc"
        reference.touch()
        sut = make_processor(
            technologies=["openfield"],
            path_technology_references={"openfield": str(reference)},
            path_gis_data="any/substations.shp",
            path_grid_data="grid_data",
        )

        # Act
        sut.filter_and_scale_climate_data()

        # Assert
        [(_, config)] = calls
        assert config.technology.get_unit_buses.inputs == TechnologyInputs(
            substation_shapefile=paths.MODULE_DIR / "any/substations.shp",
            grid_data_dir=paths.MODULE_DIR / "grid_data",
            rooftop_historic_reference=None,
        )

    def test_an_absolute_configured_path_is_handed_over_unchanged(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        # Arrange
        calls = record_steps(monkeypatch)
        sut = make_processor(path_climate_data=str(tmp_path))

        # Act
        sut.map_meteogrid_to_buses()

        # Assert
        [(_, config)] = calls
        assert config.climate_data_dir == str(tmp_path)

    def test_unset_paths_leave_each_step_its_own_default(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Every default is anchored on the module folder."""
        # Arrange
        calls = record_steps(monkeypatch)
        sut = make_processor()
        module_dir = Path(processor.__file__).parent

        # Act
        sut.run()

        # Assert
        configs = dict(calls)
        assert configs["step_01"].shapefile_path == str(
            module_dir / "gis_data" / "Voronoi_2050_revised_clipped.shp"
        )
        assert configs["step_01"].climate_data_dir == str(module_dir / "pv_climate_data")
        assert configs["step_01"].output_dir == str(
            module_dir / "output" / "01_substation_data" / "RCP26"
        )
        for step in ("step_02", "step_03", "step_04", "step_05"):
            assert configs[step].output_root == str(module_dir / "output")
        assert configs["step_04"].input_data_path == str(
            module_dir / "nexus_run_highresolution_dataset" / "2009" / "winteropt"
        )
        assert configs["step_04"].grid_data_path == str(module_dir / "grid_data")

    def test_every_step_writes_under_the_configured_output_folder(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """One root for everything the module writes, and later steps read."""
        # Arrange
        calls = record_steps(monkeypatch)
        sut = make_processor(path_output=str(tmp_path))

        # Act
        sut.run()

        # Assert
        configs = dict(calls)
        assert configs["step_01"].output_dir == str(tmp_path / "01_substation_data" / "RCP26")
        for step in ("step_02", "step_03", "step_04", "step_05"):
            assert configs[step].output_root == str(tmp_path)

    def test_steps_02_and_03_are_handed_every_scenario_and_year(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Arrange
        calls = record_steps(monkeypatch)
        sut = make_processor(rcp_scenarios=["RCP26", "RCP45"], years=[2030, 2050])

        # Act
        sut.filter_and_scale_climate_data()
        sut.downscale_to_hourly_profiles()

        # Assert
        (_, step_02), (_, step_03) = calls
        assert (step_02.climate_scenarios, step_02.target_years) == (["RCP26", "RCP45"], [2030, 2050])
        assert (step_03.climate_scenarios, step_03.target_years) == (["RCP26", "RCP45"], [2030, 2050])

    def test_every_setting_reaches_step_04s_config(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """All at once, so a setting wired to the wrong field shows up."""
        # Arrange
        calls = record_steps(monkeypatch)
        sut = make_processor(
            rcp_scenarios=["RCP26", "RCP85"], years=[2030, 2040],
            data_source_scenario="2015",
            export_to_zengarden=True, pv_optimization_folder="ewopt",
            price_variant="High", aggregate_pv_generators=False,
            grid="strgrid2040",
        )

        # Act
        sut.write_gens_and_profiles_tables()

        # Assert: the second scenario's call
        config = calls[1][1]
        assert config.climate_scenario == "RCP85"
        assert config.data_source_scenario == "2015"
        assert config.target_years == [2030, 2040]
        assert config.export_to_zengarden is True
        assert config.pv_optimization_folder == "ewopt"
        assert config.price_variant == "High"
        assert config.aggregate_pv_generators is False
        assert config.grid == "strgrid2040"

    def test_every_setting_reaches_step_05s_config(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Arrange
        calls = record_steps(monkeypatch)
        sut = make_processor(
            years=[2030, 2040], export_to_zengarden=True,
            pv_optimization_folder="ewopt", grid="strgrid2040",
        )

        # Act
        sut.validate_export()

        # Assert
        [(_, config)] = calls
        assert config.climate_scenario == "RCP26"
        assert config.target_years == [2030, 2040]
        assert config.export_to_zengarden is True
        assert config.pv_optimization_folder == "ewopt"
        assert config.grid == "strgrid2040"


class TestConfigValidation:
    @pytest.mark.parametrize(
        "parameters",
        [
            # The values used by climate_processor.toml.
            {
                "first_step": "nexus_gen",
                "last_step": "nexus_gen",
                "export_to_zengarden": True,
                "rcp_scenarios": ["RCP26"],
                "years": [2030, 2040, 2050],
                "pv_optimization_folder": "ewopt",
            },
            # Deliberate: which years have data depends on the bus workbook, so
            # a year without data is reported where the table is read.
            {"years": [2025]},
        ],
        ids=["playlist", "year without data"],
    )
    def test_a_valid_configuration_is_accepted(self, parameters: dict) -> None:
        # Act & Assert: construction raises nothing
        ClimateDataProcessor(config=parameters)

    @pytest.mark.parametrize(
        ("parameters", "message"),
        [
            (
                {"first_step": "step_02"},
                "first_step must be one of ['meteogrid', 'filter', 'downscaling', "
                "'nexus_gen', 'validation'], got 'step_02'",
            ),
            (
                {"last_step": "validate"},
                "last_step must be one of ['meteogrid', 'filter', 'downscaling', "
                "'nexus_gen', 'validation'], got 'validate'",
            ),
            (
                {"first_step": 2},
                "first_step must be one of ['meteogrid', 'filter', 'downscaling', "
                "'nexus_gen', 'validation'], got 2",
            ),
            (
                {"first_step": "nexus_gen", "last_step": "filter"},
                "first_step 'nexus_gen' comes after last_step 'filter'",
            ),
            (
                {"last_step": "downscaling", "export_to_zengarden": True},
                "export_to_zengarden needs last_step 'nexus_gen' or 'validation', "
                "got 'downscaling'",
            ),
        ],
    )
    def test_an_unusable_step_range_is_refused(
        self, parameters: dict, message: str
    ) -> None:
        """A run is one unbroken range of steps, and a ZenGarden export needs
        the step that writes it."""
        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            ClimateDataProcessor(config=parameters)

    def test_validation_alone_may_check_a_zengarden_export(self) -> None:
        """Step 05 can re-check an export an earlier run wrote."""
        # Act
        sut = processor.Config(
            first_step="validation", last_step="validation", export_to_zengarden=True
        )

        # Assert
        assert sut.runs(processor.Step.VALIDATION)
        assert not sut.runs(processor.Step.NEXUS_GEN)

    def test_an_unknown_key_raises(self) -> None:
        """A misspelled key is refused, rather than leaving its setting at its default."""
        # Act & Assert
        with pytest.raises(TypeError):
            ClimateDataProcessor(config={"any_unknown_key": ["RCP45"]})

    @pytest.mark.parametrize(
        ("parameters", "expected_error"),
        [
            ({"rcp_scenarios": []}, ValueError),
            ({"years": []}, ValueError),
            ({"years": [2030, "2040"]}, TypeError),
            ({"pv_optimization_folder": "evo"}, ValueError),
            ({"price_variant": "reference"}, ValueError),
            ({"price_variant": "Medium"}, ValueError),
            # A TOML string is truthy, so "false" must not switch a flag on.
            ({"use_dask": "false"}, TypeError),
            ({"export_to_zengarden": 1}, TypeError),
            ({"export_substation_csv": "yes"}, TypeError),
            ({"use_dask": 1}, TypeError),
            ({"n_workers": "10"}, TypeError),
            ({"n_workers": True}, TypeError),
            ({"n_workers": 0}, ValueError),
            ({"n_workers": -1}, ValueError),
            ({"chunk_size": {}}, ValueError),
            ({"chunk_size": {"time": 0}}, ValueError),
            ({"chunk_size": {"time": "2000"}}, ValueError),
            ({"chunk_size": 2000}, ValueError),
        ],
    )
    def test_invalid_values_raise(
        self, parameters: dict, expected_error: type[Exception]
    ) -> None:
        """A value of the wrong type raises a TypeError, one outside the
        accepted values a ValueError."""
        # Act & Assert
        with pytest.raises(expected_error):
            ClimateDataProcessor(config=parameters)


class TestTheReferenceIsCheckedWhenConfigured:
    """A run that cannot find its file stops before step 01, not in step 02."""

    @pytest.mark.parametrize(
        ("settings", "error", "message"),
        [
            (
                lambda tmp_path: {"technologies": ["synthetic"]},
                ValueError,
                lambda tmp_path: (
                    "synthetic: no historic reference file is declared and the technology "
                    "has no default; declare one in path_technology_references"
                ),
            ),
            (
                lambda tmp_path: {
                    "path_technology_references": {"rooftop": str(tmp_path / "absent.nc")}
                },
                FileNotFoundError,
                lambda tmp_path: (
                    f"rooftop: historic reference file not found: {tmp_path / 'absent.nc'}"
                ),
            ),
        ],
        ids=["no default and none declared", "declared file absent"],
    )
    def test_a_reference_error_names_its_technology(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        settings: Callable[[Path], dict],
        error: type[Exception],
        message: Callable[[Path], str],
    ) -> None:
        # Arrange
        monkeypatch.setitem(technologies.TECHNOLOGIES, "synthetic", no_default())
        sut = processor.Config(**settings(tmp_path))

        # Act & Assert
        with pytest.raises(error, match=re.escape(message(tmp_path))):
            sut.check_inputs()

    def test_the_run_checks_the_files_before_step_01(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        # Arrange
        calls = record_steps(monkeypatch)
        sut = ClimateDataProcessor(config={
            "path_technology_references": {"rooftop": str(tmp_path / "absent.nc")},
        })
        message = f"rooftop: historic reference file not found: {tmp_path / 'absent.nc'}"

        # Act
        with pytest.raises(FileNotFoundError, match=re.escape(message)):
            sut.run()

        # Assert
        assert calls == []


class TestAnAlpineRunReadsRooftopsReference:
    """Alpine fits its aspect mixes against rooftop's historic reference file."""

    @staticmethod
    def references(tmp_path: Path, rooftop_exists: bool = True) -> dict[str, str]:
        alpine = tmp_path / "s5_node.nc"
        alpine.touch()
        rooftop = tmp_path / "rooftop.nc"
        if rooftop_exists:
            rooftop.touch()
        return {"alpine": str(alpine), "rooftop": str(rooftop)}

    def test_an_alpine_run_may_name_rooftops_reference(self, tmp_path: Path) -> None:
        # Arrange
        references = self.references(tmp_path)

        # Act
        sut = processor.Config(
            technologies=["alpine"], path_technology_references=references
        )

        # Assert
        assert sut.path_technology_references == references

    def test_a_run_that_does_not_read_rooftops_reference_refuses_it(
        self, tmp_path: Path
    ) -> None:
        # Arrange
        references = self.references(tmp_path)
        references["openfield"] = references.pop("alpine")
        message = (
            "path_technology_references names ['rooftop'], which this run "
            "neither processes nor reads; technologies is ['openfield']"
        )

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            processor.Config(
                technologies=["openfield"], path_technology_references=references
            )

    def test_an_alpine_run_checks_rooftops_file_before_step_01(
        self, tmp_path: Path
    ) -> None:
        # Arrange
        sut = processor.Config(
            technologies=["alpine"],
            path_technology_references=self.references(tmp_path, rooftop_exists=False),
        )
        message = (
            f"rooftop: historic reference file not found: {tmp_path / 'rooftop.nc'}"
        )

        # Act & Assert
        with pytest.raises(FileNotFoundError, match=re.escape(message)):
            sut.check_inputs()

    def test_alpine_is_handed_the_named_rooftop_file(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        # Arrange
        calls = record_steps(monkeypatch)
        references = self.references(tmp_path)
        sut = make_processor(
            technologies=["alpine"], path_technology_references=references
        )

        # Act
        sut.filter_and_scale_climate_data()

        # Assert
        [(_, config)] = calls
        inputs = config.technology.get_climate_weights.inputs
        assert inputs.rooftop_historic_reference == references["rooftop"]


class TestTheRunSettingsHaveOneDefault:
    """`Config` is the one place a run setting has a default: the step
    configurations it builds have none of their own."""

    @pytest.mark.parametrize(
        ("step", "config", "expected"),
        [
            ("step_02", "Step02Config", []),
            ("step_03", "Step03Config", []),
            # Where the input data sit, which `Config` does not set.
            ("step_04", "Step04Config", ["base_dir"]),
            ("step_05", "Step05Config", []),
        ],
    )
    def test_a_step_config_defaults_only_what_config_does_not_set(
        self, step: str, config: str, expected: list[str]
    ) -> None:
        # Arrange
        sut = getattr(getattr(processor, step), config)

        # Act
        result = [
            f.name for f in dataclasses.fields(sut)
            if f.default is not dataclasses.MISSING
            or f.default_factory is not dataclasses.MISSING
        ]

        # Assert
        assert result == expected


class TestStep01SettingsReachThePlaylist:
    """Step 01's settings are set from the playlist."""

    MPI = "pv_MPI-ESM-LR_r1i1p1_{scenario}_all_tilts_azimuths.nc"

    @pytest.mark.parametrize(
        ("playlist", "field", "expected"),
        [
            ({"export_substation_csv": True}, "export_substation_csv", True),
            ({"export_substation_csv": False}, "export_substation_csv", False),
            ({"use_dask": False}, "use_dask", False),
            ({"n_workers": 4}, "n_workers", 4),
            ({"chunk_size": {"time": 500}}, "chunk_size", {"time": 500}),
            ({"climate_file_template": MPI}, "climate_file_template", MPI),
        ],
    )
    def test_each_setting_reaches_step_01s_config(
        self, monkeypatch: pytest.MonkeyPatch, playlist: dict, field: str,
        expected: object,
    ) -> None:
        # Arrange
        calls = record_steps(monkeypatch)
        sut = ClimateDataProcessor(config=playlist)

        # Act
        sut.map_meteogrid_to_buses()

        # Assert
        [(_, config)] = calls
        assert getattr(config, field) == expected


class TestTheClimateFileTemplate:
    """The climate file step 01 opens, named from a template per scenario."""

    CNRM = (
        "pv_CNRM-ALADIN63_CNRM-CERFACS-CNRM-CM5_r1i1p1_"
        "{scenario}_all_tilts_azimuths.nc"
    )
    MPI = "pv_MPI-ESM-LR_r1i1p1_{scenario}_all_tilts_azimuths.nc"

    @pytest.mark.parametrize(
        "template",
        [
            "pv_fixed_all_tilts_azimuths.nc",
            "pv_{rcp}_all_tilts_azimuths.nc",
            "",
        ],
    )
    def test_a_template_without_the_placeholder_raises(self, template: str) -> None:
        """Otherwise every scenario of a run opens the same file, and writes a
        plausible output tree under its own name from one scenario's data."""
        # Arrange
        message = (
            f"climate_file_template must contain '{{scenario}}' so that each "
            f"scenario reads its own file, got {template!r}"
        )

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            ClimateDataProcessor(config={"climate_file_template": template})


class TestTheClimateSourceYears:
    """Which model years of the climate run stand for 2020, 2030, 2040, 2050."""

    def test_a_playlists_years_reach_steps_01_and_02(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Arrange
        calls = record_steps(monkeypatch)
        years = {"RCP26": [2018, 2031, 2041, 2051]}
        sut = ClimateDataProcessor(config={"climate_source_years": years})

        # Act
        sut.map_meteogrid_to_buses()
        sut.filter_and_scale_climate_data()

        # Assert
        (_, step_01), (_, step_02) = calls
        assert step_01.source_years == [2018, 2031, 2041, 2051]
        assert step_02.source_years == {"RCP26": [2018, 2031, 2041, 2051]}

    @pytest.mark.parametrize(
        ("settings", "message"),
        [
            (
                {"climate_source_years": {"RCP45": [2018, 2029, 2039, 2051]}},
                "Unknown climate scenarios: ['RCP26']. Valid options: ['RCP45']",
            ),
            (
                {"rcp_scenarios": ["any_unknown_scenario"]},
                "Unknown climate scenarios: ['any_unknown_scenario']. Valid "
                "options: ['RCP26', 'RCP45', 'RCP85']",
            ),
        ],
        ids=["years without the scenario", "unknown scenario"],
    )
    def test_a_scenario_without_years_is_refused(
        self, settings: dict, message: str
    ) -> None:
        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            processor.Config(**settings)

    @pytest.mark.parametrize("years", [{"RCP26": "2018"}, {"RCP26": [2018.0]}, [2018]])
    def test_years_that_are_not_lists_of_whole_numbers_are_refused(self, years) -> None:
        # Arrange
        message = f"climate_source_years must map each scenario to a list of years, got {years}"

        # Act & Assert
        with pytest.raises(TypeError, match=re.escape(message)):
            processor.Config(climate_source_years=years)


class TestTheCalibrationYears:
    """The years the bias correction is taken over are a run setting."""

    def test_a_playlists_years_reach_step_02(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Arrange
        calls = record_steps(monkeypatch)
        sut = ClimateDataProcessor(config={"calibration_years": [2015, 2030]})

        # Act
        sut.filter_and_scale_climate_data()

        # Assert
        ((_, step_02),) = calls
        assert step_02.calibration_years == (2015, 2030)

    @pytest.mark.parametrize("years", [[2000], ["2000", "2020"], [2000.0, 2020], 2000])
    def test_years_that_are_not_two_whole_numbers_are_refused(self, years) -> None:
        # Arrange
        message = f"calibration_years must be [first, last] as whole numbers, got {years}"

        # Act & Assert
        with pytest.raises(TypeError, match=re.escape(message)):
            processor.Config(calibration_years=years)

    def test_years_that_end_before_they_start_are_refused(self) -> None:
        # Arrange
        message = "calibration_years ends before it starts: [2020, 2000]"

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            processor.Config(calibration_years=[2020, 2000])

    def test_a_window_without_a_source_year_is_refused(self) -> None:
        """Step 01 keeps only the source years, so step 02 would find none."""
        # Arrange
        message = (
            "calibration_years [2000, 2015] holds none of the source years step 01 "
            "keeps, so step 02 has no climate year to calibrate on: "
            "{'RCP45': [2018, 2029, 2039, 2051]}"
        )

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            processor.Config(
                rcp_scenarios=["RCP26", "RCP45"],
                climate_source_years={
                    "RCP26": [2010, 2030, 2039, 2052],
                    "RCP45": [2018, 2029, 2039, 2051],
                },
                calibration_years=[2000, 2015],
            )

    @pytest.mark.parametrize("years", [[2018, 2018], [2051, 2060]])
    def test_a_window_holding_a_source_year_is_accepted(self, years: list[int]) -> None:
        # Act
        sut = processor.Config(rcp_scenarios=["RCP45"], calibration_years=years)

        # Assert
        assert sut.calibration_years == years

    def test_a_scenario_the_run_skips_is_not_checked(self) -> None:
        # Act
        sut = processor.Config(
            rcp_scenarios=["RCP45"],
            climate_source_years={
                "RCP26": [2030, 2030, 2039, 2052],
                "RCP45": [2018, 2029, 2039, 2051],
            },
            calibration_years=[2000, 2020],
        )

        # Assert
        assert sut.calibration_years == [2000, 2020]

    def test_a_run_without_step_02_does_not_check_the_window(self) -> None:
        """It never calibrates, so the window is not read."""
        # Act
        sut = processor.Config(
            first_step="downscaling", calibration_years=[2000, 2015]
        )

        # Assert
        assert sut.calibration_years == [2000, 2015]


class TestStep03UsesTheConfiguredWorkerCount:
    def test_n_workers_sizes_step_03s_pool(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Step 03 runs as many workers as `n_workers` names."""
        # Arrange
        calls = record_steps(monkeypatch)
        sut = ClimateDataProcessor(config={"n_workers": 3})

        # Act
        sut.downscale_to_hourly_profiles()

        # Assert
        [(_, config)] = calls
        assert config.n_workers == 3


class TestTheOrchestratorDispatch:
    """`run` is the module's control flow: which step each method reaches,
    and which steps run, in which order and how often."""

    def test_each_technology_step_is_handed_its_profile_and_reference(
        self, monkeypatch: pytest.MonkeyPatch, rooftop_default_reference: Path
    ) -> None:
        # Arrange
        sut = make_processor()
        calls = record_steps(monkeypatch)
        rooftop_profile = technologies.TECHNOLOGIES["rooftop"]
        reference = str(rooftop_default_reference)

        # Act
        sut.run()

        # Assert
        assert [(name, technology_and_reference(name, config)) for name, config in calls] == [
            ("step_01", None),
            ("step_02", (rooftop_profile, reference)),
            ("step_03", (rooftop_profile, reference)),
            ("step_04", (rooftop_profile, reference)),
            ("step_05", (rooftop_profile, reference)),
        ]

    def test_a_registered_technology_reaches_the_steps(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """Selected in the playlist, it is what every step is handed."""
        # Arrange
        synthetic = dataclasses.replace(
            technologies.TECHNOLOGIES["rooftop"],
            key="synthetic", default_historic_reference=None, aliases=(),
        )
        monkeypatch.setitem(technologies.TECHNOLOGIES, "synthetic", synthetic)
        reference = tmp_path / "any_name.nc"
        reference.touch()
        sut = make_processor(
            technologies=["synthetic"],
            path_technology_references={"synthetic": str(reference)},
            first_step="filter",
            last_step="nexus_gen",
        )
        calls = record_steps(monkeypatch)

        # Act
        sut.run()

        # Assert
        assert [technology_and_reference(name, config) for name, config in calls] == [
            (synthetic, str(reference))
        ] * 3

    @pytest.mark.parametrize(
        ("method", "step"),
        [
            ("map_meteogrid_to_buses", "step_01"),
            ("filter_and_scale_climate_data", "step_02"),
            ("downscale_to_hourly_profiles", "step_03"),
            ("write_gens_and_profiles_tables", "step_04"),
            ("validate_export", "step_05"),
        ],
    )
    def test_each_named_method_reaches_its_step(
        self, method: str, step: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Arrange
        sut = make_processor()
        calls = record_steps(monkeypatch)

        # Act
        getattr(sut, method)()

        # Assert
        assert [name for name, _ in calls] == [step]

    @pytest.mark.parametrize(
        ("first", "last", "expected"),
        [
            ("meteogrid", "validation", list(STEPS)),
            ("meteogrid", "meteogrid", ["step_01"]),
            ("filter", "validation", ["step_02", "step_03", "step_04", "step_05"]),
            ("nexus_gen", "nexus_gen", ["step_04"]),
            ("nexus_gen", "validation", ["step_04", "step_05"]),
            ("validation", "validation", ["step_05"]),
            ("Downscaling", "NEXUS_GEN", ["step_03", "step_04"]),
        ],
    )
    def test_exactly_the_steps_from_first_to_last_run(
        self, first: str, last: str, expected: list,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """In pipeline order, each step reading the one before it; resuming
        after an earlier run, or stopping early, but never with a gap."""
        # Arrange
        sut = make_processor(first_step=first, last_step=last)
        calls = record_steps(monkeypatch)

        # Act
        sut.run()

        # Assert
        assert [name for name, _ in calls] == expected

    def test_the_single_scenario_steps_run_once_per_scenario(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Steps 01, 04 and 05 take one scenario; 02 and 03 loop internally."""
        # Arrange
        sut = make_processor(rcp_scenarios=["RCP26", "RCP85"])
        calls = record_steps(monkeypatch)

        # Act
        sut.run()

        # Assert
        assert [(name, scenario_of(name, config)) for name, config in calls] == [
            ("step_01", "RCP26"),
            ("step_01", "RCP85"),
            ("step_02", None),
            ("step_03", None),
            ("step_04", "RCP26"),
            ("step_04", "RCP85"),
            ("step_05", "RCP26"),
            ("step_05", "RCP85"),
        ]

    def test_step_04_is_told_each_technologys_own_aggregation(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """Rooftop grouped and open-field per orientation, in one run."""
        # Arrange
        reference = tmp_path / "open_field.nc"
        reference.touch()
        sut = make_processor(
            technologies=["rooftop", "openfield"],
            path_technology_references={"openfield": str(reference)},
            aggregate_pv_generators={"openfield": False},
        )
        calls = record_steps(monkeypatch)

        # Act
        sut.write_gens_and_profiles_tables()

        # Assert
        assert [
            (config.technology.key, config.aggregate_pv_generators)
            for _, config in calls
        ] == [("rooftop", True), ("openfield", False)]


class TestAggregationIsChosenPerTechnology:
    """Whether a technology's generators are grouped is set for the run, or
    per technology, so rooftop and open-field can share a run."""

    @staticmethod
    def open_field_reference(tmp_path: Path) -> str:
        reference = tmp_path / "open_field.nc"
        reference.touch()
        return str(reference)

    @pytest.mark.parametrize("value", [True, False])
    def test_true_or_false_applies_to_every_technology(
        self, tmp_path: Path, value: bool
    ) -> None:
        # Arrange
        reference = self.open_field_reference(tmp_path)

        # Act
        sut = processor.Config(
            technologies=["rooftop", "openfield"],
            path_technology_references={"openfield": reference},
            aggregate_pv_generators=value,
        )

        # Assert
        assert sut.aggregates("rooftop") is value
        assert sut.aggregates("openfield") is value

    def test_a_table_sets_it_per_technology_under_any_spelling(self, tmp_path: Path) -> None:
        # Arrange
        reference = self.open_field_reference(tmp_path)

        # Act
        sut = processor.Config(
            technologies=["rooftop", "openfield"],
            path_technology_references={"openfield": reference},
            aggregate_pv_generators={"Open Field": False},
        )

        # Assert: a technology the table leaves out is grouped
        assert sut.aggregate_pv_generators == {"openfield": False}
        assert sut.aggregates("openfield") is False
        assert sut.aggregates("rooftop") is True

    @pytest.mark.parametrize(
        ("table", "error", "message"),
        [
            (
                {"rooftop": "no"}, TypeError,
                "aggregate_pv_generators.rooftop must be true or false, got 'no'",
            ),
            (
                {"openfield": False}, ValueError,
                "aggregate_pv_generators names ['openfield'], which this run does "
                "not process; technologies is ['rooftop']",
            ),
            (
                {"rooftop": True, "PV-roof": False}, ValueError,
                "aggregate_pv_generators names 'rooftop' twice, once as 'PV-roof'",
            ),
            # The message lists every registered alias, so only the type is asserted.
            ({"solar roof": False}, ValueError, None),
            (
                ["rooftop"], TypeError,
                "aggregate_pv_generators must be true or false, or a table of "
                "technologies, got ['rooftop']",
            ),
            (
                "false", TypeError,
                "aggregate_pv_generators must be true or false, or a table of "
                "technologies, got 'false'",
            ),
        ],
    )
    def test_an_unusable_setting_is_refused(
        self, table, error: type, message: str | None
    ) -> None:
        # Act & Assert
        with pytest.raises(error, match=None if message is None else re.escape(message)):
            processor.Config(aggregate_pv_generators=table)


class TestTheGridIsASetting:
    """Which transmission grid the generators are attached to."""

    def test_a_grid_without_a_bus_table_is_refused_naming_the_grids_there(
        self, tmp_path: Path
    ) -> None:
        """Before step 01, not in step 04 hours later."""
        # Arrange
        (tmp_path / "strgrid2017").mkdir()
        (tmp_path / "strgrid2017" / "nodeCodes_strgrid2017.xlsx").touch()
        sut = processor.Config(path_grid_data=str(tmp_path), grid="any_unknown_grid")
        message = (
            f"grid 'any_unknown_grid' has no bus table in {tmp_path}; grids "
            f"there: ['strgrid2017']"
        )

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut.check_inputs()

    def test_a_configured_grid_folder_is_where_the_table_is_looked_for(
        self, tmp_path: Path
    ) -> None:
        # Arrange
        (tmp_path / "strgrid2040").mkdir()
        (tmp_path / "strgrid2040" / "nodeCodes_strgrid2040.xlsx").touch()
        sut = processor.Config(path_grid_data=str(tmp_path), grid="strgrid2040")

        # Act & Assert: the table is found there
        sut.check_inputs()


class TestTheOrchestratorLogsThroughItsOwnLogger:
    """The module logs through its own logger, so a framework run can filter
    and route its output."""

    def test_step_01_logs_its_start_and_end_through_the_module_logger(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Arrange
        record_steps(monkeypatch)
        sut = make_processor(rcp_scenarios=["RCP85"])
        logger = "src.plugins.pv_climatedata_processor.climate_data_processor"

        # Act
        with caplog.at_level(logging.INFO):
            sut.map_meteogrid_to_buses()

        # Assert
        assert [(r.name, r.getMessage()) for r in caplog.records] == [
            (logger, "Starting step 01 for RCP85"),
            (logger, "Finished step 01 for RCP85"),
        ]
