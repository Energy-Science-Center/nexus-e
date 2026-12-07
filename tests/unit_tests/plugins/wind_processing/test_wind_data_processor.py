from pathlib import Path

import pytest
import tomli_w
import tomli as tomllib

from src.plugins.wind_processing.common import wind_municipality_summary
from src.plugins.wind_processing.preprocessing import (
    step01_wind_masks,
    step02_wind_raster_cap,
    step03_wind_municipality_csv_to_nc,
    step04_wind_municipality_cap,
)
from src.plugins.wind_processing.nexus_input import (
    step05_wind_turbine_placement,
    step06_wind_node_nc,
    step07_wind_node_nc_to_nexuse,
)
from src.plugins.wind_processing.tools import (
    step08_wind_node_nc_summary,
    step09_wind_node_nc_plots,
    step10_wind_capacity_potential,
    step11_wind_node_nc_comparison,
)
from src.plugins.wind_processing.common.wind_config import Turbine, config_from_parameters
from src.plugins.wind_processing.wind_data_processor import (
    README_FIGURES_DIR,
    WindDataProcessor,
)

STEP_MODULES = [
    step01_wind_masks,
    step02_wind_raster_cap,
    step03_wind_municipality_csv_to_nc,
    step04_wind_municipality_cap,
    step05_wind_turbine_placement,
    step06_wind_node_nc,
    step07_wind_node_nc_to_nexuse,
    step08_wind_node_nc_summary,
    step09_wind_node_nc_plots,
    step10_wind_capacity_potential,
    step11_wind_node_nc_comparison,
]

ANY_YEAR = 2019
ANY_TURBINE = "leitwind_ltw90_2000"
ANY_RUN_TAG = "any_run"
ANY_MASKS_VERSION = "any_version"
ANY_TURBINE_ENTRY = {
    "name": ANY_TURBINE, "capacity_mw": 2.0, "rotor_diameter_m": 90, "band": 1, "landscape_zone": 3,
}
PLAYLIST_PATH = Path(__file__).parents[4] / "modules_playlists" / "wind_data_processor.toml"


def node_nc_dir_of(root: Path) -> Path:
    """Return the node NetCDF folder of the test settings below root."""
    return root / "node_nc" / ANY_RUN_TAG / "strgrid2017" / "combined_turbines"


def playlist_parameters() -> dict:
    """Return the module parameters of the shipped playlist, which must set every setting."""
    with open(PLAYLIST_PATH, "rb") as f:
        return tomllib.load(f)["modules"][0]["parameters"]


def make_processor(tmp_path: Path, monkeypatch, **parameters) -> tuple[WindDataProcessor, list]:
    """Return a processor rooted at tmp_path whose step modules are recorded instead of run."""
    processor = WindDataProcessor(
        parameters={
            **playlist_parameters(),
            "path_to_data": str(tmp_path),
            "municipality_nc_uncapped_path": "municipality_nc",
            "wind_data_year": ANY_YEAR,
            "turbines": [ANY_TURBINE_ENTRY],
            "run_tag": ANY_RUN_TAG,
            "masks_version": ANY_MASKS_VERSION,
            **parameters,
        }
    )
    script_configs: list = []
    for module in STEP_MODULES:
        monkeypatch.setattr(module, "main", lambda config: script_configs.append(config))
    return processor, script_configs


class TestConfigFromParameters:

    def test_playlist_parameters_give_a_config(self):
        # Act
        config = config_from_parameters(playlist_parameters())

        # Assert
        assert config.turbines
        assert config.cf_cap == 0.30

    def test_defaults_fill_what_the_playlist_leaves_out_and_the_playlist_overrides(self):
        # Arrange
        parameters = playlist_parameters()
        assert "masks_epsg" not in parameters
        parameters["cf_cap"] = 0.33
        parameters["nexus_cost_technology"] = "any_technology"

        # Act
        config = config_from_parameters(parameters)

        # Assert
        assert config.masks_epsg == "EPSG:4326"
        assert config.nexus_cost_technology == "any_technology"
        assert config.cf_cap == 0.33

    @pytest.mark.parametrize("setting", ["wind_data_year", "path_to_data", "cf_cap"])
    def test_missing_setting_raises(self, setting: str):
        # Arrange
        parameters = playlist_parameters()
        del parameters[setting]

        # Act & Assert
        with pytest.raises(ValueError, match=setting):
            config_from_parameters(parameters)


class TestValidateCfCap:

    @pytest.mark.parametrize("cf_cap", [0.25, 0.2])
    def test_cap_not_above_the_threshold_raises(self, tmp_path: Path, monkeypatch, cf_cap: float):
        # Act & Assert
        with pytest.raises(ValueError, match="cf_cap"):
            make_processor(tmp_path, monkeypatch, cf_cap=cf_cap)


class TestRunTag:

    @pytest.mark.parametrize("setting", ["run_tag", "masks_version"])
    def test_empty_tag_raises(self, tmp_path: Path, monkeypatch, setting: str):
        # Act & Assert
        with pytest.raises(ValueError, match=setting):
            make_processor(tmp_path, monkeypatch, **{setting: " "})

    def test_tag_and_defaults_give_the_folders_of_the_existing_data(
        self, tmp_path: Path, monkeypatch
    ):
        # Arrange: the playlist tags of the data on disk, the folder bases of the Config defaults
        parameters = {
            key: value for key, value in playlist_parameters().items() if key != "path_to_data"
        }
        processor = WindDataProcessor(
            parameters={
                **parameters, "path_to_data": str(tmp_path), "run_tag": "2026-11-01",
                "masks_version": "2026-09-02", "strgrid": "strgrid2017",
            }
        )

        # Act & Assert
        assert processor._masks_combined_dir == tmp_path / "combined_mask/2026-09-02"
        assert processor._raster_capped_dir == tmp_path / "high-spatial-resolution/2026-11-01"
        assert processor._muni_nc_capped_dir == tmp_path / "municipality_nc/2026-11-01"
        assert processor._geojson_dir == tmp_path / "turbine_placement/geojson/2026-11-01"
        assert processor._placement_validation_dir == (
            tmp_path / "validation/turbine_placement/2026-11-01"
        )
        assert processor._node_validation_dir == tmp_path / "validation/node_nc/2026-11-01"
        assert processor._node_nc_dir == (
            tmp_path / "node_nc/2026-11-01/strgrid2017/combined_turbines"
        )
        assert processor._nexus_csv_dir == (
            tmp_path / "nexuse_output_csv/2026-11-01/strgrid2017/combined_turbines"
        )
        assert processor._analysis_dir == tmp_path / "analysis/2026-11-01"
        assert processor._muni_nc_dir == tmp_path / "municipality_nc"


class TestValidateWindRasterInputDir:

    def test_input_folder_equal_to_output_folder_raises(self, tmp_path: Path, monkeypatch):
        # Act & Assert
        with pytest.raises(ValueError, match="wind_raster_uncapped_dir"):
            make_processor(
                tmp_path, monkeypatch,
                wind_raster_uncapped_dir=f"rasters/{ANY_RUN_TAG}", wind_raster_capped_dir="rasters",
            )


class TestTurbine:

    def test_config_builds_turbine_objects_from_a_minimal_dict(self):
        # Arrange
        parameters = playlist_parameters()
        parameters["turbines"] = [
            {"name": "any_turbine", "capacity_mw": 2.0, "rotor_diameter_m": 90},
            {"name": "other", "capacity_mw": 4.0, "rotor_diameter_m": 120, "band": 2,
             "landscape_zone": 1},
        ]

        # Act
        config = config_from_parameters(parameters)

        # Assert
        assert config.turbines == [
            Turbine("any_turbine", 2.0, 90),
            Turbine("other", 4.0, 120, band=2, landscape_zone=1),
        ]
        assert config.turbines[0].band is None

    @pytest.mark.parametrize("key", ["name", "capacity_mw", "rotor_diameter_m"])
    def test_missing_key_raises(self, key: str):
        # Arrange
        entry = {"name": "any_turbine", "capacity_mw": 2.0, "rotor_diameter_m": 90}
        del entry[key]

        # Act & Assert
        with pytest.raises(ValueError, match=key):
            Turbine.from_dict(entry)

    def test_toml_round_trip_keeps_the_turbines(self, tmp_path: Path):
        # Arrange
        turbines = [Turbine("a", 2.0, 90), Turbine("b", 4.0, 120, band=2, landscape_zone=1)]
        path = tmp_path / "turbines.toml"
        with open(path, "wb") as f:
            tomli_w.dump({"turbines": [t.to_dict() for t in turbines]}, f)

        # Act
        with open(path, "rb") as f:
            read = [Turbine.from_dict(entry) for entry in tomllib.load(f)["turbines"]]

        # Assert
        assert read == turbines


class TestTurbineTypes:

    def test_only_turbines_with_a_landscape_zone_are_placed(self, tmp_path: Path, monkeypatch):
        # Arrange
        unplaced = {"name": "unplaced_turbine", "capacity_mw": 2.35, "rotor_diameter_m": 92}
        processor, _ = make_processor(
            tmp_path, monkeypatch, turbines=[ANY_TURBINE_ENTRY, unplaced]
        )

        # Act
        turbine_types = processor._turbine_types()

        # Assert
        assert turbine_types == [ANY_TURBINE]


class TestDataPaths:

    def test_strgrid_names_the_folder_and_the_files_of_the_node_mapping(
        self, tmp_path: Path, monkeypatch
    ):
        # Arrange
        processor, _ = make_processor(tmp_path, monkeypatch, strgrid="strgrid2040")
        strgrid_dir = tmp_path / processor._WindDataProcessor__settings.strgrid_path / "strgrid2040"

        # Act & Assert
        assert processor._node_mapping_pickle == strgrid_dir / "munis_to_nodes_strgrid2040.pickle"
        assert processor._node_codes_xlsx == strgrid_dir / "nodeCodes_strgrid2040.xlsx"

    def test_relative_path_resolves_under_path_to_data(self, tmp_path: Path, monkeypatch):
        # Arrange
        processor, script_configs = make_processor(
            tmp_path, monkeypatch, run_municipality_csv=True
        )

        # Act
        processor._run_municipality_csv()

        # Assert
        assert script_configs[0]["paths"]["municipality_nc_dir"] == str(tmp_path / "municipality_nc")


class TestStepMasks:

    def test_mask_folders_lie_under_path_to_data(self, tmp_path: Path, monkeypatch):
        # Arrange
        processor, script_configs = make_processor(
            tmp_path,
            monkeypatch,
            masks_biodiversity_path="any_bio",
            masks_landscape_path="any_landscape",
            masks_combined_path="any_combined",
        )

        # Act
        processor._run_masks()

        # Assert
        assert script_configs[0]["paths"] == {
            "masks_biodiversity_path": str(tmp_path / "any_bio"),
            "masks_landscape_path": str(tmp_path / "any_landscape"),
            "masks_combined_path": str(tmp_path / "any_combined" / ANY_MASKS_VERSION),
        }


class TestResolveWindRaster:

    @pytest.mark.parametrize("raster_key", ["2016", "mean_2018_2019"])
    def test_raster_by_year_or_label(self, tmp_path: Path, monkeypatch, raster_key: str):
        # Arrange
        raster_files = {"2016": "raster_2016.tif", "mean_2018_2019": "raster_mean.tif"}
        processor, _ = make_processor(
            tmp_path,
            monkeypatch,
            wind_raster_capped_dir="rasters",
            wind_raster_files={**raster_files, str(ANY_YEAR): "raster_any.tif"},
        )

        # Act
        raster = processor._resolve_wind_raster(raster_key)

        # Assert
        assert raster == tmp_path / "rasters" / ANY_RUN_TAG / raster_files[raster_key]

    def test_unknown_key_raises(self, tmp_path: Path, monkeypatch):
        # Arrange
        processor, _ = make_processor(tmp_path, monkeypatch)

        # Act & Assert
        with pytest.raises(ValueError, match="unknown_label"):
            processor._resolve_wind_raster("unknown_label")


@pytest.fixture
def summary_paths(monkeypatch) -> list[str]:
    """Record the summary Excel paths the orchestrator writes for an existing municipality NetCDF."""
    paths: list[str] = []
    monkeypatch.setattr(
        step03_wind_municipality_csv_to_nc.MunicipalityWindDataProcessor,
        "from_netcdf_processor",
        staticmethod(lambda nc_path: "any_processor"),
    )
    monkeypatch.setattr(
        wind_municipality_summary, "save_summary_excel", lambda processor, path: paths.append(path)
    )
    return paths


class TestStepWindRasters:

    def test_step_config_lists_the_rasters_and_the_mean(self, tmp_path: Path, monkeypatch):
        # Arrange
        processor, script_configs = make_processor(
            tmp_path, monkeypatch,
            wind_raster_uncapped_dir="originals",
            wind_raster_capped_dir="capped",
            wind_raster_files={
                "2016": "r2016.tif", "2018": "r2018.tif", "2019": "r2019.tif",
                "mean_2018_2019": "mean.tif",
            },
        )

        # Act
        processor._run_raster_cap()

        # Assert
        config = script_configs[0]
        assert config["paths"] == {
            "input_dir": str(tmp_path / "originals"),
            "output_dir": str(tmp_path / "capped" / ANY_RUN_TAG),
        }
        assert config["processing"]["cf_cap"] == processor._WindDataProcessor__settings.cf_cap
        assert config["processing"]["raster_files"] == ["r2016.tif", "r2018.tif", "r2019.tif"]
        assert config["processing"]["mean"] == {
            "inputs": ["r2018.tif", "r2019.tif"], "output": "mean.tif",
        }


class TestValidateMunicipalityNcCappedPath:

    def test_capped_folder_equal_to_uncapped_folder_raises(self, tmp_path: Path, monkeypatch):
        # Act & Assert
        with pytest.raises(ValueError, match="municipality_nc_capped_path"):
            make_processor(
                tmp_path, monkeypatch,
                municipality_nc_uncapped_path=f"same/{ANY_RUN_TAG}",
                municipality_nc_capped_path="same",
            )


class TestStepMunicipalityCap:

    def test_step_config_lists_the_turbine_types_and_folders(self, tmp_path: Path, monkeypatch):
        # Arrange
        processor, script_configs = make_processor(
            tmp_path, monkeypatch, municipality_nc_capped_path="capped", cf_cap=0.31
        )

        # Act
        processor._run_municipality_cap()

        # Assert
        config = script_configs[0]
        assert config["time"] == {"years": processor._get_nc_years()}
        assert config["paths"] == {
            "input_dir": str(tmp_path / "municipality_nc"),
            "output_dir": str(tmp_path / "capped" / ANY_RUN_TAG),
        }
        assert config["processing"]["cf_cap"] == 0.31
        assert config["processing"]["turbine_types"] == [ANY_TURBINE]

    def test_wind_atlas_mode_does_not_cap(self, tmp_path: Path, monkeypatch):
        # Arrange
        processor, script_configs = make_processor(
            tmp_path, monkeypatch, use_wind_atlas=True, wind_placement_tif=None
        )

        # Act
        processor._run_municipality_cap()

        # Assert
        assert script_configs == []


class TestNodeNcReadsMunicipalityNc:

    @pytest.mark.parametrize(
        ("use_wind_atlas", "expected_dir"),
        [(False, f"capped/{ANY_RUN_TAG}"), (True, "municipality_nc")],
    )
    def test_wind_topo_reads_the_capped_files_and_the_atlas_the_uncapped_ones(
        self, tmp_path: Path, monkeypatch, use_wind_atlas: bool, expected_dir: str
    ):
        # Arrange
        processor, _ = make_processor(
            tmp_path, monkeypatch, municipality_nc_capped_path="capped",
            use_wind_atlas=use_wind_atlas, wind_placement_tif=None,
        )

        # Act
        config = processor._get_node_nc_config(ANY_YEAR, tmp_path / "node_nc")

        # Assert
        assert config["paths"]["municipality_nc_base_dir"] == str(tmp_path / expected_dir)


class TestStepMunicipalityCsv:

    @pytest.mark.parametrize(
        ("overwrite", "expected_runs", "expected_summaries"), [(False, 0, 1), (True, 1, 0)]
    )
    def test_existing_netcdf_is_only_replaced_with_overwrite(
        self,
        tmp_path: Path,
        monkeypatch,
        summary_paths: list[str],
        overwrite: bool,
        expected_runs: int,
        expected_summaries: int,
    ):
        # Arrange
        existing_nc = tmp_path / "municipality_nc" / f"municipality_nc_{ANY_YEAR}_{ANY_TURBINE}.nc"
        existing_nc.parent.mkdir(parents=True)
        existing_nc.touch()
        processor, script_configs = make_processor(
            tmp_path, monkeypatch, overwrite_municipality_nc=overwrite
        )

        # Act
        processor._run_municipality_csv()

        # Assert
        assert len(script_configs) == expected_runs
        assert len(summary_paths) == expected_summaries

    def test_kept_netcdf_gets_its_summary_next_to_it(
        self, tmp_path: Path, monkeypatch, summary_paths: list[str]
    ):
        # Arrange
        existing_nc = tmp_path / "municipality_nc" / f"municipality_nc_{ANY_YEAR}_{ANY_TURBINE}.nc"
        existing_nc.parent.mkdir(parents=True)
        existing_nc.touch()
        processor, _ = make_processor(tmp_path, monkeypatch, overwrite_municipality_nc=False)

        # Act
        processor._run_municipality_csv()

        # Assert
        expected_name = f"municipality_summary_{ANY_TURBINE}_{ANY_YEAR}.xlsx"
        assert summary_paths == [str(existing_nc.parent / expected_name)]

    @pytest.mark.parametrize(
        ("test_run", "expected_output_dir"),
        [(True, Path("municipality_nc") / "debug"), (False, Path("municipality_nc"))],
    )
    def test_test_run_writes_to_debug_folder(
        self, tmp_path: Path, monkeypatch, test_run: bool, expected_output_dir: Path
    ):
        # Arrange
        processor, script_configs = make_processor(
            tmp_path, monkeypatch, test_municipality_csv=test_run
        )

        # Act
        processor._run_municipality_csv()

        # Assert
        municipality_nc_dir = Path(script_configs[0]["paths"]["municipality_nc_dir"])
        assert municipality_nc_dir == tmp_path / expected_output_dir


class TestWindAtlasMode:

    @pytest.mark.parametrize(
        ("use_wind_atlas", "expected_placement_id", "expected_dir"),
        [(True, "windatlas", Path("any_base") / "windatlas"), (False, "2019", Path("any_base"))],
    )
    def test_outputs_go_to_the_wind_atlas_folder(
        self,
        tmp_path: Path,
        monkeypatch,
        use_wind_atlas: bool,
        expected_placement_id: str,
        expected_dir: Path,
    ):
        # Arrange
        processor, _ = make_processor(
            tmp_path, monkeypatch, use_wind_atlas=use_wind_atlas, wind_placement_tif=None
        )

        # Act
        placement_id = processor._get_placement_id()
        output_dir = processor._get_mode_dir(Path("any_base"))

        # Assert
        assert placement_id == expected_placement_id
        assert output_dir == expected_dir


class TestRun:

    def test_every_step_builds_its_config(self, tmp_path: Path, monkeypatch):
        # Arrange
        step_flags = {
            name: True
            for name in playlist_parameters()
            if name.startswith("run_") and name != "run_tag"
        }
        processor, script_configs = make_processor(
            tmp_path, monkeypatch, selected_masks=["any_mask"], **step_flags
        )

        # Act
        processor.run()

        # Assert: masks, raster cap, municipality CSV, municipality cap, placement, node NetCDF per
        # year, Nexus-e, summary, plots, capacity potential, comparison.
        n_years = len(processor._get_nc_years())
        assert len(script_configs) == 10 + n_years


class TestRunTools:

    @pytest.fixture
    def processor_and_configs(self, tmp_path: Path, monkeypatch, request):
        parameters = getattr(request, "param", {})
        return make_processor(
            tmp_path, monkeypatch, nexus_path_nc_folder="node_nc",
            placement_geojson_path="geojson", cantons_shapefile_path="cantons.shp",
            analysis_path="analysis", strgrid="strgrid2017",
            **{"use_wind_atlas": False, **parameters},
        )

    def test_summary_reads_the_node_netcdf_folder_and_writes_to_the_analysis_folder(
        self, tmp_path: Path, processor_and_configs
    ):
        # Arrange
        processor, script_configs = processor_and_configs

        # Act
        processor._run_node_nc_summary()

        # Assert
        assert script_configs[0]["paths"] == {
            "nc_dir": str(node_nc_dir_of(tmp_path)),
            "output_dir": str(tmp_path / "analysis" / ANY_RUN_TAG),
        }

    @pytest.mark.parametrize(
        "processor_and_configs", [{"use_wind_atlas": True}], indirect=True
    )
    def test_wind_atlas_run_summarises_its_folder_and_the_comparison_reads_the_base_folder(
        self, tmp_path: Path, processor_and_configs
    ):
        # Arrange
        processor, script_configs = processor_and_configs
        base_dir = node_nc_dir_of(tmp_path)

        # Act
        processor._run_node_nc_summary()
        processor._run_node_nc_comparison()

        # Assert
        assert script_configs[0]["paths"]["nc_dir"] == str(base_dir / "windatlas")
        assert script_configs[1]["paths"] == {
            "nc_dir": str(base_dir), "output_dir": str(tmp_path / "analysis" / ANY_RUN_TAG),
        }

    @pytest.mark.parametrize(
        ("update_figures", "expected_figures_dir"),
        [(True, str(README_FIGURES_DIR)), (False, None)],
    )
    def test_plots_get_the_readme_folder_only_when_the_figures_are_updated(
        self, tmp_path: Path, monkeypatch, update_figures: bool, expected_figures_dir
    ):
        # Arrange
        processor, script_configs = make_processor(
            tmp_path, monkeypatch, analysis_path="analysis",
            plots_update_readme_figures=update_figures,
        )

        # Act
        processor._run_node_nc_plots()

        # Assert
        assert script_configs[0]["paths"] == {
            "analysis_dir": str(tmp_path / "analysis" / ANY_RUN_TAG),
            **({"readme_figures_dir": expected_figures_dir} if update_figures else {}),
        }

    def test_capacity_potential_reads_the_placement_geojsons_and_the_canton_shapefile(
        self, tmp_path: Path, processor_and_configs
    ):
        # Arrange
        processor, script_configs = processor_and_configs

        # Act
        processor._run_capacity_potential()

        # Assert
        assert script_configs[0]["paths"] == {
            "geojson_dir": str(tmp_path / "geojson" / ANY_RUN_TAG),
            "cantons_path": str(tmp_path / "cantons.shp"),
            "municipalities_path": str(tmp_path / "municipality_shp" / "municipality_shp.shp"),
            "output_dir": str(tmp_path / "analysis" / ANY_RUN_TAG),
        }
