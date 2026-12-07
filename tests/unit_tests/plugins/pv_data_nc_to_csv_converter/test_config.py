from pathlib import Path

import pytest

from src.plugins.pv_data_nc_to_csv_converter.config import MODULE_DIR, Config, PvType


class TestFromParameters:
    def test_converts_the_options_to_their_types(self) -> None:
        # Arrange
        parameters = {"grid": "g", "pv_type": "openfield", "nc_file": "open.nc"}

        # Act
        settings = Config.from_parameters(parameters)

        # Assert
        assert settings.pv_type == PvType.OPENFIELD

    def test_raises_for_an_unknown_pv_type(self) -> None:
        # Arrange
        parameters = {"grid": "g", "nc_file": "2009_roof.nc", "pv_type": "roof"}

        # Act & Assert
        with pytest.raises(ValueError):
            Config.from_parameters(parameters)

    def test_raises_listing_the_values_of_the_wrong_type(self) -> None:
        # Arrange: a quoted flag and a quoted year
        parameters = {"grid": "g", "nc_file": "2009_roof.nc", "generator_number_reduction": "false",
                      "climate_year": "2050"}

        # Act & Assert
        expected_message = ("Playlist values of the wrong type: generator_number_reduction = 'false', "
                            "climate_year = '2050'")
        with pytest.raises(ValueError, match=f"^{expected_message}$"):
            Config.from_parameters(parameters)

    def test_accepts_a_whole_number_for_a_decimal_setting(self) -> None:
        # Arrange
        parameters = {"grid": "g", "nc_file": "2009_roof.nc", "min_annual_energy_mwh": 1}

        # Act
        settings = Config.from_parameters(parameters)

        # Assert
        assert settings.min_annual_energy_mwh == 1

    def test_raises_for_an_unknown_parameter(self) -> None:
        # Arrange
        parameters = {"grid": "g", "nc_file": "2009_roof.nc", "flatroof_mode": "ew_optimized"}

        # Act & Assert
        with pytest.raises(TypeError):
            Config.from_parameters(parameters)


class TestConfigRules:
    @pytest.mark.parametrize(
        "settings",
        [
            {"nc_file": "2009_roof.nc"},
            {"grid": "g", "pv_type": PvType.OPENFIELD},
            {"grid": "g", "pv_type": PvType.ROOFTOP, "nc_file": "unitAziTilt_WhWp_zlib1_open-field.nc"},
            {"grid": "g", "pv_type": PvType.OPENFIELD, "nc_file": "open.nc", "generator_number_reduction": True},
            {"grid": "g", "pv_type": PvType.AGRIPV, "nc_file": "agri.nc", "aggregate_generators": True,
             "aggregation_scenario": "run1"},
            {"grid": "g", "nc_file": "2009_roof.nc", "aggregate_generators": True},
            {"grid": "g", "pv_type": PvType.ALPINE, "nc_file": "alpine_node.nc"},
            {"grid": "g", "pv_type": PvType.ALPINE, "nc_file": "5_node.nc"},
        ],
        ids=["without_grid", "without_nc_file", "rooftop_file_without_year", "reduce_openfield", "aggregate_agripv",
             "aggregate_without_scenario", "alpine_file_without_scenario", "alpine_file_without_prefix"],
    )
    def test_raises_for_settings_that_do_not_fit_together(self, settings: dict[str, object]) -> None:
        # Arrange: the settings come from the parameters

        # Act & Assert
        with pytest.raises(ValueError):
            Config(**settings)


class TestRooftopFileNames:
    @pytest.mark.parametrize(
        ("nc_file", "expected_profile_year", "expected_flatroof_label"),
        [
            ("profiles_grid_v2/scenario_FlatEW/2008_flat_ew_v2.nc", "2008", "FlatEW"),
            ("strgrid2040/2009_flat_ew_optimized_etasys16.nc", "2009", ""),
            ("/data/NC_data_input/2009_flat_ew_optimized_etasys16.nc", "2009", ""),
            ("2009_flat_ew_optimized_etasys16.nc", "2009", ""),
        ],
        ids=["scenario_folder", "other_folder", "absolute_path", "no_folder"],
    )
    def test_reads_the_weather_year_and_flatroof_label_from_nc_file(
        self, nc_file: str, expected_profile_year: str, expected_flatroof_label: str
    ) -> None:
        # Arrange
        sut = Config(grid="g", nc_file=nc_file)

        # Act
        file_names = (sut.profile_year, sut.flatroof_label)

        # Assert
        assert file_names == (expected_profile_year, expected_flatroof_label)


class TestAlpineScenario:
    @pytest.mark.parametrize(
        ("nc_file", "expected_scenario"),
        [("s5_node.nc", "5"), ("alpine/s12_community.nc", "12")],
    )
    def test_reads_the_scenario_from_the_file_name(self, nc_file: str, expected_scenario: str) -> None:
        # Arrange
        sut = Config(grid="g", pv_type=PvType.ALPINE, nc_file=nc_file)

        # Act
        scenario = sut.alpine_scenario

        # Assert
        assert scenario == expected_scenario


class TestOutputFiles:
    @pytest.mark.parametrize(
        ("settings", "expected_generator_table_file", "expected_profile_table_file"),
        [
            (Config(grid="g", nc_file="2009_roof.nc"), "NexusInput_genstab_newPV.csv",
             "NexusInput_profiles_newPV_mv.csv"),
            (Config(grid="g", pv_type=PvType.OPENFIELD, nc_file="open.nc"), "gens.csv", "profiles.csv"),
            (Config(grid="g", pv_type=PvType.AGRIPV, nc_file="agri.nc"), "gens.csv", "profiles.csv"),
            (Config(grid="g", pv_type=PvType.ALPINE, nc_file="s5_node.nc"), "gens.csv", "profiles.csv"),
        ],
        ids=["rooftop", "openfield", "agripv", "alpine"],
    )
    def test_returns_the_file_names_upload_res_data_reads(
        self, settings: Config, expected_generator_table_file: str, expected_profile_table_file: str
    ) -> None:
        # Arrange: settings come from the parameters

        # Act
        output_files = settings.output_files

        # Assert
        assert output_files.generator_table_file == expected_generator_table_file
        assert output_files.profile_table_file == expected_profile_table_file


class TestFolders:
    def test_reads_the_data_folders_from_the_module_folder_by_default(self) -> None:
        # Arrange
        sut = Config(grid="g", nc_file="2009_roof.nc")

        # Act
        folders = (sut.configuration_folder, sut.bus_data_folder, sut.nc_input_folder)

        # Assert
        assert folders == (MODULE_DIR / "Configuration data", MODULE_DIR / "Bus_data", MODULE_DIR / "NC_data_input")

    def test_reads_the_bus_table_of_the_grid(self, tmp_path: Path) -> None:
        # Arrange
        sut = Config(grid="strgrid2040", nc_file="2009_roof.nc", base_folder=str(tmp_path))

        # Act
        bus_table_file = sut.bus_table_file

        # Assert
        assert bus_table_file == tmp_path / "Bus_data" / "strgrid2040" / "nodeCodes_strgrid2040.xlsx"

    def test_reads_every_data_folder_from_the_base_folder(self, tmp_path: Path) -> None:
        # Arrange
        sut = Config(grid="g", nc_file="2018_annual_optimized_etasys16.nc", base_folder=str(tmp_path),
                     aggregation_scenario="run1")

        # Act
        folders = (sut.configuration_folder, sut.bus_data_folder, sut.new_units_file, sut.nc_input_folder,
                   sut.run_output_folder)

        # Assert
        assert folders == (
            tmp_path / "Configuration data",
            tmp_path / "Bus_data",
            tmp_path / "Aggregation_scenario" / "run1" / "NewUnits.xlsx",
            tmp_path / "NC_data_input",
            tmp_path / "CSV_data_output" / "g" / "2018" / "full",
        )

    @pytest.mark.parametrize(
        ("settings", "expected_subfolder"),
        [
            ({"grid": "g", "nc_file": "scenario_FlatEW/2009_flat_ew_v2.nc", "generator_number_reduction": True},
             "g/2009/FlatEW/genred"),
            ({"grid": "g", "nc_file": "2009_flat_ew_optimized_etasys16.nc"}, "g/2009/full"),
            ({"grid": "g", "pv_type": PvType.AGRIPV, "nc_file": "agri.nc"}, "agripv/g"),
        ],
        ids=["rooftop", "rooftop_without_label", "agripv"],
    )
    def test_names_the_run_output_folder_after_the_options(
        self, tmp_path: Path, settings: dict[str, object], expected_subfolder: str
    ) -> None:
        # Arrange
        sut = Config(output_folder=str(tmp_path), **settings)

        # Act
        folder = sut.run_output_folder

        # Assert
        assert folder == tmp_path / expected_subfolder

    def test_puts_the_aggregated_folder_next_to_the_run_output_folder(self, tmp_path: Path) -> None:
        # Arrange
        sut = Config(grid="g", nc_file="scenario_FlatEW/2009_flat_ew_v2.nc", output_folder=str(tmp_path))

        # Act
        folder = sut.aggregated_output_folder

        # Assert
        assert folder == tmp_path / "g" / "2009" / "FlatEW" / "aggregated"
