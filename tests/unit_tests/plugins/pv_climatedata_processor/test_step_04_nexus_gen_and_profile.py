"""Tests for `step_04_nexus_gen_and_profile.py`: its config, context and run."""

import dataclasses
import os
from pathlib import Path
from types import ModuleType

import pytest

from src.plugins.pv_climatedata_processor import (
    technologies,
)
from .conftest import (
    ROOFTOP_RUN,
    step_04_config,
)


class TestRun:
    """`run(config)` builds one context and hands this run's generator groups on."""

    def test_the_config_reaches_the_context_and_the_groups_both_later_stages(
        self, step_04: ModuleType, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Arrange
        config = step_04_config(climate_scenario="RCP85")
        groups = object()
        contexts: list[object] = []
        received: list[tuple[str, object]] = []

        class FakeContext:
            def __init__(self, config: object) -> None:
                contexts.append(config)
                self.config_dir = "configuration"

        costs, gen_defaults, profile_defaults = object(), object(), object()
        monkeypatch.setattr(step_04, "ExportContext", FakeContext)
        monkeypatch.setattr(step_04, "aggregate_to_gens", lambda ctx: groups)
        monkeypatch.setattr(step_04, "read_gens_costs", lambda folder, variant: costs)
        monkeypatch.setattr(
            step_04, "read_gen_defaults", lambda folder, key: gen_defaults
        )
        monkeypatch.setattr(step_04, "read_profile_defaults", lambda folder: profile_defaults)
        monkeypatch.setattr(
            step_04, "write_gens_table",
            lambda ctx, handed, *read: received.append(("generator", handed, *read)),
        )
        monkeypatch.setattr(
            step_04, "write_profiles_table",
            lambda ctx, handed, *read: received.append(("profiles", handed, *read)),
        )

        # Act
        step_04.run(config)

        # Assert
        assert len(contexts) == 1 and contexts[0] is config
        assert received == [
            ("generator", groups, costs, gen_defaults),
            ("profiles", groups, profile_defaults),
        ]


class TestStep04Config:
    """What a config leaves empty falls back to its documented default."""

    @pytest.mark.parametrize(
        ("field", "default"),
        [
            ("input_data_path", ("nexus_run_highresolution_dataset", "2009", "winteropt")),
            ("grid_data_path", ("grid_data",)),
        ],
    )
    def test_an_empty_input_path_falls_back(
        self, field: str, default: tuple
    ) -> None:
        """Empty means not configured: taking it at face value would resolve
        every input relative to the current directory."""
        # Act
        result = step_04_config(climate_scenario="RCP26", **{field: ""})

        # Assert
        assert getattr(result, field) == os.path.join(result.base_dir, *default)


class TestTheContextHasNoSideEffects:
    """Constructing a context creates nothing on disk."""

    def test_building_a_context_creates_nothing(
        self, step_04: ModuleType, tmp_path: Path
    ) -> None:
        """Constructing a context creates no file or folder."""
        # Arrange
        config = step_04_config(
            climate_scenario="RCP26", target_years=[2030], base_dir=str(tmp_path)
        )
        sut = step_04.ExportContext

        # Act
        context = sut(config)

        # Assert
        assert list(tmp_path.iterdir()) == []
        assert not os.path.exists(context.output_dir)
        assert not os.path.exists(context.diagnostics_dir)

    def test_every_folder_the_context_names_carries_the_technology(
        self, step_04: ModuleType, tmp_path: Path
    ) -> None:
        """So a second technology's export cannot land on the first's, nor a
        second historic reference file's on the first's."""
        # Arrange
        reference = tmp_path / "agri_scenario2.nc"
        reference.touch()
        technology = dataclasses.replace(technologies.TECHNOLOGIES["rooftop"], key="agri")
        config = step_04_config(
            climate_scenario="RCP26", target_years=[2030], base_dir=str(tmp_path),
            technology=technology, historic_reference_path=str(reference),
        )

        # Act
        context = step_04.ExportContext(config)

        # Assert
        assert Path(context.output_dir).relative_to(tmp_path).parts == (
            "output", "final_results", "strgrid2017", "agri", "agri_scenario2", "RCP26", "2030", "winteropt",
        )
        assert Path(context.diagnostics_dir).relative_to(tmp_path).parts == (
            "output", "diagnostics", "strgrid2017", "agri", "agri_scenario2", "RCP26",
        )
        assert context.run_folder == os.path.join("agri", "agri_scenario2")

    def test_the_installations_workbook_is_written_to_the_inspection_tree(
        self, step_04: ModuleType, tmp_path: Path
    ) -> None:
        """Not beside NewUnits.xlsx in the input directory."""
        # Arrange
        config = step_04_config(
            climate_scenario="RCP26", target_years=[2030], base_dir=str(tmp_path),
            input_data_path=str(tmp_path / "input"),
        )

        # Act
        sut = step_04.ExportContext(config)

        # Assert
        assert Path(sut.installations_file).parent == Path(sut.diagnostics_dir)
        assert Path(sut.installations_file).parent != Path(sut.config.input_data_path)

    def test_two_grids_export_apart(self, step_04: ModuleType, tmp_path: Path) -> None:
        """The same run attached to strgrid2040 must not land on strgrid2017's."""
        # Act
        contexts = {
            grid: step_04.ExportContext(step_04_config(
                climate_scenario="RCP26", target_years=[2030], base_dir=str(tmp_path), grid=grid,
            ))
            for grid in ("strgrid2017", "strgrid2040")
        }

        # Assert
        assert Path(contexts["strgrid2040"].output_dir).relative_to(tmp_path).parts == (
            "output", "final_results", "strgrid2040", "rooftop", "2016_flat_ew_optimized",
            "RCP26", "2030", "winteropt",
        )
        assert Path(contexts["strgrid2040"].diagnostics_dir).relative_to(tmp_path).parts == (
            "output", "diagnostics", "strgrid2040", "rooftop", "2016_flat_ew_optimized", "RCP26",
        )
        assert contexts["strgrid2017"].output_dir != contexts["strgrid2040"].output_dir

    def test_no_declared_file_means_the_default_names_the_folders(
        self, step_04: ModuleType, tmp_path: Path
    ) -> None:
        # Act
        context = step_04.ExportContext(
            step_04_config(climate_scenario="RCP26", target_years=[2030], base_dir=str(tmp_path))
        )

        # Assert
        assert context.run_folder == ROOFTOP_RUN

    def test_the_directories_appear_when_they_are_asked_for(
        self, step_04: ModuleType, tmp_path: Path
    ) -> None:
        """The stages call these immediately before writing."""
        # Arrange
        config = step_04_config(
            climate_scenario="RCP26", target_years=[2030], base_dir=str(tmp_path)
        )
        sut = step_04.ExportContext(config)

        # Act
        output = sut.create_output_dir()
        inspection = sut.create_diagnostics_dir()

        # Assert
        assert os.path.isdir(output)
        assert os.path.isdir(inspection)
        assert output == sut.output_dir
        assert inspection == sut.diagnostics_dir
