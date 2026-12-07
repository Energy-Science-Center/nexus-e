"""Tests for `step_02_filter_and_scale.py`."""

import dataclasses
import os
import re
from collections.abc import Callable
from pathlib import Path
from types import ModuleType

import numpy as np
import pandas as pd
import pytest
import xarray as xr
from .conftest import CALIBRATION_YEARS, ROOFTOP, step_02_config


def write_historic_file(
    path: Path,
    azimuth: int = 180,
    name: str = "CH_RES_PV_Test_Bus_220_35_180_1-10kW",
    tilt: int = 35,
) -> None:
    """Write a one-unit historic reference file with `Wp` and `name`, no `specificPower`.

    Both are (unit, azimuth, tilt, size_class), as on rooftop's
    2016_flat_ew_optimized.nc, where `Wp` has shape (135, 6, 9, 5).
    """
    xr.Dataset(
        {
            "Wp": (("unit", "azimuth", "tilt", "size_class"), np.ones((1, 1, 1, 1))),
            "name": (
                ("unit", "azimuth", "tilt", "size_class"),
                np.array([name], dtype=object).reshape(1, 1, 1, 1),
            ),
        },
        coords={"unit": [0], "azimuth": [azimuth], "tilt": [tilt], "size_class": [0]},
    ).to_netcdf(path)


def write_three_dimensional_historic_file(path: Path, azimuths: list[int]) -> None:
    """One unit whose `Wp` and `name` have no size_class axis.

    The shape agri's and open-field's historic reference files give `Wp`:
    (unit, azimuth, tilt).
    """
    shape = (1, len(azimuths), 1)
    xr.Dataset(
        {
            "Wp": (("unit", "azimuth", "tilt"), np.ones(shape)),
            "name": (
                ("unit", "azimuth", "tilt"),
                np.full(shape, "CH_RES_PV_Test_Bus_220_45_180_x", dtype=object),
            ),
        },
        coords={"unit": [0], "azimuth": azimuths, "tilt": [45]},
    ).to_netcdf(path)


def write_two_unit_historic(path: Path) -> None:
    """Two units, one azimuth, tilts 0 and 35, two size classes, three hours.

    Annual sums per (unit, tilt): unit 0 gives 3 and 6; unit 1 gives 9 and
    an all-NaN series. `Wp` marks as installed: unit 0 both tilts (tilt 0 in
    both size classes), unit 1 only tilt 35. So unit 1's tilt 0 is not
    installed, and its tilt 35 is installed but empty.
    """
    power = np.empty((2, 3, 1, 2))   # unit, time, azimuth, tilt
    power[0, :, 0, 0] = 1.0          # unit 0, tilt 0  -> annual sum 3
    power[0, :, 0, 1] = 2.0          # unit 0, tilt 35 -> annual sum 6
    power[1, :, 0, 0] = 3.0          # unit 1, tilt 0  -> not installed
    power[1, :, 0, 1] = np.nan       # unit 1, tilt 35 -> installed, no data

    wp = np.array(                   # unit, azimuth, tilt, size_class
        [
            [[[1.0, 1.0], [1.0, 0.0]]],
            [[[0.0, 0.0], [1.0, 0.0]]],
        ]
    )
    xr.Dataset(
        {
            "specificPower": (("unit", "time", "azimuth", "tilt"), power),
            "Wp": (("unit", "azimuth", "tilt", "size_class"), wp),
        },
        coords={
            "unit": [0, 1],
            "time": pd.date_range("2016-01-01", periods=3, freq="h"),
            "azimuth": [180],
            "tilt": [0, 35],
            "size_class": [0, 1],
        },
    ).to_netcdf(path)


# Rooftop's default reference: the paths are named after it.
ROOFTOP_REFERENCE = "historic_pv_data/2016_flat_ew_optimized.nc"

# A technology whose `Wp` has no size_class axis, read from a declared file.
THREE_DIMENSIONAL = dataclasses.replace(
    ROOFTOP,
    default_historic_reference=None,
    required_dims=("unit", "azimuth", "tilt"),
    required_vars=("Wp", "name"),
    wp_dims=("unit", "azimuth", "tilt"),
)

# Rooftop read from a declared file that carries `Wp` and `name` only.
DECLARED_ROOFTOP = dataclasses.replace(
    ROOFTOP,
    default_historic_reference=None,
    required_dims=("unit", "azimuth", "tilt", "size_class"),
    required_vars=("Wp", "name"),
)


def with_rooftop_weights(installed: dict) -> dict:
    """{bus: [column]} as step 02 builds it: each column with rooftop's weights."""
    weights_of = ROOFTOP.get_climate_weights(None)
    return {
        bus: {column: weights_of(column, bus) for column in columns}
        for bus, columns in installed.items()
    }


def folders_in(step_02: ModuleType, base: Path):
    """A scenario's folders, all directly inside `base`: `filtered` and
    `scaled` sit in the temp base, so it is `base` itself."""
    return step_02.ScenarioFolders(
        bus_climate_data=str(base / "substation_data"),
        temp_base=str(base),
        climate_years=str(base / "climate_years"),
    )


def make_folders(step_02: ModuleType, base: Path):
    """Create every folder `folders_in(step_02, base)` names, and return it."""
    folders = folders_in(step_02, base)
    for folder in (
        folders.bus_climate_data, folders.filtered, folders.scaled, folders.climate_years
    ):
        os.makedirs(folder, exist_ok=True)
    return folders


def read_installed_columns(
    step_02: ModuleType, path: Path | str, technology
) -> dict:
    """`_get_installed_columns` on a historic reference file, opened as the step opens it."""
    with technology.read_historic_reference(str(path)) as reference:
        return step_02._get_installed_columns(reference, technology)


def read_installations_map(
    step_02: ModuleType, path: Path | str, technology
) -> dict:
    """The climate variables the filter keeps, read from a historic reference file."""
    return step_02._get_climate_variables_by_bus(
        read_installed_columns(step_02, path, technology)
    )


def read_historic_mean(step_02: ModuleType, path: Path | str, technology) -> float:
    """`_calculate_historic_mean_yield` on a historic reference file."""
    with technology.read_historic_reference(str(path)) as reference:
        return step_02._calculate_historic_mean_yield(reference, technology)


def stub_stages(
    step_02: ModuleType, monkeypatch: pytest.MonkeyPatch, **replacements: Callable
) -> None:
    """Replace every stage `_filter_and_scale_scenario` calls after opening the
    reference: no-ops, the two statistics 850 and 860 Wh/Wp, and `replacements`
    by name."""
    stubs: dict[str, Callable] = {
        name: lambda *a, **k: None
        for name in (
            "_filter_climate_series", "compare_winter_shares",
            "_apply_bias_correction", "_write_climate_years", "_delete_scratch_folder",
        )
    }
    stubs["_calculate_climate_mean_yield"] = lambda *a: 850.0
    stubs["_calculate_historic_mean_yield"] = lambda *a: 860.0
    stubs.update(replacements)
    for name, stub in stubs.items():
        monkeypatch.setattr(step_02, name, stub)


def write_filtered(folder: Path, name: str, variables: dict[str, float]) -> None:
    """Write two three-hour steps of 2018 for each variable's constant."""
    folder.mkdir(exist_ok=True)
    times = pd.date_range("2018-01-01", periods=2, freq="3h")
    xr.Dataset(
        {v: ("time", [value, value]) for v, value in variables.items()},
        coords={"time": times},
    ).to_netcdf(folder / f"{name}.nc")


class TestScenarioFolders:
    def test_the_folders_layout(self, step_02: ModuleType) -> None:
        """Step 01's input per scenario; the scratch space and the climate
        years under the technology and its historic reference file."""
        # Arrange
        sut = step_02._get_scenario_folders
        run = os.path.join("rooftop", "2016_flat_ew_optimized")
        temp_base = os.path.join("/output", "temp_processing", run, "RCP26")

        # Act
        result = sut("RCP26", ROOFTOP, ROOFTOP_REFERENCE, "/output")

        # Assert
        assert result.bus_climate_data == os.path.join(
            "/output", "01_substation_data", "RCP26"
        )
        assert result.temp_base == temp_base
        assert result.filtered == os.path.join(temp_base, "filtered")
        assert result.scaled == os.path.join(temp_base, "scaled")
        assert result.get_climate_year_dir(2030) == os.path.join(
            "/output", "02_filter_and_scale", run, "RCP26", "climate_year_2030"
        )

    @pytest.mark.parametrize(
        ("other", "shares_substation_data"),
        [
            (("RCP26", dataclasses.replace(ROOFTOP, key="agri"), "/data/reference_a.nc"), True),
            (("RCP26", ROOFTOP, "/data/reference_b.nc"), True),
            (("RCP85", ROOFTOP, "/data/reference_a.nc"), False),
        ],
        ids=["technology", "reference", "scenario"],
    )
    def test_runs_differing_in_one_key_write_apart(
        self, step_02: ModuleType, other: tuple, shares_substation_data: bool
    ) -> None:
        """Two runs must not write, or delete, each other's work; step 01's
        input is the same for every technology and historic reference file."""
        # Arrange
        sut = step_02._get_scenario_folders

        # Act
        first = sut("RCP26", ROOFTOP, "/data/reference_a.nc", "/output")
        second = sut(*other, "/output")

        # Assert
        for name in ("temp_base", "filtered", "scaled", "climate_years"):
            assert getattr(first, name) != getattr(second, name)
        assert (first.bus_climate_data == second.bus_climate_data) is shares_substation_data


class TestDeleteScratchFolder:
    """`shutil.rmtree` is called on this path, so it must be the named one."""

    def test_only_the_scenario_temp_base_is_removed(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """The neighbouring scenario, and their shared parent, must survive."""
        # Arrange
        mine = step_02._get_scenario_folders("RCP26", ROOFTOP, ROOFTOP_REFERENCE, str(tmp_path))
        theirs = step_02._get_scenario_folders("RCP85", ROOFTOP, ROOFTOP_REFERENCE, str(tmp_path))
        Path(mine.filtered).mkdir(parents=True)
        Path(theirs.filtered).mkdir(parents=True)
        (Path(mine.filtered) / "a.nc").write_text("mine")
        (Path(theirs.filtered) / "b.nc").write_text("theirs")
        sut = step_02._delete_scratch_folder

        # Act
        sut(mine)

        # Assert
        assert not Path(mine.temp_base).exists()
        assert (Path(theirs.filtered) / "b.nc").read_text() == "theirs"
        assert (tmp_path / "temp_processing").exists()

    def test_a_missing_temp_base_is_not_an_error(
        self, step_02: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A scenario that failed before creating it still reaches cleanup,
        without a warning."""
        # Arrange
        sut = step_02._delete_scratch_folder

        # Act
        with caplog.at_level("WARNING"):
            sut(folders_in(step_02, tmp_path / "absent"))

        # Assert
        assert caplog.records == []


class TestCalculateBiasCorrectionFactor:
    def test_factor_is_the_ratio_of_the_two_means(self, step_02: ModuleType) -> None:
        """874 / 800, computed by hand rather than by the production expression."""
        # Arrange
        sut = step_02._calculate_bias_correction_factor

        # Act
        result = sut(874.0, 800.0)

        # Assert
        assert result == pytest.approx(1.0925)


def substation_dataset() -> xr.Dataset:
    """A two-variable bus dataset shaped like step 01's output."""
    return xr.Dataset(
        {
            "tilt-35_S": ("time", [1.0, 2.0, 3.0]),
            "tilt-35_E": ("time", [4.0, 5.0, 6.0]),
        },
        coords={"time": [0, 1, 2]},
    )


def write_substation_file(folder: Path, name: str, extension: str) -> None:
    """Write one bus file the way step 01 writes it.

    The CSV branch reproduces step 01's own `to_dataframe().reset_index()`
    export rather than inventing a layout.
    """
    dataset = substation_dataset()
    if extension == ".nc":
        dataset.to_netcdf(folder / f"{name}.nc")
    else:
        dataset.to_dataframe().reset_index().to_csv(
            folder / f"{name}.csv", index=False
        )


def write_nothing(folder: Path) -> None:
    """Leave the folder as it is."""


def write_csv_export(folder: Path) -> None:
    """The CSV step 01 writes beside each file when `export_substation_csv` is set."""
    write_substation_file(folder, "Test_Bus_220", ".csv")


def write_missing_substations_report(folder: Path) -> None:
    """The report step 01 writes into this same folder."""
    (folder / "missing_BusNames_RCP26.csv").write_text("BusName\nAbsent_Bus\n")


class TestGetBusClimateFiles:
    """Step 02 reads step 01's NetCDF files; the CSV export is not an input."""

    @pytest.mark.parametrize(
        "write_beside",
        [write_nothing, write_csv_export, write_missing_substations_report],
        ids=["nothing", "csv export", "missing buses report"],
    )
    def test_only_the_netcdf_files_are_listed(
        self, step_02: ModuleType, tmp_path: Path, write_beside: Callable[[Path], None]
    ) -> None:
        # Arrange
        write_substation_file(tmp_path, "Test_Bus_220", ".nc")
        write_beside(tmp_path)
        sut = step_02._get_bus_climate_files

        # Act
        result = sut(str(tmp_path))

        # Assert
        assert result == ["Test_Bus_220.nc"]

    def test_files_are_listed_sorted(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        # Arrange: created out of order, so an unsorted listing would differ
        write_substation_file(tmp_path, "C_Bus_220", ".nc")
        write_substation_file(tmp_path, "A_Bus_220", ".nc")
        sut = step_02._get_bus_climate_files

        # Act
        result = sut(str(tmp_path))

        # Assert
        assert result == ["A_Bus_220.nc", "C_Bus_220.nc"]

    @pytest.mark.parametrize(
        "write_contents", [write_nothing, write_csv_export],
        ids=["empty", "csv export only"],
    )
    def test_a_folder_without_netcdf_files_raises(
        self, step_02: ModuleType, tmp_path: Path, write_contents: Callable[[Path], None]
    ) -> None:
        """No input is an error, not a silent, empty success."""
        # Arrange
        write_contents(tmp_path)
        message = (
            f"No bus files in {tmp_path}. Expected the .nc files step 01 writes"
        )
        sut = step_02._get_bus_climate_files

        # Act & Assert
        with pytest.raises(FileNotFoundError, match=re.escape(message)):
            sut(str(tmp_path))


class TestGetInstalledColumns:
    """Each installed orientation is kept, or refused; never dropped silently."""

    @pytest.mark.parametrize(
        ("tilt", "expected"),
        [(35, {"tilt-35_S"}), (0, {"tilt-3_S"})],
        ids=["own tilt", "flat roof"],
    )
    def test_an_installed_orientation_keeps_its_climate_variable(
        self, step_02: ModuleType, tmp_path: Path, tilt: int, expected: set[str]
    ) -> None:
        """180° is South. The projection has no tilt 0, so a flat roof reads
        the nearest climate tilt, 3."""
        # Arrange
        historic = tmp_path / "historic.nc"
        write_historic_file(historic, azimuth=180, tilt=tilt)
        sut = read_installations_map

        # Act
        result = sut(step_02, historic, ROOFTOP)

        # Assert
        assert result == {"Test_Bus_220": expected}

    def test_an_unmapped_azimuth_raises(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """45° is in no azimuth map, so it is refused rather than dropped from
        the filter set."""
        # Arrange
        historic = tmp_path / "historic.nc"
        write_historic_file(historic, azimuth=45)
        sut = read_installations_map

        # Act & Assert
        with pytest.raises(KeyError):
            sut(step_02, historic, ROOFTOP)

    def test_a_three_dimensional_wp_is_read_when_its_technology_says_so(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """No second code path: the same loop reads both shapes."""
        # Arrange
        historic = tmp_path / "historic.nc"
        write_three_dimensional_historic_file(historic, azimuths=[90, 180, 270])
        sut = read_installations_map

        # Act
        result = sut(step_02, historic, THREE_DIMENSIONAL)

        # Assert
        assert result == {"Test_Bus_220": {"tilt-45_E", "tilt-45_S", "tilt-45_W"}}

    @pytest.mark.parametrize(
        ("write", "technology", "message"),
        [
            (
                lambda path: write_three_dimensional_historic_file(path, azimuths=[180]),
                ROOFTOP,
                "Wp has dimensions ['unit', 'azimuth', 'tilt'] in the historic reference "
                "file; the technology reads it as ['unit', 'azimuth', 'tilt', "
                "'size_class']",
            ),
            (
                write_historic_file,
                THREE_DIMENSIONAL,
                "Wp has dimensions ['unit', 'azimuth', 'tilt', 'size_class'] in the "
                "historic reference file; the technology reads it as ['unit', 'azimuth', "
                "'tilt']",
            ),
        ],
        ids=["three-dimensional file read as rooftop", "rooftop file read as three-dimensional"],
    )
    def test_a_wp_whose_dims_differ_from_the_technologys_is_refused(
        self,
        step_02: ModuleType,
        tmp_path: Path,
        write: Callable[[Path], None],
        technology,
        message: str,
    ) -> None:
        """The shape is the technology's to state, and must equal it: a unit
        skipped instead would leave a smaller, plausible-looking result."""
        # Arrange
        historic = tmp_path / "historic.nc"
        write(historic)
        sut = read_installations_map

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut(step_02, historic, technology)

    def test_a_technology_without_names_is_mapped_through_its_own_function(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """Two units on one bus contribute their orientations to one set.

        The file has no `name` at all; the technology knows its buses by the
        unit number, the way agri's and open-field's do.
        """
        # Arrange
        historic = tmp_path / "numbered_units.nc"
        wp = np.zeros((3, 2, 1))
        wp[0, 0, 0] = wp[1, 1, 0] = wp[2, 0, 0] = 1.0
        xr.Dataset(
            {"Wp": (("unit", "azimuth", "tilt"), wp)},
            coords={"unit": [11, 12, 13], "azimuth": [90, 270], "tilt": [45]},
        ).to_netcdf(historic)
        buses = {11: "Bus_A", 12: "Bus_A", 13: "Bus_B"}
        technology = dataclasses.replace(
            THREE_DIMENSIONAL,
            required_vars=("Wp",),
            get_unit_buses=lambda ds: {
                i: buses[int(unit)] for i, unit in enumerate(ds["unit"].values)
            },
        )

        # Act
        result = read_installations_map(step_02, historic, technology)

        # Assert
        assert result == {
            "Bus_A": {"tilt-45_E", "tilt-45_W"},
            "Bus_B": {"tilt-45_E"},
        }


def write_file_without_specific_power(tmp_path: Path) -> Path:
    """A historic reference file with `Wp` and `name`, not the `specificPower` rooftop reads."""
    path = tmp_path / "reference.nc"
    write_historic_file(path)
    return path


def write_folder_of_two_files(tmp_path: Path) -> Path:
    """A historic reference folder holding two files, so neither is the reference."""
    folder = tmp_path / "references"
    folder.mkdir()
    write_historic_file(folder / "a.nc")
    write_historic_file(folder / "b.nc")
    return folder


class TestTheScenarioIsWiredThroughOneReference:
    """`_filter_and_scale_scenario` opens the located reference once and hands
    it, its technology and its installed columns to every stage."""

    def test_the_configured_technology_reaches_every_reader(
        self, step_02: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Arrange
        seen = []
        historic = tmp_path / "historic.nc"
        write_historic_file(historic)
        technology = dataclasses.replace(DECLARED_ROOFTOP)
        monkeypatch.setattr(
            step_02, "_get_installed_columns",
            lambda reference, technology: seen.append(technology) or {},
        )
        stub_stages(
            step_02, monkeypatch,
            compare_winter_shares=lambda technology, *rest: seen.append(technology),
            _calculate_historic_mean_yield=(
                lambda reference, technology: seen.append(technology) or 860.0
            ),
        )
        config = step_02_config(
            output_root=str(tmp_path), historic_reference_path=str(historic), technology=technology
        )

        # Act
        step_02._filter_and_scale_scenario("RCP26", config)

        # Assert
        assert len(seen) == 3
        assert all(reader_technology is technology for reader_technology in seen)

    def test_the_installed_columns_reach_every_consumer(
        self, step_02: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Arrange
        seen = {}
        historic = tmp_path / "historic.nc"
        write_historic_file(historic)
        stub_stages(
            step_02, monkeypatch,
            _filter_climate_series=lambda scenario, installed, folders: (
                seen.update(filter=installed)
            ),
            _calculate_climate_mean_yield=lambda scenario, installed, *rest: (
                seen.update(climate=installed) or 850.0
            ),
            compare_winter_shares=lambda technology, installed, *rest: (
                seen.update(winter=installed)
            ),
        )
        config = step_02_config(
            output_root=str(tmp_path), historic_reference_path=str(historic),
            technology=DECLARED_ROOFTOP,
        )

        # Act
        step_02._filter_and_scale_scenario("RCP26", config)

        # Assert
        installed = {"Test_Bus_220": {"tilt-35_S": {"tilt-35_S": 1.0}}}
        assert seen == {"filter": installed, "climate": installed, "winter": installed}

    def test_every_reader_gets_the_one_open_reference(
        self, step_02: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """The installed orientations, the winter shares and the historic
        statistic read the same dataset."""
        # Arrange
        opened, readers = [], {}

        def read_historic_reference(path: str) -> xr.Dataset:
            opened.append(path)
            return xr.open_dataset(path)

        technology = dataclasses.replace(DECLARED_ROOFTOP, read_historic_reference=read_historic_reference)
        historic = tmp_path / "historic.nc"
        write_historic_file(historic)
        stub_stages(
            step_02, monkeypatch,
            compare_winter_shares=lambda technology, installed, reference, *rest: (
                readers.update(winter=reference)
            ),
            _calculate_historic_mean_yield=lambda reference, technology: (
                readers.update(historic=reference) or 860.0
            ),
        )
        config = step_02_config(
            output_root=str(tmp_path), historic_reference_path=str(historic),
            technology=technology,
        )

        # Act
        step_02._filter_and_scale_scenario("RCP26", config)

        # Assert
        assert opened == [str(historic)]
        assert isinstance(readers["historic"], xr.Dataset)
        assert readers["winter"] is readers["historic"]

    def test_a_file_of_any_name_is_read_by_both(
        self, step_02: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """Nothing in the name says rooftop; nothing needs to.

        Declared as the folder holding it, so what the readers receive is the
        located file, not the declaration passed through.
        """
        # Arrange
        seen = {}
        stub_stages(
            step_02, monkeypatch,
            _filter_climate_series=lambda scenario, installed, folders: (
                seen.update(folders=folders)
            ),
            # The calibration reads the open reference; the file it was opened from.
            _calculate_historic_mean_yield=lambda reference, technology: (
                seen.update(calibration=reference.encoding["source"]) or 860.0
            ),
        )
        folder = tmp_path / "delivery"
        folder.mkdir()
        located = folder / "delivery_07_final_v2.nc"
        write_historic_file(located)
        config = step_02_config(
            output_root=str(tmp_path), historic_reference_path=str(folder),
            technology=DECLARED_ROOFTOP,
        )

        # Act
        step_02._filter_and_scale_scenario("RCP26", config)

        # Assert
        assert Path(seen["folders"].climate_years).parts[-3:] == (
            "rooftop", "delivery_07_final_v2", "RCP26"
        )
        assert seen["calibration"] == str(located)

    def test_the_completion_message_names_the_folder_written_to(
        self, step_02: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Every stage is stubbed: the message is what is under test."""
        # Arrange
        historic = tmp_path / "historic.nc"
        write_historic_file(historic)
        stub_stages(step_02, monkeypatch)
        config = step_02_config(
            output_root=str(tmp_path), historic_reference_path=str(historic),
            technology=DECLARED_ROOFTOP,
        )
        climate_years = tmp_path / "02_filter_and_scale" / "rooftop" / "historic" / "RCP26"

        # Act
        with caplog.at_level("INFO", logger=step_02.logger.name):
            step_02._filter_and_scale_scenario("RCP26", config)

        # Assert
        [done] = [
            r.getMessage() for r in caplog.records
            if "completed successfully" in r.getMessage()
        ]
        assert done.endswith(f"; results saved in {climate_years}")

    @pytest.mark.parametrize(
        "write_reference",
        [write_file_without_specific_power, write_folder_of_two_files],
        ids=["file without specificPower", "folder of two files"],
    )
    def test_a_refused_reference_stops_the_scenario_before_any_reader(
        self,
        step_02: ModuleType,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        write_reference: Callable[[Path], Path],
    ) -> None:
        """The refusals are `test_reference_files.py`'s; this is that they run
        before the filter or the calibration reads anything."""
        # Arrange
        seen = []
        stub_stages(
            step_02, monkeypatch,
            _filter_climate_series=lambda *a: seen.append("filter"),
            _calculate_historic_mean_yield=lambda *a: seen.append("calibration"),
        )
        config = step_02_config(
            output_root=str(tmp_path), historic_reference_path=str(write_reference(tmp_path))
        )

        # Act
        with pytest.raises(ValueError):
            step_02._filter_and_scale_scenario("RCP26", config)

        # Assert
        assert seen == []


class TestGetSourceYears:
    """Each requested target year, and only those, maps to its source year."""

    RCP26_SOURCES = [2018, 2030, 2039, 2052]

    @pytest.mark.parametrize(
        ("targets", "expected"),
        [([2030], {2030: 2030}), ([2030, 2050], {2030: 2030, 2050: 2052})],
    )
    def test_each_requested_target_maps_to_its_source_year(
        self, step_02: ModuleType, targets: list[int], expected: dict[int, int]
    ) -> None:
        """RCP26's second source year is 2030 and its fourth 2052, by hand."""
        # Arrange
        sut = step_02._get_source_years

        # Act
        result = sut(self.RCP26_SOURCES, targets)

        # Assert
        assert result == expected

    def test_an_unsupported_target_raises(self, step_02: ModuleType) -> None:
        """A typo or a new target must not silently produce nothing."""
        # Arrange
        sut = step_02._get_source_years

        # Act & Assert
        with pytest.raises(KeyError):
            sut(self.RCP26_SOURCES, [2025])

    def test_a_target_without_a_configured_source_raises(
        self, step_02: ModuleType
    ) -> None:
        """2050 needs a fourth source year; this scenario lists only three."""
        # Arrange
        sut = step_02._get_source_years

        # Act & Assert
        with pytest.raises(ValueError):
            sut([2018, 2030, 2039], [2050])

    def test_only_the_configured_year_folder_is_created(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """years = [2030] yields the 2030 folder and no other."""
        # Arrange
        (tmp_path / "scaled").mkdir()
        sut = step_02._write_climate_years

        # Act
        sut("RCP26", [2030], self.RCP26_SOURCES, folders_in(step_02, tmp_path))

        # Assert
        assert sorted(p.name for p in (tmp_path / "climate_years").iterdir()) == [
            "climate_year_2030"
        ]


class TestBiasCorrectionPopulation:
    """Both sides must average over the same population: installed orientations."""

    def test_each_installed_orientation_counts_once(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """(3 + 6) / 2 = 4.5, though unit 0's tilt 0 is in two size classes.

        Unit 1's tilt 0 is not installed, and its tilt 35 is installed but has
        no data and no installed tilt to read, so both are left out.
        """
        # Arrange
        historic = tmp_path / "historic.nc"
        write_two_unit_historic(historic)
        sut = read_historic_mean

        # Act
        result = sut(step_02, historic, ROOFTOP)

        # Assert
        assert result == pytest.approx(4.5)

    def test_an_installed_orientation_without_data_is_logged(
        self, step_02: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Excluding it silently would hide capacity that contributes nothing."""
        # Arrange
        historic = tmp_path / "historic.nc"
        write_two_unit_historic(historic)
        sut = read_historic_mean

        # Act
        with caplog.at_level("WARNING"):
            sut(step_02, historic, ROOFTOP)

        # Assert
        assert "1 installed orientation" in caplog.text
        assert "unit=1" in caplog.text

    def test_an_empty_orientation_with_a_tilt_to_read_is_counted_as_it(
        self, step_02: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Calibrated on the series step 03 downscales it from.

        With unit 1's tilt 0 installed too, its empty tilt 35 reads tilt 0's
        9: (3 + 6 + 9 + 9) / 4 = 6.75.
        """
        # Arrange
        historic = tmp_path / "historic.nc"
        write_two_unit_historic(historic)
        with xr.open_dataset(historic) as ds:
            ds = ds.load()
        ds["Wp"][1, 0, 0, 0] = 1.0
        ds.to_netcdf(historic)
        sut = read_historic_mean

        # Act
        with caplog.at_level("WARNING"):
            result = sut(step_02, historic, ROOFTOP)

        # Assert
        assert result == pytest.approx(6.75)
        assert "unit 1 tilt 35 azimuth 180 (0 kWp) has no historic reference data; read as tilt 0" in caplog.text

    def test_the_climate_side_pools_orientations_not_files(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """A mean of per-file means weights a one-orientation bus like a busy one.

        File A holds one orientation yielding 6; file B holds three yielding 6,
        12 and 18. Averaging file means gives (6 + 12) / 2 = 9.0. Pooling every
        orientation gives (6 + 6 + 12 + 18) / 4 = 10.5.
        """
        # Arrange
        write_filtered(tmp_path / "filtered", "A_Bus_220", {"tilt-35_S": 1.0})
        write_filtered(
            tmp_path / "filtered", "B_Bus_220",
            {"tilt-35_S": 1.0, "tilt-35_E": 2.0, "tilt-35_W": 3.0},
        )
        installed = with_rooftop_weights({
            "A_Bus_220": ["tilt-35_S"],
            "B_Bus_220": ["tilt-35_E", "tilt-35_S", "tilt-35_W"],
        })
        sut = step_02._calculate_climate_mean_yield

        # Act
        result = sut("RCP26", installed, folders_in(step_02, tmp_path), CALIBRATION_YEARS)

        # Assert
        assert result == pytest.approx(10.5)


class TestTheClimateSideIsTheHistoricPopulation:
    """Both sides of the bias factor over the same orientations, each counted
    once, each the series step 03 downscales it from."""

    def test_two_weighted_variables_are_one_orientation(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """Agri T2: the east face with 0.85 of the west behind it, one orientation."""
        # Arrange: east yields 6 Wh/Wp, west 12
        write_filtered(tmp_path / "filtered", "Bus_220", {"tilt-90_E": 1.0, "tilt-90_W": 2.0})
        installed = {"Bus_220": {"tilt-90_E": {"tilt-90_E": 1.0, "tilt-90_W": 0.85}}}
        sut = step_02._calculate_climate_mean_yield

        # Act
        result = sut("RCP45", installed, folders_in(step_02, tmp_path), CALIBRATION_YEARS)

        # Assert: 6 + 0.85 x 12, not (6 + 12) / 2
        assert result == pytest.approx(16.2)

    def test_two_orientations_reading_one_variable_count_twice(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """Rooftop's flat roof reads tilt 3: with tilt 3 installed beside it,
        the bus has two orientations, as the historic side counts it."""
        # Arrange: tilt 3 south yields 6 Wh/Wp, tilt 35 east 12
        write_filtered(tmp_path / "filtered", "Bus_220", {"tilt-3_S": 1.0, "tilt-35_E": 2.0})
        installed = with_rooftop_weights({"Bus_220": ["tilt-0_S", "tilt-35_E", "tilt-3_S"]})
        sut = step_02._calculate_climate_mean_yield

        # Act
        result = sut("RCP45", installed, folders_in(step_02, tmp_path), CALIBRATION_YEARS)

        # Assert: (6 + 12 + 6) / 3, not (6 + 12) / 2
        assert result == pytest.approx(8.0)

    def test_weights_the_file_cannot_make_are_refused(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        # Arrange
        write_filtered(tmp_path / "filtered", "Bus_220", {"tilt-35_E": 1.0})
        installed = with_rooftop_weights({"Bus_220": ["tilt-0_S"]})
        message = (
            "Bus_220 tilt-0_S is made of ['tilt-3_S'], which the filtered file "
            "does not carry"
        )
        sut = step_02._calculate_climate_mean_yield

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut("RCP45", installed, folders_in(step_02, tmp_path), CALIBRATION_YEARS)

    def test_a_bus_with_nothing_installed_is_refused(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """The filter writes only installed buses: another file is a stale one."""
        # Arrange
        write_filtered(tmp_path / "filtered", "Bus_220", {"tilt-35_E": 1.0})
        installed = with_rooftop_weights({"Other_220": ["tilt-35_E"]})
        message = "Bus_220.nc is in the filtered folder, but nothing is installed at Bus_220"
        sut = step_02._calculate_climate_mean_yield

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut("RCP45", installed, folders_in(step_02, tmp_path), CALIBRATION_YEARS)

    def test_the_weights_may_differ_by_bus_and_read_the_reference(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """Alpine's aspect mix is per node and fitted from its own file."""
        # Arrange
        historic = tmp_path / "historic.nc"
        write_two_unit_historic(historic)

        def get_climate_weights(reference):
            units = float(reference.sizes["unit"])
            return lambda column, bus: (
                {column: 1.0} if bus == "Bus_A" else {"tilt-60_S": units, "tilt-60_E": 0.5}
            )

        technology = dataclasses.replace(
            ROOFTOP,
            get_unit_buses=lambda ds: {0: "Bus_A", 1: "Bus_B"},
            get_climate_weights=get_climate_weights,
        )

        # Act
        columns = read_installed_columns(step_02, historic, technology)
        variables = read_installations_map(step_02, historic, technology)

        # Assert
        assert columns["Bus_B"] == {"tilt-35_S": {"tilt-60_S": 2.0, "tilt-60_E": 0.5}}
        assert variables == {"Bus_A": {"tilt-0_S", "tilt-35_S"}, "Bus_B": {"tilt-60_S", "tilt-60_E"}}

    def test_the_installed_columns_keep_their_historic_names(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """The flat roof is tilt-0 in the population; only its weights read tilt 3."""
        # Arrange
        historic = tmp_path / "historic.nc"
        write_two_unit_historic(historic)
        technology = dataclasses.replace(
            ROOFTOP, get_unit_buses=lambda ds: {0: "Bus_A", 1: "Bus_B"}
        )

        # Act
        columns = read_installed_columns(step_02, historic, technology)
        variables = read_installations_map(step_02, historic, technology)

        # Assert
        assert columns == {
            "Bus_A": {"tilt-0_S": {"tilt-3_S": 1.0}, "tilt-35_S": {"tilt-35_S": 1.0}},
            "Bus_B": {"tilt-35_S": {"tilt-35_S": 1.0}},
        }
        assert variables == {"Bus_A": {"tilt-3_S", "tilt-35_S"}, "Bus_B": {"tilt-35_S"}}


class TestTheCalibrationStatisticComesFromTheTechnology:
    """The population rule is the technology's; the plausibility guard is everyone's."""

    def test_the_technology_computes_the_historic_mean(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        # Arrange
        historic = tmp_path / "historic.nc"
        write_two_unit_historic(historic)
        technology = dataclasses.replace(ROOFTOP, get_annual_yield=lambda ds: 1305.0)

        # Act
        result = read_historic_mean(step_02, historic, technology)

        # Assert
        assert result == 1305.0

    @pytest.mark.parametrize("implausible", [0.0, -1.0, float("nan")])
    def test_an_implausible_mean_is_refused_whatever_computed_it(
        self, step_02: ModuleType, tmp_path: Path, implausible: float
    ) -> None:
        # Arrange
        historic = tmp_path / "historic.nc"
        write_two_unit_historic(historic)
        technology = dataclasses.replace(ROOFTOP, get_annual_yield=lambda ds: implausible)
        message = f"Implausible historic mean: {implausible!r} Wh/Wp"

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            read_historic_mean(step_02, historic, technology)



class TestStatisticsRefuseToGuess:
    """Missing inputs must stop the calibration, not substitute a value."""

    def test_climate_statistics_raise_when_no_file_is_usable(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """This value is the bias factor's denominator, so without it the
        scenario cannot be calibrated."""
        # Arrange
        (tmp_path / "filtered").mkdir()
        sut = step_02._calculate_climate_mean_yield

        # Act & Assert
        with pytest.raises(RuntimeError):
            sut("RCP26", {}, folders_in(step_02, tmp_path), CALIBRATION_YEARS)

    @pytest.mark.parametrize(
        ("values", "count"),
        [([np.nan, np.nan], 2), ([1.0, np.nan], 1), ([1.0, np.inf], 1)],
        ids=["a whole year missing", "part of a year missing", "an infinite value"],
    )
    def test_a_calibration_value_that_is_not_finite_is_refused(
        self, step_02: ModuleType, tmp_path: Path, values: list[float], count: int
    ) -> None:
        """The yearly sum skips NaN, so a missing year would enter the mean as 0."""
        # Arrange
        (tmp_path / "filtered").mkdir()
        times = pd.date_range("2018-01-01", periods=2, freq="3h")
        xr.Dataset(
            {"tilt-35_S": ("time", values)}, coords={"time": times}
        ).to_netcdf(tmp_path / "filtered" / "Bus_220.nc")
        installed = with_rooftop_weights({"Bus_220": ["tilt-35_S"]})
        message = (
            "Bus_220: values that are not finite in the calibration years "
            f"2000-2020, per climate variable: {{'tilt-35_S': {count}}}"
        )
        sut = step_02._calculate_climate_mean_yield

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut("RCP26", installed, folders_in(step_02, tmp_path), CALIBRATION_YEARS)


class TestFailureReporting:
    """A failed scenario must reach the caller, not just the log."""

    def test_run_processes_every_scenario_in_order(
        self, step_02: ModuleType, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Arrange
        processed = []
        monkeypatch.setattr(
            step_02, "_filter_and_scale_scenario",
            lambda scenario, config: processed.append(scenario),
        )

        # Act
        step_02.run(step_02_config(climate_scenarios=["RCP26", "RCP45"]))

        # Assert
        assert processed == ["RCP26", "RCP45"]

    def test_a_failed_scenario_stops_the_run(
        self, step_02: ModuleType, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The first failure propagates unchanged, and no later scenario starts."""
        # Arrange
        error = RuntimeError("any synthetic failure")
        processed = []

        def fail_on_rcp26(scenario: str, config: object) -> None:
            processed.append(scenario)
            if scenario == "RCP26":
                raise error

        monkeypatch.setattr(step_02, "_filter_and_scale_scenario", fail_on_rcp26)

        # Act
        with pytest.raises(RuntimeError) as raised:
            step_02.run(step_02_config(climate_scenarios=["RCP26", "RCP45"]))

        # Assert
        assert raised.value is error
        assert processed == ["RCP26"]


class TestAFailingFileFailsTheRun:
    """A bus file that cannot be processed raises: skipped, the
    bus would be missing from the output of a successful run."""

    def test_the_filter_raises_for_a_file_with_none_of_the_installed_variables(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        # Arrange
        folders = make_folders(step_02, tmp_path)
        write_substation_file(Path(folders.bus_climate_data), "Test_Bus_220", ".nc")
        installed = {"Test_Bus_220": {"tilt-20_N": {"tilt-20_N": 1.0}}}
        message = (
            "Test_Bus_220.nc carries none of the variables installed at "
            "Test_Bus_220: ['tilt-20_N']"
        )
        sut = step_02._filter_climate_series

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut("RCP26", installed, folders)

    def test_the_filter_raises_for_an_installed_substation_without_a_series(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """Skipped, it would be missing from every later step's output."""
        # Arrange
        folders = make_folders(step_02, tmp_path)
        write_substation_file(Path(folders.bus_climate_data), "Test_Bus_220", ".nc")
        installed = {
            "Test_Bus_220": {"tilt-35_S": {"tilt-35_S": 1.0}},
            "Other_Bus_220": {"tilt-35_S": {"tilt-35_S": 1.0}},
        }
        message = (
            f"1 installed bus(es) have no climate series in "
            f"{folders.bus_climate_data}: ['Other_Bus_220']"
        )
        sut = step_02._filter_climate_series

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut("RCP26", installed, folders)

    def test_the_extraction_raises_for_a_file_without_the_source_year(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """2030 is extracted from the second source year, 2030, which this
        file does not carry."""
        # Arrange
        folders = make_folders(step_02, tmp_path)
        xr.Dataset(
            {"tilt-35_S": ("time", [1.0, 2.0])},
            coords={"time": pd.date_range("2018-01-01", periods=2, freq="3h")},
        ).to_netcdf(Path(folders.scaled) / "Test_Bus_220.nc")
        message = (
            "Test_Bus_220.nc has no data for source year 2030, which target "
            "year 2030 is extracted from"
        )
        sut = step_02._write_climate_years

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut("RCP26", [2030], [2018, 2030, 2039, 2052], folders)


class TestASuccessfulScenarioWritesItsClimateYears:
    """The filtered, scaled and climate-year files, value by value."""

    def test_the_filter_keeps_the_installed_variables_of_installed_substations(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """Bus_A keeps tilt-35_E only; Bus_C has nothing installed and is skipped."""
        # Arrange
        folders = make_folders(step_02, tmp_path)
        write_substation_file(Path(folders.bus_climate_data), "Bus_A", ".nc")
        write_substation_file(Path(folders.bus_climate_data), "Bus_C", ".nc")
        installed = {"Bus_A": {"tilt-35_E": {"tilt-35_E": 1.0}}}
        sut = step_02._filter_climate_series

        # Act
        sut("RCP26", installed, folders)

        # Assert
        assert sorted(os.listdir(folders.filtered)) == ["Bus_A.nc"]
        with xr.open_dataset(Path(folders.filtered) / "Bus_A.nc") as written:
            assert list(written.data_vars) == ["tilt-35_E"]
            assert written["tilt-35_E"].values.tolist() == [4.0, 5.0, 6.0]

    def test_the_bias_correction_multiplies_every_value_by_the_factor(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        # Arrange
        folders = make_folders(step_02, tmp_path)
        xr.Dataset(
            {"tilt-35_S": ("time", [1.0, 2.0, 3.0])}, coords={"time": [0, 1, 2]}
        ).to_netcdf(Path(folders.filtered) / "Bus_A.nc")
        sut = step_02._apply_bias_correction

        # Act
        sut("RCP26", 1.5, folders)

        # Assert
        with xr.open_dataset(Path(folders.scaled) / "Bus_A.nc") as written:
            assert written["tilt-35_S"].values.tolist() == [1.5, 3.0, 4.5]

    def test_a_climate_year_is_its_source_years_scaled_series(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """Target 2030 reads RCP26's second source year, 2030; 2018 is left out."""
        # Arrange
        folders = make_folders(step_02, tmp_path)
        times = pd.DatetimeIndex(
            ["2018-01-01 00:00", "2018-01-01 03:00", "2030-01-01 00:00", "2030-01-01 03:00"]
        )
        xr.Dataset(
            {"tilt-35_S": ("time", [1.0, 2.0, 3.0, 4.0])}, coords={"time": times}
        ).to_netcdf(Path(folders.scaled) / "Bus_A.nc")
        sut = step_02._write_climate_years

        # Act
        sut("RCP26", [2030], [2018, 2030, 2039, 2052], folders)

        # Assert
        climate_year = tmp_path / "climate_years" / "climate_year_2030" / "Bus_A.nc"
        with xr.open_dataset(climate_year) as written:
            assert written["tilt-35_S"].values.tolist() == [3.0, 4.0]
            pd.testing.assert_index_equal(
                written.indexes["time"],
                pd.DatetimeIndex(["2030-01-01 00:00", "2030-01-01 03:00"], name="time"),
            )

    def test_a_scenario_writes_its_calibrated_climate_year(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """Filter, calibration, scaling and extraction, end to end.

        The reference yields 24 Wh/Wp in 2016 (24 hours of 1). The climate
        series yields 4 x 1 x 3 = 12 Wh/Wp in 2018, the one calibration year
        it carries, so the factor is 24 / 12 = 2, and 2030's 2 and 4 become 4
        and 8. tilt-35_E is not installed and is filtered out.
        """
        # Arrange
        reference = tmp_path / "reference.nc"
        xr.Dataset(
            {
                "specificPower": (
                    ("unit", "time", "azimuth", "tilt"), np.ones((1, 24, 1, 1))
                ),
                "Wp": (("unit", "azimuth", "tilt", "size_class"), np.full((1, 1, 1, 1), 1000.0)),
                "name": (
                    ("unit", "azimuth", "tilt", "size_class"),
                    np.full((1, 1, 1, 1), "CH_RES_PV_Test_Bus_220_35_180_1-10kW"),
                ),
            },
            coords={
                "unit": [0], "time": pd.date_range("2016-01-01", periods=24, freq="h"),
                "azimuth": [180], "tilt": [35], "size_class": [0],
            },
        ).to_netcdf(reference)
        bus_climate_data = tmp_path / "01_substation_data" / "RCP26"
        bus_climate_data.mkdir(parents=True)
        times = pd.date_range("2018-01-01", periods=4, freq="3h").append(
            pd.date_range("2030-01-01", periods=2, freq="3h")
        )
        xr.Dataset(
            {
                "tilt-35_S": ("time", [1.0, 1.0, 1.0, 1.0, 2.0, 4.0]),
                "tilt-35_E": ("time", [9.0] * 6),
            },
            coords={"time": times},
        ).to_netcdf(bus_climate_data / "Test_Bus_220.nc")
        config = step_02_config(
            output_root=str(tmp_path), historic_reference_path=str(reference), target_years=[2030]
        )

        # Act
        step_02._filter_and_scale_scenario("RCP26", config)

        # Assert
        climate_year = (
            tmp_path / "02_filter_and_scale" / "rooftop" / "reference" / "RCP26"
            / "climate_year_2030" / "Test_Bus_220.nc"
        )
        with xr.open_dataset(climate_year) as written:
            assert list(written.data_vars) == ["tilt-35_S"]
            assert written["tilt-35_S"].values.tolist() == pytest.approx([4.0, 8.0])
        assert not (tmp_path / "temp_processing" / "rooftop" / "reference" / "RCP26").exists()


class TestTheTimestepIsHours:
    """A sum of 3-hourly powers is not an energy until it is multiplied out.

    The climate series carry one value per three hours, the historic side is
    already in Wh/Wp, and the bias correction divides one by the other. Getting
    this factor wrong does not fail anywhere -- it silently scales every
    exported profile by three.
    """

    def test_the_annual_sum_is_multiplied_by_the_timestep(
        self, step_02: ModuleType, tmp_path: Path
    ) -> None:
        """8 timesteps of 0.5 W/Wp is 8 x 0.5 x 3 = 12 Wh/Wp, not 4."""
        # Arrange
        folders = make_folders(step_02, tmp_path)
        xr.Dataset(
            {"tilt-35_S": ("time", np.full(8, 0.5))},
            coords={"time": pd.date_range("2018-01-01 00:00", periods=8, freq="3h")},
        ).to_netcdf(Path(folders.filtered) / "CH_Test_220.nc")
        installed = with_rooftop_weights({"CH_Test_220": ["tilt-35_S"]})
        sut = step_02._calculate_climate_mean_yield

        # Act
        result = sut("RCP26", installed, folders, CALIBRATION_YEARS)

        # Assert
        assert result == pytest.approx(12.0)

    @pytest.mark.parametrize(("calibration_years", "expected"), [
        ((2018, 2018), 8 * 0.5 * 3),
        ((2019, 2019), 8 * 2.0 * 3),
        ((2018, 2019), (8 * 0.5 * 3 + 8 * 2.0 * 3) / 2),
    ])
    def test_only_the_calibration_years_are_counted(
        self, step_02: ModuleType, tmp_path: Path,
        calibration_years: tuple[int, int], expected: float,
    ) -> None:
        # Arrange
        folders = make_folders(step_02, tmp_path)
        times = pd.date_range("2018-01-01", periods=8, freq="3h").append(
            pd.date_range("2019-01-01", periods=8, freq="3h")
        )
        xr.Dataset(
            {"tilt-35_S": ("time", np.repeat([0.5, 2.0], 8))}, coords={"time": times}
        ).to_netcdf(Path(folders.filtered) / "CH_Test_220.nc")
        installed = with_rooftop_weights({"CH_Test_220": ["tilt-35_S"]})
        sut = step_02._calculate_climate_mean_yield

        # Act
        result = sut("RCP26", installed, folders, calibration_years)

        # Assert
        assert result == pytest.approx(expected)
