"""Tests for `step_05_validation.py`."""

import dataclasses
import logging
import os
import re
from pathlib import Path
from types import ModuleType

import pandas as pd
import pytest

from src.plugins.pv_climatedata_processor import definitions
from src.plugins.pv_climatedata_processor import gens_aggregation
from src.plugins.pv_climatedata_processor import gens_table
from src.plugins.pv_climatedata_processor import paths
from src.plugins.pv_climatedata_processor import profiles_table
from src.plugins.pv_climatedata_processor import technologies
from .conftest import (
    GEN_DEFAULTS,
    PROFILE_DEFAULTS,
    build_gens_costs,
    generator_context,
    profile_context,
    profile_dir,
    step_04_config,
    step_05_config,
    write_profile,
)

NAME = "CH_RES_PV_Test_Bus_220_1-10kW"
OTHER_NAME = "CH_RES_PV_Other_Bus_220_1-10kW"
CAPACITY = "Pmax"
# The label a standard export's messages start with; a ZenGarden export uses its year.
GLOBAL = "Global (All Data)"


def generator(name: str = NAME, year: int = 2030, gen_num: int = 1, capacity=2.0) -> dict:
    """One generator row, with the columns step 04 writes."""
    return {"GenNum": gen_num, "GenName": name, "StartYr": year, CAPACITY: capacity}


def profile(name: str = NAME, year: int = 2030, value: float = 1.0) -> dict:
    """One profile row: `value` in each of the 8760 hours, and their SUM."""
    row = {"idProfile": 1, "name": name, "year": year}
    row.update({str(h): value for h in range(1, definitions.HOURS_PER_YEAR + 1)})
    row["SUM"] = value * definitions.HOURS_PER_YEAR
    return row


def write_pair(folder: Path, generators: list, profiles: list, year: int | None = None) -> None:
    """Write the gens and profiles table, per year when `year` is given."""
    pd.DataFrame(generators).to_csv(folder / paths.gens_table_file(year), index=False)
    pd.DataFrame(profiles).to_csv(folder / paths.profiles_table_file(year), index=False)


def errors(caplog: pytest.LogCaptureFixture) -> list[str]:
    """The error messages of the checks, without the closing verdict line."""
    return [
        r.getMessage() for r in caplog.records
        if r.levelno >= logging.ERROR and not r.getMessage().startswith("VALIDATION FAILED")
    ]


class TestExportedTableNames:
    """Step 04 writes and step 05 reads the tables under one definition,
    named as Nexus-e reads them."""

    @pytest.mark.parametrize(
        ("year", "generators", "profiles"),
        [
            (None, "NexusInput_genstab_newPV.csv", "NexusInput_profiles_newPV_mv.csv"),
            (2050, "NexusInput_genstab_newPV_2050.csv", "NexusInput_profiles_newPV_mv_2050.csv"),
        ],
    )
    def test_the_names_nexus_e_reads(
        self, year: int | None, generators: str, profiles: str
    ) -> None:
        # Act
        result = (paths.gens_table_file(year), paths.profiles_table_file(year))

        # Assert
        assert result == (generators, profiles)


class TestStep05FindsStep04sExport:
    """Steps 04 and 05 resolve the same export directory from the same settings."""

    @pytest.mark.parametrize(
        ("grid", "target_years", "export_to_zengarden"),
        [
            ("strgrid2017", [2030, 2040, 2050], False),
            ("strgrid2017", [2050], False),
            ("strgrid2017", [2040, 2030], False),
            ("strgrid2017", [2030, 2040, 2050], True),
            ("strgrid2017", [2050], True),
            ("strgrid2040", [2030], False),
        ],
    )
    def test_step_05_looks_where_step_04_wrote(
        self,
        step_04: ModuleType,
        step_05: ModuleType,
        tmp_path: Path,
        grid: str,
        target_years: list[int],
        export_to_zengarden: bool,
    ) -> None:
        """Step 04 creates the directory, and step 05 resolves it from the same settings.

        The two steps reach the path by different routes, so the directories
        themselves are compared.
        """
        # Arrange
        context = step_04.ExportContext(
            step_04_config(
                climate_scenario="RCP26",
                target_years=target_years,
                export_to_zengarden=export_to_zengarden,
                base_dir=str(tmp_path),
                output_root=str(tmp_path),
                grid=grid,
            )
        )

        # Act: the stages create the directory when they write, so this test
        # has to ask for it the same way they do.
        written = context.create_output_dir()
        resolved = step_05._get_export_dir(
            str(tmp_path), grid, context.run_folder, "RCP26", target_years,
            "winteropt", export_to_zengarden,
        )

        # Assert
        assert os.path.isdir(written)
        assert resolved == written


class TestVerdict:
    """`_validate_export` returns True only when the export passes every check."""

    def test_run_reports_failure_when_the_exported_files_are_missing(
        self, step_05: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Nothing exported is a failed validation, not a silent pass."""
        # Arrange
        sut = step_05._validate_export
        missing = [
            os.path.join(str(tmp_path), "NexusInput_genstab_newPV.csv"),
            os.path.join(str(tmp_path), "NexusInput_profiles_newPV_mv.csv"),
        ]

        # Act
        with caplog.at_level(logging.INFO, logger=step_05.logger.name):
            result = sut(str(tmp_path), export_to_zengarden=False, target_years=[2050])

        # Assert
        assert result is False
        assert errors(caplog) == [
            f"Validation failed: 2 of the 2 expected output files are missing: {', '.join(missing)}"
        ]


class TestAFailedValidationFailsTheStep:
    def test_run_raises_when_the_export_fails_validation(
        self, step_05: ModuleType, tmp_path: Path
    ) -> None:
        """An empty export directory: both tables are missing."""
        # Arrange
        export = tmp_path / "final_results" / "strgrid2017" / "rooftop" / "2016_flat_ew_optimized" / "RCP26" / "2050" / "winteropt"
        export.mkdir(parents=True)

        # Act & Assert
        with pytest.raises(
            RuntimeError,
            match=re.escape(f"Validation failed in {export}; see the errors above"),
        ):
            step_05.run(step_05_config(output_root=str(tmp_path)))


class TestPredicates:
    """Invalid exports are rejected, each by the check that names its fault.

    A pass requires a complete hourly schema, finite values, a `SUM` that
    matches those values, and a join that carries the year.
    """

    def test_a_complete_pair_passes(
        self, step_05: ModuleType, tmp_path: Path
    ) -> None:
        """The predicates must not be vacuously strict."""
        # Arrange
        write_pair(tmp_path, [generator()], [profile()])
        sut = step_05._validate_export

        # Act
        result = sut(str(tmp_path), export_to_zengarden=False, target_years=[2050])

        # Assert
        assert result is True

    def test_a_generator_without_a_profile_for_its_year_is_rejected(
        self, step_05: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Generators for 2030 and 2040, a profile only for 2030."""
        # Arrange
        write_pair(
            tmp_path,
            [generator(year=2030), generator(year=2040, gen_num=2)],
            [profile(year=2030)],
        )
        sut = step_05._validate_export

        # Act
        with caplog.at_level(logging.INFO, logger=step_05.logger.name):
            result = sut(str(tmp_path), export_to_zengarden=False, target_years=[2050])

        # Assert
        assert result is False
        assert errors(caplog) == [f"{GLOBAL}: 1 generator(s) have no profile for their own year"]

    def test_a_profile_matching_no_generator_is_a_warning_not_a_failure(
        self, step_05: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A profile for a year not being exported is ordinary: it is logged as a warning and the export passes."""
        # Arrange
        write_pair(tmp_path, [generator()], [profile(), profile(name=OTHER_NAME)])
        sut = step_05._validate_export

        # Act
        with caplog.at_level(logging.WARNING, logger=step_05.logger.name):
            result = sut(str(tmp_path), export_to_zengarden=False, target_years=[2050])

        # Assert
        assert result is True
        assert [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING] == [
            f"{GLOBAL}: 1 profile(s) match no generator"
        ]

    @pytest.mark.parametrize(
        ("table", "column", "export_to_zengarden"),
        [
            ("gens", CAPACITY, False),
            ("gens", CAPACITY, True),
            ("gens", "GenName", False),
            ("gens", "GenNum", False),
            ("gens", "StartYr", False),
            ("profiles", "name", False),
            ("profiles", "year", False),
            ("profiles", "SUM", False),
        ],
    )
    def test_a_table_missing_a_required_column_is_rejected(
        self, step_05: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture,
        table: str, column: str, export_to_zengarden: bool,
    ) -> None:
        """No other column is taken in its place, e.g. 'P_built' for the capacity."""
        # Arrange: a complete pair, less the one column.
        rows = {"gens": generator(), "profiles": profile()}
        del rows[table][column]
        year = 2030 if export_to_zengarden else None
        write_pair(tmp_path, [rows["gens"]], [rows["profiles"]], year)
        sut = step_05._validate_export
        label = "2030" if export_to_zengarden else GLOBAL

        # Act
        with caplog.at_level(logging.INFO, logger=step_05.logger.name):
            result = sut(
                str(tmp_path), export_to_zengarden=export_to_zengarden,
                target_years=[2030],
            )

        # Assert
        assert result is False
        assert errors(caplog) == [f"{label}: {table} table is missing ['{column}']"]

    @pytest.mark.parametrize(
        ("generator_csv", "message"),
        [
            ("GenNum,GenName,StartYr,Pmax\n", "the gens table has no rows"),
            (None, "the profiles table has no rows"),
        ],
        ids=["no_generators", "no_profiles"],
    )
    def test_a_table_without_rows_is_rejected(
        self, step_05: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture,
        generator_csv: str | None, message: str,
    ) -> None:
        """A header-only table fails: nothing to check is not a pass."""
        # Arrange: None writes one complete generator row.
        write_pair(tmp_path, [generator()], [profile()])
        if generator_csv is not None:
            (tmp_path / "NexusInput_genstab_newPV.csv").write_text(generator_csv)
        (tmp_path / "NexusInput_profiles_newPV_mv.csv").write_text("name,year,SUM\n")
        sut = step_05._validate_export

        # Act
        with caplog.at_level(logging.INFO, logger=step_05.logger.name):
            result = sut(str(tmp_path), export_to_zengarden=False, target_years=[2050])

        # Assert
        assert result is False
        assert errors(caplog) == [f"{GLOBAL}: {message}"]

    def test_an_unreadable_csv_is_rejected(
        self, step_05: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Arrange: a zero-byte file has no header for pandas to read.
        write_pair(tmp_path, [generator()], [profile()])
        (tmp_path / "NexusInput_genstab_newPV.csv").write_text("")
        sut = step_05._validate_export

        # Act
        with caplog.at_level(logging.INFO, logger=step_05.logger.name):
            result = sut(str(tmp_path), export_to_zengarden=False, target_years=[2050])

        # Assert
        assert result is False
        assert errors(caplog) == [f"{GLOBAL}: could not read the exported CSVs"]

    @pytest.mark.parametrize(
        ("fault", "expected_errors"),
        [
            # A missing hour leaves the hourly total undefined, so the SUM disagrees too.
            ("nan_hour", [
                f"{GLOBAL}: 1 hourly value(s) are missing or non-finite",
                f"{GLOBAL}: 1 profile(s) whose SUM disagrees with their hourly values",
            ]),
            ("wrong_sum", [
                f"{GLOBAL}: 1 profile(s) whose SUM disagrees with their hourly values",
            ]),
            ("missing_hour_column", [
                f"{GLOBAL}: profiles table is missing 1 of the 8760 hourly columns, first: ['4000']",
            ]),
        ],
    )
    def test_an_hourly_fault_is_rejected(
        self, step_05: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture,
        fault: str, expected_errors: list[str],
    ) -> None:
        # Arrange
        row = profile()
        if fault == "nan_hour":
            row["4000"] = float("nan")
        elif fault == "wrong_sum":
            row["SUM"] = 999.0
        else:
            del row["4000"]
        write_pair(tmp_path, [generator()], [row])
        sut = step_05._validate_export

        # Act
        with caplog.at_level(logging.INFO, logger=step_05.logger.name):
            result = sut(str(tmp_path), export_to_zengarden=False, target_years=[2050])

        # Assert
        assert result is False
        assert errors(caplog) == expected_errors

    def test_a_repeated_gen_num_is_rejected(
        self, step_05: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """GenNum maps onto generator ids downstream, so a repeat is rejected."""
        # Arrange
        write_pair(
            tmp_path,
            [generator(), generator(name=OTHER_NAME, gen_num=1)],
            [profile(), profile(name=OTHER_NAME)],
        )
        sut = step_05._validate_export

        # Act
        with caplog.at_level(logging.INFO, logger=step_05.logger.name):
            result = sut(str(tmp_path), export_to_zengarden=False, target_years=[2050])

        # Assert
        assert result is False
        assert errors(caplog) == [f"{GLOBAL}: GenNum repeats 1 time(s), first: [1]"]

    @pytest.mark.parametrize("table", ["generator", "profile"])
    def test_a_repeated_name_year_key_is_rejected(
        self, step_05: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture,
        table: str,
    ) -> None:
        """Generators and profiles join on (name, year), so a key may appear once per table."""
        # Arrange
        if table == "generator":
            write_pair(tmp_path, [generator(gen_num=1), generator(gen_num=2)], [profile()])
        else:
            write_pair(tmp_path, [generator()], [profile(), profile()])
        sut = step_05._validate_export

        # Act
        with caplog.at_level(logging.INFO, logger=step_05.logger.name):
            result = sut(str(tmp_path), export_to_zengarden=False, target_years=[2050])

        # Assert
        assert result is False
        assert errors(caplog) == [
            f"{GLOBAL}: 1 {table} (name, year) key(s) repeat, first: [('{NAME}', 2030)]"
        ]

    def test_the_validator_accepts_what_step_04_writes(
        self, step_04: ModuleType, step_05: ModuleType, tmp_path: Path
    ) -> None:
        """A pair written by step 04's own gens and profiles tables passes."""
        # Arrange
        bus, gen = "Test_Bus_220", "CH_RES_PV_Test_Bus_220_35_180_1-10kW"
        aggregate = pd.DataFrame(
            [
                {
                    "BusName_PV Size Class": f"{bus}_1-10kW",
                    "Export_Name": f"CH_RES_PV_{bus}_1-10kW",
                    "BusName": bus,
                    "PV Size Class": "1-10kW",
                    "GenNames": [gen],
                    "Capacity_List": [2.0],
                    "Total_Capacity": 2.0,
                }
            ]
        )
        groups = gens_aggregation.Gens(aggregate, {
            gen: {"BusName": bus, "Tilt": "35", "Azimuth": "180", "PV Size Class": "1-10kW"},
        })
        write_profile(profile_dir(tmp_path), {"tilt-35_S": 1.0})
        gens_table.write_gens_table(
            generator_context(tmp_path, {bus: "CH0001"}), groups,
            build_gens_costs({"1-10kW": {2030: 1000.0}}), GEN_DEFAULTS,
        )
        profiles_table.write_profiles_table(profile_context(tmp_path), groups, PROFILE_DEFAULTS)
        sut = step_05._validate_export

        # Act
        result = sut(
            str(tmp_path / "out"), export_to_zengarden=False, target_years=[2050]
        )

        # Assert
        assert result is True


class TestZenGardenExport:
    """A ZenGarden export has one table pair per output year."""

    def test_each_year_it_is_handed_is_validated(
        self, step_05: ModuleType, tmp_path: Path
    ) -> None:
        """ZenGarden mode validates the per-year pair of each year it is given."""
        # Arrange
        write_pair(tmp_path, [generator(year=2040)], [profile(year=2040)], year=2040)
        sut = step_05._validate_export

        # Act
        result = sut(str(tmp_path), export_to_zengarden=True, target_years=[2040])

        # Assert
        assert result is True

    @pytest.mark.parametrize(
        ("missing_file", "message"),
        [
            ("NexusInput_genstab_newPV_2030.csv", "Gens table missing: {path}"),
            ("NexusInput_profiles_newPV_mv_2030.csv", "Profiles table missing: {path}"),
        ],
    )
    def test_a_year_missing_a_file_fails_and_the_next_year_is_still_checked(
        self, step_05: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture,
        missing_file: str, message: str,
    ) -> None:
        # Arrange: 2030 lacks one of its tables, 2040 is complete.
        write_pair(tmp_path, [generator(year=2030)], [profile(year=2030)], year=2030)
        write_pair(tmp_path, [generator(year=2040)], [profile(year=2040)], year=2040)
        (tmp_path / missing_file).unlink()
        sut = step_05._validate_export

        # Act
        with caplog.at_level(logging.INFO, logger=step_05.logger.name):
            result = sut(
                str(tmp_path), export_to_zengarden=True, target_years=[2030, 2040]
            )

        # Assert
        assert result is False
        assert errors(caplog) == [message.format(path=os.path.join(str(tmp_path), missing_file))]
        assert "2040: every generator has a profile for its year" in [
            r.getMessage() for r in caplog.records
        ]


class TestTheExportDirectoryMustExist:
    """Only the directory step 04 should have written is validated."""

    def parent(self, tmp_path: Path) -> Path:
        return tmp_path / "final_results" / "strgrid2017" / "rooftop" / "RCP26" / "2030"

    def test_the_configured_directory_is_validated(
        self, step_05: ModuleType, tmp_path: Path
    ) -> None:
        # Arrange
        (self.parent(tmp_path) / "winteropt").mkdir(parents=True)

        # Act
        result = step_05._get_export_dir(str(tmp_path), "strgrid2017", "rooftop", "RCP26", [2030], "winteropt", False)

        # Assert
        assert result == str(self.parent(tmp_path) / "winteropt")

    def test_another_export_in_its_place_is_not_validated_instead(
        self, step_05: ModuleType, tmp_path: Path
    ) -> None:
        """A stale ewopt export must not pass for a winteropt run whose export failed."""
        # Arrange
        (self.parent(tmp_path) / "ewopt").mkdir(parents=True)
        expected = self.parent(tmp_path) / "winteropt"

        # Act & Assert
        with pytest.raises(
            FileNotFoundError,
            match=re.escape(f"Nothing to validate: step 04's export {expected} does not exist"),
        ):
            step_05._get_export_dir(str(tmp_path), "strgrid2017", "rooftop", "RCP26", [2030], "winteropt", False)


class TestRunValidatesWhatItsConfigNames:
    """Which export is validated comes from the `Step05Config` alone."""

    @staticmethod
    def record_lookups(
        step_05: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> list:
        """Stub the directory lookup and the validator; keep what was asked for."""
        seen: list = []
        monkeypatch.setattr(
            step_05, "_get_export_dir",
            lambda base, grid, run, scenario, years, folder, zengarden: seen.append(
                {"grid": grid, "run": run, "scenario": scenario,
                 "years": years, "folder": folder}
            ) or str(tmp_path),
        )
        monkeypatch.setattr(
            step_05, "_validate_export", lambda *args, **kwargs: True,
        )
        return seen

    def test_the_scenario_years_grid_and_folder_come_from_the_config(
        self, step_05: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Arrange
        seen = self.record_lookups(step_05, monkeypatch, tmp_path)
        config = step_05_config(
            climate_scenario="RCP85", target_years=[2040], grid="strgrid2040",
            pv_optimization_folder="ewopt",
        )

        # Act
        step_05.run(config)

        # Assert
        assert seen == [{
            "grid": "strgrid2040",
            "run": os.path.join("rooftop", "2016_flat_ew_optimized"),
            "scenario": "RCP85",
            "years": [2040],
            "folder": "ewopt",
        }]

    def test_the_technology_and_its_reference_pick_the_export(
        self, step_05: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """They name the final_results folder, as they named step 04's."""
        # Arrange
        seen = self.record_lookups(step_05, monkeypatch, tmp_path)
        technology = dataclasses.replace(technologies.TECHNOLOGIES["rooftop"], key="agri")
        reference = tmp_path / "agri_scenario2.nc"
        reference.touch()

        # Act
        step_05.run(step_05_config(technology=technology))
        step_05.run(step_05_config(
            technology=technology, historic_reference_path=str(reference)
        ))

        # Assert
        assert [lookup["run"] for lookup in seen] == [
            os.path.join("agri", "2016_flat_ew_optimized"),
            os.path.join("agri", "agri_scenario2"),
        ]


class TestCapacityCoercion:
    """A non-numeric capacity and a capacity <= 0 are reported apart.

    Each needs a different fix: '1,5' is a decimal comma, 0.0 a generator
    that has no capacity.
    """

    @pytest.mark.parametrize(
        ("capacity", "first"),
        [
            ("1,5", "['1,5']"),
            ("two", "['two']"),
            # pandas reads both as a missing value.
            ("N/A", "[nan]"),
            ("", "[nan]"),
        ],
    )
    def test_an_unparseable_capacity_is_reported_as_non_numeric(
        self, step_05: ModuleType, tmp_path: Path,
        caplog: pytest.LogCaptureFixture, capacity: str, first: str,
    ) -> None:
        # Arrange
        write_pair(tmp_path, [generator(capacity=capacity)], [profile()])
        sut = step_05._validate_export

        # Act
        with caplog.at_level(logging.INFO, logger=step_05.logger.name):
            result = sut(str(tmp_path), export_to_zengarden=False, target_years=[2050])

        # Assert
        assert result is False
        assert errors(caplog) == [
            f"{GLOBAL}: 1 generator(s) have a non-numeric {CAPACITY}, first: {first}"
        ]

    @pytest.mark.parametrize("capacity", [0.0, -1.5])
    def test_a_number_that_is_not_positive_is_reported_as_non_positive(
        self, step_05: ModuleType, tmp_path: Path,
        caplog: pytest.LogCaptureFixture, capacity: float,
    ) -> None:
        # Arrange
        write_pair(tmp_path, [generator(capacity=capacity)], [profile()])
        sut = step_05._validate_export

        # Act
        with caplog.at_level(logging.INFO, logger=step_05.logger.name):
            result = sut(str(tmp_path), export_to_zengarden=False, target_years=[2050])

        # Assert
        assert result is False
        assert errors(caplog) == [f"{GLOBAL}: 1 generator(s) have {CAPACITY} <= 0"]

    def test_the_two_reasons_are_counted_separately(
        self, step_05: ModuleType, tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """One of each, plus a good one: each reason counts its own generator once."""
        # Arrange
        names = [NAME, NAME + "_B", NAME + "_C"]
        write_pair(
            tmp_path,
            [
                generator(name=names[0], gen_num=1, capacity=2.0),
                generator(name=names[1], gen_num=2, capacity="N/A"),
                generator(name=names[2], gen_num=3, capacity=0.0),
            ],
            [profile(name=name) for name in names],
        )
        sut = step_05._validate_export

        # Act
        with caplog.at_level(logging.INFO, logger=step_05.logger.name):
            result = sut(str(tmp_path), export_to_zengarden=False, target_years=[2050])

        # Assert
        assert result is False
        assert errors(caplog) == [
            f"{GLOBAL}: 1 generator(s) have a non-numeric {CAPACITY}, first: [nan]",
            f"{GLOBAL}: 1 generator(s) have {CAPACITY} <= 0",
        ]

    def test_the_total_says_how_many_rows_it_covers(
        self, step_05: ModuleType, tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The total skips a non-numeric capacity, and says so."""
        # Arrange
        write_pair(
            tmp_path,
            [generator(gen_num=1, capacity=2.0), generator(name=NAME + "_B", gen_num=2, capacity="N/A")],
            [profile()],
        )
        sut = step_05._validate_export

        # Act
        with caplog.at_level(logging.INFO, logger=step_05.logger.name):
            sut(str(tmp_path), export_to_zengarden=False, target_years=[2050])

        # Assert
        assert [m.getMessage() for m in caplog.records if "total capacity" in m.getMessage()] == [
            f"{GLOBAL}: total capacity 2.00 MW over the 1 numeric row(s) of 2"
        ]

    def test_a_clean_table_reports_one_plain_total(
        self, step_05: ModuleType, tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Nothing coerced away, so the total needs no qualification."""
        # Arrange
        write_pair(tmp_path, [generator(capacity=2.0)], [profile()])
        sut = step_05._validate_export

        # Act
        with caplog.at_level(logging.INFO, logger=step_05.logger.name):
            result = sut(str(tmp_path), export_to_zengarden=False, target_years=[2050])

        # Assert
        assert result is True
        assert [m.getMessage() for m in caplog.records if "total capacity" in m.getMessage()] == [
            f"{GLOBAL}: total capacity 2.00 MW"
        ]


class TestTheRequiredColumnsAreTheSharedNames:
    def test_the_validator_requires_what_step_04_writes(self, step_05: ModuleType) -> None:
        """Step 05's required columns are the schema names step 04 writes."""
        # Act & Assert
        assert step_05.REQUIRED_GENS_COLUMNS == (
            definitions.GEN_NAME_COLUMN,
            definitions.GEN_NUMBER_COLUMN,
            definitions.GEN_START_YEAR_COLUMN,
            definitions.GEN_CAPACITY_COLUMN,
        )
        assert step_05.REQUIRED_PROFILES_COLUMNS == (
            definitions.PROFILE_NAME_COLUMN,
            definitions.PROFILE_YEAR_COLUMN,
            definitions.PROFILE_SUM_COLUMN,
        )
