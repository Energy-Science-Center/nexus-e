"""Tests for `gens_aggregation.py`: installations aggregated into gens."""

import dataclasses
import logging
import re
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pandas as pd
import pytest

from src.plugins.pv_climatedata_processor import (
    gens_aggregation,
    gens_costs,
    gens_table,
    profiles_table,
    technologies,
)
from src.plugins.pv_climatedata_processor.technologies.historic_reference_files import (
    locate_historic_reference,
)
from src.plugins.pv_climatedata_processor.technologies.profile import (
    NameGrammar,
)
from .conftest import (
    GEN_DEFAULTS,
    PROFILE_DEFAULTS,
    InstallationsFromNames,
    generator_context,
    build_gens_costs,
    profile_context,
    profile_dir,
    step_04_config,
    write_profile,
)


def own_buses(buses) -> dict:
    """Every input bus attached to the bus of its own name, as on strgrid2017."""
    return {bus: bus for bus in buses}


def rooftop_data_context(
    tmp_path: Path, units: list,
    aggregate: bool = True, zengarden: bool = False,
) -> SimpleNamespace:
    """The context `aggregate_to_gens` reads, with `units` as rooftop's NewUnits.xlsx.

    Input, export and inspection folders are kept apart: `input`, `out` and
    `inspection`. Every input bus is a bus of the grid, as on strgrid2017.
    """
    input_dir = tmp_path / "input"
    input_dir.mkdir(exist_ok=True)
    output_dir = tmp_path / "out"
    output_dir.mkdir(exist_ok=True)
    working_dir = tmp_path / "diagnostics"
    working_dir.mkdir(exist_ok=True)
    pd.DataFrame(units).to_excel(input_dir / "NewUnits.xlsx", index=False)

    ctx = SimpleNamespace(
        config=SimpleNamespace(
            technology=technologies.TECHNOLOGIES["rooftop"],
            input_data_path=str(input_dir),
            historic_reference_path=None,
            aggregate_pv_generators=aggregate,
            export_to_zengarden=zengarden,
        ),
        historic_reference_path=locate_historic_reference(
            None, technologies.TECHNOLOGIES["rooftop"]
        ),
        attach_input_buses=own_buses,
        output_dir=str(output_dir),
        installations_file=str(working_dir / "installations.xlsx"),
        gens_file=str(working_dir / "gens.xlsx"),
        create_output_dir=lambda: str(output_dir),
        create_diagnostics_dir=lambda: str(working_dir),
    )
    return ctx


class TestInputsAreNotMutated:
    """The step must not write into the directory it reads its inputs from."""

    GEN = "CH_RES_PV_Test_Bus_220_35_180_1-10kW"

    def test_the_input_directory_keeps_only_its_input(
        self, tmp_path: Path
    ) -> None:
        """Running the first stage must leave the input tree exactly as found."""
        # Arrange
        ctx = rooftop_data_context(
            tmp_path, [{"GenName": self.GEN, "Technology": "PV-roof", "Pmax": 2.0}]
        )
        before = sorted(p.name for p in Path(ctx.config.input_data_path).iterdir())

        # Act
        gens_aggregation.aggregate_to_gens(ctx)

        # Assert
        after = sorted(p.name for p in Path(ctx.config.input_data_path).iterdir())
        assert after == before == ["NewUnits.xlsx"]


class TestARunWithNothingBuiltIsRefused:
    GEN = "CH_RES_PV_Test_Bus_220_35_180_1-10kW"

    def test_the_error_names_the_technology(self, tmp_path: Path) -> None:
        """Open-field, agri and alpine read their installations elsewhere than rooftop."""
        # Arrange
        ctx = rooftop_data_context(
            tmp_path, [{"GenName": self.GEN, "Technology": "PV-roof", "Pmax": 0.0}]
        )
        message = (
            "No rooftop installations with P_built > 0: there is nothing to "
            "aggregate and nothing to export."
        )

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            gens_aggregation.aggregate_to_gens(ctx)


class TestAggregatedOrientationFields:
    """A group has no single orientation, so it does not claim one.

    A group is one bus and size class, whose members spread over several
    azimuths and tilts; its `Azimuth` and `Tilt` read AGGREGATED,
    whatever the number of members.
    """

    SOUTH_35 = "CH_RES_PV_Test_Bus_220_35_180_1-10kW"
    EAST_15 = "CH_RES_PV_Test_Bus_220_15_90_1-10kW"
    MIXED = [
        {"GenName": SOUTH_35, "Technology": "PV-roof", "Pmax": 2.0},
        {"GenName": EAST_15, "Technology": "PV-roof", "Pmax": 3.0},
    ]

    @pytest.mark.parametrize(
        ("units", "zengarden"),
        [(MIXED, False), (MIXED[:1], False), (MIXED, True)],
        ids=["mixed_group", "lone_member", "zengarden_aggregate"],
    )
    def test_a_group_says_aggregated_in_both_fields(
        self, tmp_path: Path, units: list, zengarden: bool
    ) -> None:
        # Arrange
        ctx = rooftop_data_context(tmp_path, units, zengarden=zengarden)

        # Act
        agg = gens_aggregation.aggregate_to_gens(ctx).table

        # Assert
        assert len(agg) == 1
        assert agg.iloc[0][["Azimuth", "Tilt"]].tolist() == ["AGGREGATED"] * 2

    def test_individual_generators_keep_their_own_orientation(
        self, tmp_path: Path
    ) -> None:
        """With aggregation off, each row keeps its generator's orientation and tilt."""
        # Arrange
        ctx = rooftop_data_context(tmp_path, self.MIXED, aggregate=False)

        # Act
        agg = gens_aggregation.aggregate_to_gens(ctx).table

        # Assert
        by_name = agg.set_index("Export_Name")
        assert by_name.loc[self.SOUTH_35, "Azimuth"] == "180"
        assert by_name.loc[self.SOUTH_35, "Tilt"] == "35"
        assert by_name.loc[self.EAST_15, "Azimuth"] == "90"
        assert by_name.loc[self.EAST_15, "Tilt"] == "15"


GENS_COLUMNS = [
    "BusName_PV Size Class", "Export_Name", "Total_Capacity", "GenNames", "Capacity_List",
    "Azimuth", "Tilt", "BusName", "PV Size Class",
]


class TestTheAggregateColumns:
    """`PV_Size_Class_List` belongs to the ZenGarden aggregation alone.

    That is not the same condition as `export_to_zengarden`: with aggregation
    off, a ZenGarden export has one row per generator and no size-class list.
    """

    GEN = "CH_RES_PV_Test_Bus_220_35_180_1-10kW"

    @pytest.mark.parametrize(
        ("aggregate", "zengarden", "expected"),
        [
            (True, True, GENS_COLUMNS + ["PV_Size_Class_List"]),
            (True, False, GENS_COLUMNS),
            (False, True, GENS_COLUMNS),
            (False, False, GENS_COLUMNS),
        ],
    )
    def test_every_flag_combination_gets_the_columns_it_built(
        self, tmp_path: Path,
        aggregate: bool, zengarden: bool, expected: list,
    ) -> None:
        # Arrange
        ctx = rooftop_data_context(
            tmp_path, [{"GenName": self.GEN, "Technology": "PV-roof", "Pmax": 2.0}],
            aggregate=aggregate, zengarden=zengarden,
        )

        # Act
        agg = gens_aggregation.aggregate_to_gens(ctx).table

        # Assert
        assert list(agg.columns) == expected


class TestTheGeneratorGroupsWorkbook:
    """The generator groups are written once, for people to check the run."""

    GEN = "CH_RES_PV_Test_Bus_220_35_180_1-10kW"

    def test_the_generator_groups_are_written_once_for_inspection(
        self, tmp_path: Path
    ) -> None:
        """One workbook, no pickle and no copy in the export folder."""
        # Arrange
        ctx = rooftop_data_context(
            tmp_path, [{"GenName": self.GEN, "Technology": "PV-roof", "Pmax": 2.0}]
        )

        # Act
        gens_aggregation.aggregate_to_gens(ctx)

        # Assert
        workbook = Path(ctx.gens_file)
        assert sorted(p.name for p in workbook.parent.iterdir()) == [
            "gens.xlsx", "installations.xlsx",
        ]
        assert list(Path(ctx.output_dir).iterdir()) == []

    def test_an_oversized_cell_is_announced_before_it_is_written(
        self, tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """openpyxl does not refuse it: the cell reads back silently truncated.

        Enough members that `GenNames` passes Excel's 32,767-character cell
        limit, which the real ZenGarden aggregate exceeds ten times over.
        """
        # Arrange
        units = [
            {"GenName": "CH_RES_PV_Test_Bus_220_35_180_1-10kW", "Technology": "PV-roof", "Pmax": 1.0}
        ] * 1400
        ctx = rooftop_data_context(tmp_path, units)

        # Act
        with caplog.at_level(logging.WARNING, logger=gens_aggregation.logger.name):
            gens_aggregation.aggregate_to_gens(ctx)

        # Assert
        warned = [
            r.getMessage() for r in caplog.records
            if r.levelno == logging.WARNING and "truncated" in r.getMessage()
        ]
        assert len(warned) == 1
        assert "GenNames" in warned[0]
        assert "32767" in warned[0]

    def test_a_normal_aggregate_is_not_warned_about(
        self, tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The warning must not fire on every run."""
        # Arrange
        ctx = rooftop_data_context(
            tmp_path, [{"GenName": self.GEN, "Technology": "PV-roof", "Pmax": 2.0}]
        )

        # Act
        with caplog.at_level(logging.WARNING, logger=gens_aggregation.logger.name):
            gens_aggregation.aggregate_to_gens(ctx)

        # Assert
        assert not [
            r for r in caplog.records if "truncated" in r.getMessage()
        ]


class TestInstallationsAndPricesComeFromTheTechnology:
    """Where installations come from, and which cost row prices a class."""

    BUS = "Test_Bus_220"

    def test_the_aggregate_is_built_from_the_technologys_installations(
        self, tmp_path: Path, rooftop_default_reference: Path
    ) -> None:
        """No NewUnits.xlsx anywhere: the technology's loader is the only source."""
        # Arrange
        output_dir = tmp_path / "out"
        output_dir.mkdir()
        working_dir = tmp_path / "diagnostics"
        working_dir.mkdir()
        installations = pd.DataFrame(
            [
                {"GenName": "unit_a", "BusName": self.BUS, "PV Size Class": "T2",
                 "Azimuth": "90", "Tilt": "90", "P_built": 2.0},
                {"GenName": "unit_b", "BusName": self.BUS, "PV Size Class": "T2",
                 "Azimuth": "270", "Tilt": "90", "P_built": 3.0},
                {"GenName": "unit_c", "BusName": self.BUS, "PV Size Class": "T1",
                 "Azimuth": "180", "Tilt": "25", "P_built": 4.0},
            ]
        )
        seen = []
        technology = dataclasses.replace(
            technologies.TECHNOLOGIES["rooftop"],
            read_installations=lambda path, reference: seen.append((path, reference)) or installations.copy(),
        )
        ctx = SimpleNamespace(
            config=SimpleNamespace(
                technology=technology,
                input_data_path=str(tmp_path / "input"),
                historic_reference_path=None,
                aggregate_pv_generators=True,
                export_to_zengarden=False,
            ),
            historic_reference_path=locate_historic_reference(
                None, technologies.TECHNOLOGIES["rooftop"]
            ),
            # Every input bus is a bus of the grid, as on strgrid2017.
            attach_input_buses=own_buses,
            output_dir=str(output_dir),
            installations_file=str(working_dir / "installations.xlsx"),
            gens_file=str(working_dir / "gens.xlsx"),
            create_output_dir=lambda: str(output_dir),
            create_diagnostics_dir=lambda: str(working_dir),
        )

        # Act
        agg = gens_aggregation.aggregate_to_gens(ctx).table

        # Assert: handed the input folder and the located reference -- here
        # rooftop's default, since the context declares none
        assert seen == [(
            str(tmp_path / "input"),
            str(rooftop_default_reference),
        )]
        # Grouped on (bus, class), capacity summed by hand
        by_class = agg.set_index("PV Size Class")["Total_Capacity"].to_dict()
        assert by_class == {"T1": 4.0, "T2": 5.0}
        assert sorted(agg["BusName_PV Size Class"]) == [
            f"{self.BUS}_T1", f"{self.BUS}_T2",
        ]

    def test_each_class_is_priced_through_the_technologys_cost_key(
        self, tmp_path: Path
    ) -> None:
        """Class T2 is priced from the cost row PV-agri-T2.

        1000 CHF/kW at parity, wacc 0.05 over 30 years: 65051.43508027657 Euro/MW/yr.
        """
        # Arrange
        ctx = generator_context(tmp_path, {self.BUS: "CH0001"})
        costs = build_gens_costs({"1-10kW": {2030: 1000.0}})
        costs = build_gens_costs({"PV-agri-T2": {2030: 1000.0}})
        ctx.config.technology = dataclasses.replace(
            technologies.TECHNOLOGIES["rooftop"], get_cost_key=lambda c: f"PV-agri-{c}"
        )
        aggregate = pd.DataFrame(
            [
                {
                    "BusName_PV Size Class": f"{self.BUS}_T2",
                    "Export_Name": f"CH_RES_AgriPV_{self.BUS}_T2",
                    "BusName": self.BUS,
                    "PV Size Class": "T2",
                    "GenNames": ["unit_a"],
                    "Capacity_List": [2.0],
                    "Total_Capacity": 2.0,
                }
            ]
        )

        # Act
        gens_table.write_gens_table(
            ctx, gens_aggregation.Gens(aggregate, InstallationsFromNames()), costs, GEN_DEFAULTS,
        )

        # Assert
        written = pd.read_csv(Path(ctx.output_dir) / "NexusInput_genstab_newPV.csv")
        assert written["InvCost"].iloc[0] == pytest.approx(
            65051.43508027657
        )

    def test_the_national_aggregate_prices_members_from_their_records(
        self, tmp_path: Path
    ) -> None:
        """A member's class comes from its installation record, priced through the cost key.

        `unit-44-east` follows no grammar; its record says T2, priced as PV-agri-T2.
        """
        # Arrange
        ctx = generator_context(tmp_path, {self.BUS: "CH0001"})
        costs = build_gens_costs({"1-10kW": {2030: 1000.0}})
        costs = build_gens_costs({"PV-agri-T2": {2030: 1000.0}})
        ctx.config.technology = dataclasses.replace(
            technologies.TECHNOLOGIES["rooftop"], get_cost_key=lambda c: f"PV-agri-{c}"
        )
        installations = {
            "unit-44-east": {"BusName": self.BUS, "Tilt": "90", "Azimuth": "90", "PV Size Class": "T2"},
        }
        row = {"GenNames": ["unit-44-east"], "Capacity_List": [2.0]}

        # Act
        ann_inv, _ = gens_costs.get_weighted_zengarden_costs(
            costs, ctx.config.technology, row, 2030, [], installations
        )

        # Assert: 1000 per kW over 30 years at 5 %
        assert ann_inv == pytest.approx(65051.43508027657)


class TestNamesAreReadAndWrittenByTheTechnologysGrammar:
    """Step 04 names and parses generators through the technology's grammar."""

    BUS = "Test_Bus_220"

    @staticmethod
    def agri_like():
        """A technology whose names carry the class before the bus."""
        return dataclasses.replace(
            technologies.TECHNOLOGIES["rooftop"],
            generator_names=NameGrammar(
                prefix="CH_RES_AgriPV_",
                fields=("PV Size Class", "BusName", "Azimuth", "Tilt"),
                open_field="BusName",
            ),
        )

    def aggregate_context(self, tmp_path, technology, zengarden=False):
        output_dir = tmp_path / "out"
        output_dir.mkdir(exist_ok=True)
        working_dir = tmp_path / "diagnostics"
        working_dir.mkdir(exist_ok=True)
        installations = pd.DataFrame(
            [{"GenName": f"CH_RES_AgriPV_T2_{self.BUS}_90_90", "BusName": self.BUS,
              "PV Size Class": "T2", "Azimuth": "90", "Tilt": "90", "P_built": 2.0}]
        )
        ctx = SimpleNamespace(
            config=SimpleNamespace(
                technology=dataclasses.replace(
                    technology, read_installations=lambda path, reference: installations.copy()
                ),
                input_data_path=str(tmp_path / "input"),
                historic_reference_path=None,
                aggregate_pv_generators=True,
                export_to_zengarden=zengarden,
            ),
            historic_reference_path=locate_historic_reference(
                None, technology
            ),
            # Every input bus is a bus of the grid, as on strgrid2017.
            attach_input_buses=own_buses,
            output_dir=str(output_dir),
            installations_file=str(working_dir / "installations.xlsx"),
            gens_file=str(working_dir / "gens.xlsx"),
            create_output_dir=lambda: str(output_dir),
            create_diagnostics_dir=lambda: str(working_dir),
        )
        return ctx

    @pytest.mark.parametrize(
        ("zengarden", "expected"),
        [
            (False, "CH_RES_AgriPV_Test_Bus_220_T2"),
            (True, "CH_RES_AgriPV_ZENGARDEN_PV_AGGREGATED"),
        ],
    )
    def test_exported_names_carry_the_technologys_prefix(
        self, tmp_path: Path, zengarden: bool, expected: str
    ) -> None:
        # Arrange
        ctx = self.aggregate_context(tmp_path, self.agri_like(), zengarden)

        # Act
        agg = gens_aggregation.aggregate_to_gens(ctx).table

        # Assert
        assert agg["Export_Name"].tolist() == [expected]

    def test_a_member_the_run_did_not_load_is_a_rejected_group(
        self, tmp_path: Path
    ) -> None:
        """`ValueError`, which `write_profiles_table` counts as a rejected group, not a `KeyError`."""
        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(
            "CH_RES_PV-open_44_90_45 is not among this run's installations"
        )):
            profiles_table._get_installation_orientation("CH_RES_PV-open_44_90_45", {})

    def test_a_name_listed_twice_with_different_details_is_refused(self) -> None:
        """Which record a profile was read for would depend on row order."""
        # Arrange
        frame = pd.DataFrame(
            [
                {"GenName": "g", "BusName": "A", "Tilt": "45", "Azimuth": "90", "PV Size Class": "x"},
                {"GenName": "g", "BusName": "B", "Tilt": "45", "Azimuth": "90", "PV Size Class": "x"},
            ]
        )

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(
            "1 generator name(s) are listed with different details: ['g']"
        )):
            gens_aggregation._get_installation_records(frame)

    def test_a_name_listed_twice_identically_is_one_record(self) -> None:
        # Arrange
        row = {"GenName": "g", "BusName": "A", "Tilt": "45", "Azimuth": "90", "PV Size Class": "x"}

        # Act
        result = gens_aggregation._get_installation_records(pd.DataFrame([row, row]))

        # Assert
        assert result == {"g": {"BusName": "A", "Tilt": "45", "Azimuth": "90", "PV Size Class": "x"}}


class TestInstallationsAttachToTheGridsBuses:
    """On strgrid2040 an installation's input bus may be missing: it attaches to
    the bus that replaced it, and several may attach to one bus."""

    def data_context(self, tmp_path: Path, attach_input_buses, aggregate=True):
        output_dir = tmp_path / "out"
        output_dir.mkdir(exist_ok=True)
        working_dir = tmp_path / "diagnostics"
        working_dir.mkdir(exist_ok=True)
        installations = pd.DataFrame(
            [
                {"GenName": "g_a", "BusName": "Bus_A_220", "PV Size Class": "1-10kW",
                 "Azimuth": "180", "Tilt": "35", "P_built": 2.0},
                {"GenName": "g_b", "BusName": "Bus_B_220", "PV Size Class": "1-10kW",
                 "Azimuth": "90", "Tilt": "35", "P_built": 3.0},
            ]
        )
        ctx = SimpleNamespace(
            config=SimpleNamespace(
                technology=dataclasses.replace(
                    technologies.TECHNOLOGIES["rooftop"],
                    read_installations=lambda path, reference: installations.copy(),
                ),
                input_data_path=str(tmp_path / "input"),
                historic_reference_path=None,
                aggregate_pv_generators=aggregate,
                export_to_zengarden=False,
            ),
            historic_reference_path=locate_historic_reference(
                None, technologies.TECHNOLOGIES["rooftop"]
            ),
            attach_input_buses=attach_input_buses,
            output_dir=str(output_dir),
            installations_file=str(working_dir / "installations.xlsx"),
            gens_file=str(working_dir / "gens.xlsx"),
            create_output_dir=lambda: str(output_dir),
            create_diagnostics_dir=lambda: str(working_dir),
        )
        return ctx

    @staticmethod
    def one_bus(buses) -> dict:
        return {bus: "Node_X_220" for bus in buses}

    def test_buses_attached_to_one_bus_are_one_group_there(
        self, tmp_path: Path
    ) -> None:
        # Arrange
        ctx = self.data_context(tmp_path, self.one_bus)

        # Act
        agg = gens_aggregation.aggregate_to_gens(ctx).table

        # Assert
        assert agg[["BusName", "Export_Name", "Total_Capacity"]].to_dict("records") == [
            {"BusName": "Node_X_220", "Export_Name": "CH_RES_PV_Node_X_220_1-10kW",
             "Total_Capacity": 5.0},
        ]
        assert agg["GenNames"].iloc[0] == ["g_a", "g_b"]

    def test_each_member_keeps_its_own_bus_for_its_profile(
        self, tmp_path: Path
    ) -> None:
        """1.0 W/Wp at 2 MW from bus A, 2.0 at 3 MW from bus B: 8.0 every hour."""
        # Arrange
        ctx = self.data_context(tmp_path, self.one_bus)
        groups = gens_aggregation.aggregate_to_gens(ctx)
        write_profile(profile_dir(tmp_path), {"tilt-35_S": 1.0}, bus="Bus_A_220")
        write_profile(profile_dir(tmp_path), {"tilt-35_E": 2.0}, bus="Bus_B_220")
        ctx = profile_context(tmp_path)

        # Act
        profiles_table.write_profiles_table(ctx, groups, PROFILE_DEFAULTS)

        # Assert
        assert groups.installations["g_b"]["BusName"] == "Bus_B_220"
        written = pd.read_csv(Path(ctx.output_dir) / "NexusInput_profiles_newPV_mv.csv")
        assert written["SUM"].tolist() == [pytest.approx(8.0 * 8760)]

    def test_unaggregated_generators_attach_to_the_bus_too(
        self, tmp_path: Path
    ) -> None:
        # Arrange
        ctx = self.data_context(tmp_path, self.one_bus, aggregate=False)

        # Act
        agg = gens_aggregation.aggregate_to_gens(ctx).table

        # Assert
        assert agg["BusName"].tolist() == ["Node_X_220", "Node_X_220"]
        assert agg["Export_Name"].tolist() == ["g_a", "g_b"]

    def test_the_context_attaches_by_the_configured_grid(self, step_04: ModuleType) -> None:
        # Arrange
        context = step_04.ExportContext(
            step_04_config(climate_scenario="RCP26", grid="strgrid2040")
        )

        # Act
        result = context.attach_input_buses(["CH_Ulrichen_380", "CH_Aathal_220"])

        # Assert
        assert result == {"CH_Ulrichen_380": "CH_Grimsel_220", "CH_Aathal_220": "CH_Aathal_220"}


class TestAnInstallationStatingItsOwnBus:
    """Alpine's installations are built on the buses of their file's grid:
    each sits on its own bus where the run's grid has it, and attaches
    through its bus where it does not."""

    INSTALLATIONS = pd.DataFrame(
        [
            {"GenName": "g_new", "BusName": "Bus_A_220", "Node": "Node_New_220",
             "PV Size Class": "alpine", "Azimuth": 180, "Tilt": 60, "P_built": 2.0},
            {"GenName": "g_old", "BusName": "Bus_A_220", "Node": "Bus_A_220",
             "PV Size Class": "alpine", "Azimuth": 180, "Tilt": 60, "P_built": 3.0},
        ]
    )

    def data_context(self, tmp_path: Path, grid_buses: set, asked: list):
        output_dir = tmp_path / "out"
        output_dir.mkdir(exist_ok=True)
        working_dir = tmp_path / "diagnostics"
        working_dir.mkdir(exist_ok=True)

        def attach_input_buses(buses):
            asked.append(list(buses))
            return {bus: f"{bus}_node" for bus in buses}

        ctx = SimpleNamespace(
            config=SimpleNamespace(
                grid="the_grid",
                technology=dataclasses.replace(
                    technologies.TECHNOLOGIES["rooftop"],
                    read_installations=lambda path, reference: self.INSTALLATIONS.copy(),
                ),
                input_data_path=str(tmp_path / "input"),
                historic_reference_path=None,
                aggregate_pv_generators=False,
                export_to_zengarden=False,
            ),
            historic_reference_path=locate_historic_reference(
                None, technologies.TECHNOLOGIES["rooftop"]
            ),
            attach_input_buses=attach_input_buses,
            read_grid_buses=lambda: grid_buses,
            output_dir=str(output_dir),
            installations_file=str(working_dir / "installations.xlsx"),
            gens_file=str(working_dir / "gens.xlsx"),
            create_output_dir=lambda: str(output_dir),
            create_diagnostics_dir=lambda: str(working_dir),
        )
        return ctx

    def test_a_bus_the_grid_has_is_its_own(
        self, tmp_path: Path
    ) -> None:
        # Arrange: as strgrid2040, which has both buses
        asked = []
        ctx = self.data_context(tmp_path, {"Node_New_220", "Bus_A_220"}, asked)

        # Act
        agg = gens_aggregation.aggregate_to_gens(ctx).table

        # Assert
        assert agg["BusName"].tolist() == ["Node_New_220", "Bus_A_220"]
        assert asked == [[]]

    def test_a_bus_the_grid_lacks_attaches_through_its_bus(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Arrange: as strgrid2017, which has the input bus and not the new one
        asked = []
        ctx = self.data_context(tmp_path, {"Bus_A_220"}, asked)

        # Act
        with caplog.at_level(logging.WARNING, logger=gens_aggregation.logger.name):
            agg = gens_aggregation.aggregate_to_gens(ctx).table

        # Assert
        assert agg["BusName"].tolist() == ["Bus_A_220_node", "Bus_A_220"]
        assert asked == [["Bus_A_220"]]
        assert "Node_New_220 is not a bus of the_grid, so it attaches through its input bus Bus_A_220" in caplog.text
        assert "Bus_A_220 is not a bus" not in caplog.text

    def test_its_profile_is_still_read_at_its_bus(
        self, tmp_path: Path
    ) -> None:
        # Arrange
        ctx = self.data_context(tmp_path, {"Node_New_220", "Bus_A_220"}, [])

        # Act
        result = gens_aggregation.aggregate_to_gens(ctx)

        # Assert
        assert result.installations["g_new"]["BusName"] == "Bus_A_220"

    def test_the_context_knows_the_configured_grids_buses(self, step_04: ModuleType) -> None:
        # Arrange
        context = step_04.ExportContext(
            step_04_config(climate_scenario="RCP26", grid="strgrid2040")
        )

        # Act
        result = context.read_grid_buses()

        # Assert
        assert {"CH_Chavalon_220", "CH_Pallazuit_220", "CH_Rotondo_220"} <= result
        assert "CH_Ulrichen_380" not in result
