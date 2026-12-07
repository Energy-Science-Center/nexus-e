"""Tests for `gens_table.py`: the gens table and its ZenGarden cost report."""

import dataclasses
import logging
import os
import re
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from src.plugins.pv_climatedata_processor import (
    definitions,
    gens_aggregation,
    gens_costs,
    gens_table,
    technologies,
)
from src.plugins.pv_climatedata_processor.paths import (
    MODULE_DIR,
    grid_bus_table,
)
from src.plugins.pv_climatedata_processor.technologies import (
    TECHNOLOGIES,
)
from .conftest import (
    GEN_DEFAULTS,
    REAL_CONFIGURATION,
    InstallationsFromNames,
    generator_context,
    build_gens_costs,
)


class TestGenNumUniqueness:
    """GenNum becomes idGen downstream, so a repeat is a colliding identifier."""

    def test_continuous_numbering_is_accepted(self) -> None:
        """Six generators over two years number 1 to 6, not 1-3 twice."""
        # Arrange
        frame = pd.DataFrame({"GenNum": [1, 2, 3, 4, 5, 6]})

        # Act
        result = gens_table.check_gen_num_unique(frame, "NexusInput_genstab_newPV.csv")

        # Assert: no exception
        assert result is None

    def test_the_per_year_restart_is_rejected(self) -> None:
        """1...N once per year in one file is refused."""
        # Arrange
        frame = pd.DataFrame({"GenNum": [1, 2, 3, 1, 2, 3, 1, 2, 3]})

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(
            "GenNum repeats in NexusInput_genstab_newPV.csv: 6 of 9 rows reuse a number "
            "already written (first few: [1, 2, 3]). GenNum must be unique across the export."
        )):
            gens_table.check_gen_num_unique(frame, "NexusInput_genstab_newPV.csv")


class TestTheZenGardenReportIsNotEchoedInFull:
    """The cost report's path is logged at `info`, its contents at `debug`."""

    def test_the_path_is_info_and_the_contents_are_debug(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Arrange
        ctx = generator_context(tmp_path, {"CH_Test_220": "CH0001"})
        report_lines = ["ZenGarden Cost Report - Year 2030", "-" * 50,
                        "Total Aggregated Capacity: 12.3456 MW"]

        # Act
        with caplog.at_level(logging.DEBUG, logger=gens_table.__name__):
            gens_table._write_zengarden_cost_report(ctx, 2030, report_lines)

        # Assert
        info = [r.getMessage() for r in caplog.records if r.levelno == logging.INFO]
        debug = [r.getMessage() for r in caplog.records if r.levelno == logging.DEBUG]
        assert any("ZenGarden_Cost_Report_2030.txt" in m for m in info)
        assert not any("Total Aggregated Capacity" in m for m in info)
        assert any("Total Aggregated Capacity: 12.3456 MW" in m for m in debug)


class TestTheGeneratorTableCarriesTheDbColumnNames:
    """The header is what `upload_res_data` reads directly, so pin it."""

    BUS = "Test_Bus_220"

    def one_unit(self) -> pd.DataFrame:
        return pd.DataFrame(
            [
                {
                    "BusName_PV Size Class": f"{self.BUS}_1-10kW",
                    "Export_Name": f"CH_RES_PV_{self.BUS}_1-10kW",
                    "BusName": self.BUS,
                    "PV Size Class": "1-10kW",
                    "GenNames": ["CH_RES_PV_Test_Bus_220_35_180_1-10kW"],
                    "Capacity_List": [2.0],
                    "Total_Capacity": 2.0,
                }
            ]
        )

    def test_the_capacity_lands_in_pmax(
        self, tmp_path: Path
    ) -> None:
        """2 MW built for 2030 is written under Pmax, with its year in StartYr beside it."""
        # Arrange
        ctx = generator_context(tmp_path, {self.BUS: "CH0001"})
        costs = build_gens_costs({"1-10kW": {2030: 1000.0}})

        # Act
        gens_table.write_gens_table(
            ctx, gens_aggregation.Gens(self.one_unit(), InstallationsFromNames()), costs, GEN_DEFAULTS,
        )

        # Assert
        written = pd.read_csv(
            Path(ctx.output_dir) / "NexusInput_genstab_newPV.csv"
        )
        assert written["Pmax"].iloc[0] == pytest.approx(2.0)
        assert written["StartYr"].iloc[0] == 2030
        assert written["GenNum"].iloc[0] == 1


class TestTheNodesComeFromTheGridsTable:
    """One bus table per grid, not one sheet per year."""

    def test_the_strgrid2017_bus_table_is_read_by_bus_name(self) -> None:
        """Each of the committed table's 178 buses, with its id, Swissgrid code and canton."""
        # Arrange
        table = grid_bus_table(Path(MODULE_DIR) / "grid_data", "strgrid2017")

        # Act
        result = gens_table._read_bus_info(table)

        # Assert
        assert len(result) == 178
        assert result["CH_Verbois_220"] == {
            "idIntBus": 2, "SwissgridNodeCode": "SVERBO2A", "SubRegion": "GE",
        }
        assert result["CH_Aathal_220"]["idIntBus"] == 97

    def test_the_configured_grid_is_the_table_read(
        self, tmp_path: Path
    ) -> None:
        # Arrange
        ctx = generator_context(tmp_path, {"Bus_220": "CH0001"})
        costs = build_gens_costs({"1-10kW": {2030: 1000.0}})
        (tmp_path / "grid_data" / "strgrid2040").mkdir()
        pd.DataFrame(
            [{"NodeId": "Bus_220", "AfemNodeNum": 7, "NodeCode": "C2040", "CantonCode": "BE"}]
        ).to_excel(tmp_path / "grid_data" / "strgrid2040" / "nodeCodes_strgrid2040.xlsx", index=False)
        ctx.config.grid = "strgrid2040"

        # Act
        gens_table.write_gens_table(ctx, gens_aggregation.Gens(pd.DataFrame([{
            "BusName_PV Size Class": "Bus_220_1-10kW", "Export_Name": "CH_RES_PV_Bus_220_1-10kW",
            "BusName": "Bus_220", "PV Size Class": "1-10kW", "GenNames": ["g"],
            "Capacity_List": [1.0], "Total_Capacity": 1.0,
        }]), InstallationsFromNames()), costs, GEN_DEFAULTS)

        # Assert: C2040 is only in strgrid2040's table
        written = pd.read_csv(Path(ctx.output_dir) / "NexusInput_genstab_newPV.csv")
        assert written["SwissgridNodeCode"].tolist() == ["C2040"]


class TestTheZenGardenAggregateIdentity:
    """A bus resolves to its details, and only the national gen gets a stand-in.

    The aggregate stands for the whole country, so its identity must be no
    real bus's. The lookup does not depend on the export mode.
    """

    BUS = "Test_Bus_220"

    def test_no_field_can_be_a_real_value(self) -> None:
        """No stand-in field is an id, Swissgrid code or canton of the committed bus table."""
        # Arrange
        table = grid_bus_table(
            Path(MODULE_DIR) / "grid_data", definitions.DEFAULT_GRID
        )
        buses = pd.read_excel(table)
        real_ids = set(buses["AfemNodeNum"])
        real_codes = set(buses["NodeCode"])
        real_regions = set(buses["CantonCode"])
        sut = gens_table.ZENGARDEN_BUS_INFO

        # Act & Assert
        assert sut["idIntBus"] not in real_ids
        assert sut["SwissgridNodeCode"] not in real_codes
        assert sut["SubRegion"] not in real_regions
        assert 1 in real_ids, "bus id 1 is a real bus"

    def test_a_known_bus_resolves_to_its_grid_bus(self) -> None:
        # Arrange
        bus_info = {self.BUS: {"idIntBus": 42, "SwissgridNodeCode": "SREAL1A", "SubRegion": "ZH"}}

        # Act
        result = gens_table._get_bus_info(self.BUS, bus_info, 2030, "strgrid2017")

        # Assert
        assert result == {"idIntBus": 42, "SwissgridNodeCode": "SREAL1A", "SubRegion": "ZH"}

    def test_an_unknown_bus_raises(self) -> None:
        """A generator attached to no node is refused, not exported without a NodeCode."""
        # Act & Assert
        with pytest.raises(KeyError):
            gens_table._get_bus_info("CH_Absent_220", {}, 2030, "strgrid2017")

    def test_the_national_aggregate_gets_the_stand_in(
        self, tmp_path: Path
    ) -> None:
        """The national aggregate bus gets an identity no real bus has."""
        # Arrange
        sut = gens_table._get_bus_info

        # Act
        result = sut("ZENGARDEN_PV", {}, 2030, "strgrid2017")

        # Assert
        assert result == {
            "idIntBus": None,
            "SwissgridNodeCode": "Aggregated",
            "SubRegion": "CH",
        }

    def test_the_assignment_is_logged(
        self, tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A synthetic identity in an exported model input must be visible."""
        # Arrange
        sut = gens_table._get_bus_info

        # Act
        with caplog.at_level(logging.INFO, logger=gens_table.logger.name):
            sut("ZENGARDEN_PV", {}, 2030, "strgrid2017")

        # Assert
        assert [r.getMessage() for r in caplog.records if r.levelno == logging.INFO] == [
            "ZENGARDEN_PV is no bus of the grid, which is expected for the national "
            "ZenGarden gen; exporting it with node code Aggregated in CH"
        ]

    def test_the_caller_cannot_edit_the_shared_constant(
        self, tmp_path: Path
    ) -> None:
        """It is module-level, so a mutated return would follow every export."""
        # Arrange
        sut = gens_table._get_bus_info

        # Act
        first = sut("ZENGARDEN_PV", {}, 2030, "strgrid2017")
        first["idIntBus"] = 999
        second = sut("ZENGARDEN_PV", {}, 2030, "strgrid2017")

        # Assert
        assert second["idIntBus"] is None
        assert gens_table.ZENGARDEN_BUS_INFO["idIntBus"] is None


def loaded_configuration(
    config_dir: Path, technology: str = "rooftop",
    price_variant: str = "Reference",
) -> SimpleNamespace:
    """The costs and generator defaults read from `config_dir`, as `run` reads them."""
    return SimpleNamespace(
        costs=gens_costs.read_gens_costs(str(config_dir), price_variant),
        gen_defaults=gens_table.read_gen_defaults(
            str(config_dir), technologies.TECHNOLOGIES[technology].key
        ),
    )


class TestEachTechnologyHasItsOwnGeneratorDefaults:
    """The upload deletes and inserts by Technology, so open-field's generators
    written as PV-roof would be taken for rooftop's."""

    def test_open_field_shares_every_other_default_with_rooftop(self) -> None:
        # Act
        rooftop = loaded_configuration(REAL_CONFIGURATION, "rooftop").gen_defaults
        open_field = loaded_configuration(REAL_CONFIGURATION, "openfield").gen_defaults

        # Assert
        assert {k: v for k, v in open_field.items() if k != "Technology"} == {
            k: v for k, v in rooftop.items() if k != "Technology"
        }
        assert open_field["EndYearOffset"] == 9

    def test_alpine_shares_every_other_default_with_open_field(self) -> None:
        # Act
        alpine = loaded_configuration(REAL_CONFIGURATION, "alpine").gen_defaults
        open_field = loaded_configuration(REAL_CONFIGURATION, "openfield").gen_defaults

        # Assert
        assert {k: v for k, v in alpine.items() if k != "Technology"} == {
            k: v for k, v in open_field.items() if k != "Technology"
        }

    @pytest.mark.parametrize(
        ("technology", "installation_class", "expected"),
        [
            ("rooftop", "1-10kW", "PV-roof"),
            ("openfield", "open", "PV-open"),
            ("agri", "T2", "PV-agri-T2"),
            ("agri", "T4", "PV-agri-T4"),
            ("alpine", "alpine", "PV-alpine"),
        ],
    )
    def test_each_generator_is_uploaded_under_its_technologys_subtype(
        self, technology: str, installation_class: str, expected: str
    ) -> None:
        """Agri names its type in the Technology column: the database knows each as its own technology."""
        # Arrange
        loaded = loaded_configuration(REAL_CONFIGURATION, technology)
        row = {"Export_Name": "g", "PV Size Class": installation_class,
               "BusName": "CH_Verbois_220", "Total_Capacity": 1.0}
        info = {"idIntBus": 1, "SwissgridNodeCode": "X", "SubRegion": "GE"}

        # Act
        result = gens_table._get_gen_row(
            row, 1, 1, 2050, info, 0.0, 0.0, loaded.gen_defaults, loaded.costs.lifetime
        )

        # Assert
        assert result["Technology"] == expected

    def test_each_default_is_typed_by_its_type_column(
        self, tmp_path: Path
    ) -> None:
        """int and float are converted, anything else is text, and an empty str cell is ""."""
        # Arrange
        for name in ("pv_financial_parameters.csv", "pv_investment_costs.csv"):
            (tmp_path / name).write_bytes((REAL_CONFIGURATION / name).read_bytes())
        (tmp_path / "pv_generator_defaults.csv").write_text(
            "Parameter,Type,rooftop\n"
            "an_int,int,7\n"
            "a_float,float,2.5\n"
            "a_text,str,RES\n"
            "an_empty,str,\n"
        )

        # Act
        result = loaded_configuration(tmp_path).gen_defaults

        # Assert
        assert result == {"an_int": 7, "a_float": 2.5, "a_text": "RES", "an_empty": ""}
        assert [type(v) for v in result.values()] == [int, float, str, str]

    @pytest.mark.parametrize("parameter_type", ["int", "float"])
    def test_a_blank_number_is_refused(self, tmp_path: Path, parameter_type: str) -> None:
        """It would reach the gens table as an empty cell."""
        # Arrange
        for name in ("pv_financial_parameters.csv", "pv_investment_costs.csv"):
            (tmp_path / name).write_bytes((REAL_CONFIGURATION / name).read_bytes())
        (tmp_path / "pv_generator_defaults.csv").write_text(
            f"Parameter,Type,rooftop\nPmin,{parameter_type},\n"
        )
        message = (
            f"{tmp_path / 'pv_generator_defaults.csv'}: Pmin is blank for 'rooftop', "
            f"but only a str parameter may be blank, not a {parameter_type} one"
        )

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            loaded_configuration(tmp_path)

    def test_every_registered_technology_has_a_column(self) -> None:
        # Act
        columns = pd.read_csv(REAL_CONFIGURATION / "pv_generator_defaults.csv").columns

        # Assert
        assert set(TECHNOLOGIES) <= set(columns)

    def test_a_technology_without_a_column_is_refused(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Rather than given rooftop's Technology, which would upload it as rooftop."""
        # Arrange
        monkeypatch.setitem(
            TECHNOLOGIES, "synthetic",
            dataclasses.replace(TECHNOLOGIES["rooftop"], key="synthetic", aliases=()),
        )
        for name in ("pv_financial_parameters.csv", "pv_investment_costs.csv", "pv_generator_defaults.csv"):
            (tmp_path / name).write_bytes((REAL_CONFIGURATION / name).read_bytes())

        # Act & Assert
        expected = os.path.join(str(tmp_path), "pv_generator_defaults.csv")
        with pytest.raises(ValueError, match=re.escape(
            f"{expected} has no column for the technology 'synthetic'; "
            "it has ['rooftop', 'openfield', 'agri', 'alpine']"
        )):
            loaded_configuration(tmp_path, "synthetic")
