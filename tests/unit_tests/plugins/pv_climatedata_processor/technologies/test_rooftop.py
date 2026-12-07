"""Tests for rooftop's units and climate weights."""

import logging
import pickle
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from src.plugins.pv_climatedata_processor.technologies import rooftop


class TestRooftopUnitsAreResolvedFromTheirNames:
    def test_each_unit_maps_to_the_bus_in_its_name(self) -> None:
        # Arrange
        names = np.array(
            [
                [[["CH_RES_PV_CH_Aathal_220_0_0_1-10kW"]]],
                [[["CH_RES_PV_CH_Gondo_220_0_180_1-10kW"]]],
            ]
        )
        ds = xr.Dataset({"name": (("unit", "azimuth", "tilt", "size_class"), names)})

        # Act
        result = rooftop.get_units_by_generator_name(ds)

        # Assert
        assert result == {0: "CH_Aathal_220", 1: "CH_Gondo_220"}

    def test_a_unit_axis_in_any_position_is_read_the_same(self) -> None:
        """The first entry of whatever `name` is indexed by, unit first or not."""
        # Arrange: unit is the second axis, behind two azimuths
        aathal, gondo = "CH_RES_PV_CH_Aathal_220_45_{}_x", "CH_RES_PV_CH_Gondo_220_45_{}_x"
        names = np.array(
            [
                [[aathal.format(90)], [gondo.format(90)]],
                [[aathal.format(270)], [gondo.format(270)]],
            ]
        )
        ds = xr.Dataset({"name": (("azimuth", "unit", "tilt"), names)})

        # Act
        result = rooftop.get_units_by_generator_name(ds)

        # Assert
        assert result == {0: "CH_Aathal_220", 1: "CH_Gondo_220"}


class TestRooftopsClimateWeights:
    @pytest.mark.parametrize(
        ("column", "expected"),
        [
            ("tilt-0_S", {"tilt-3_S": 1.0}),      # a flat roof: the nearest climate tilt
            ("tilt-35_SW", {"tilt-35_SW": 1.0}),  # everything else: its own variable
        ],
    )
    def test_one_variable_at_weight_one_at_any_bus(self, column: str, expected: dict) -> None:
        # Arrange: the weights depend on the column alone, not on the reference
        weights_of = rooftop.ROOFTOP.get_climate_weights(None)

        # Act
        result = weights_of(column, "any_bus")

        # Assert
        assert result == expected


class TestUnitsWithoutARooftopNameAreSkippedAndCounted:
    @pytest.mark.parametrize("name", ["CH_RES_PV_short", "SOMETHING_ELSE_entirely"])
    def test_the_unit_is_left_out_with_a_warning(
        self, name: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Too few parts, or not rooftop's prefix: no bus is named, so the unit is
        left out rather than keyed on an empty bus name, and that is logged."""
        # Arrange
        names = np.array([[[[name]]]])
        ds = xr.Dataset({"name": (("unit", "azimuth", "tilt", "size_class"), names)})

        # Act
        with caplog.at_level(logging.WARNING, logger=rooftop.logger.name):
            result = rooftop.get_units_by_generator_name(ds)

        # Assert
        assert result == {}
        assert caplog.messages == [
            "1 of 1 units carry no parseable CH_RES_PV_ name and were skipped"
        ]


class TestRooftopsClimateWeightsReachAPoolWorker:
    def test_the_weights_survive_pickling(self) -> None:
        """A pool worker receives the weights the parent pickles."""
        # Arrange
        weights_of = rooftop.ROOFTOP.get_climate_weights(None)

        # Act
        result = pickle.loads(pickle.dumps(weights_of))

        # Assert
        assert result("tilt-0_S", "Bus") == {"tilt-3_S": 1.0}


class TestRooftopInstallationsFromNewUnits:
    """Rooftop's installations are the PV-roof rows of NewUnits.xlsx."""

    ROOF = "CH_RES_PV_Test_Bus_220_35_180_1-10kW"

    def test_only_rooftop_rows_are_read(self, tmp_path: Path) -> None:
        """A NewUnits.xlsx can list other technologies; they are not rooftop's."""
        # Arrange
        pd.DataFrame(
            [
                {"GenName": self.ROOF, "Technology": "PV-roof", "Pmax": 2.0},
                {"GenName": "CH_RES_PV_Test_Bus_220_90_90_T2", "Technology": "PV-agri", "Pmax": 5.0},
            ]
        ).to_excel(tmp_path / "NewUnits.xlsx", index=False)

        # Act
        result = rooftop.ROOFTOP.read_installations(str(tmp_path), "not read by rooftop")

        # Assert
        assert result["GenName"].tolist() == [self.ROOF]
        assert result["P_built"].tolist() == [2.0]
        assert result[["BusName", "PV Size Class", "Azimuth", "Tilt"]].iloc[0].tolist() == [
            "Test_Bus_220", "1-10kW", "180", "35",
        ]

    def test_a_name_it_cannot_parse_stops_the_load(self, tmp_path: Path) -> None:
        """Built capacity skipped here would leave the export short without a word."""
        # Arrange
        pd.DataFrame(
            [
                {"GenName": self.ROOF, "Technology": "PV-roof", "Pmax": 2.0},
                {"GenName": "CH_RES_PV_short", "Technology": "PV-roof", "Pmax": 1.0},
            ]
        ).to_excel(tmp_path / "NewUnits.xlsx", index=False)
        message = (
            "1 of 2 generator names could not be parsed: generator name "
            "'CH_RES_PV_short' has 1 fields after 'CH_RES_PV_', expected at least 4 "
            "(BusName_Tilt_Azimuth_PV Size Class)"
        )

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            rooftop.ROOFTOP.read_installations(str(tmp_path), "not read by rooftop")

    def test_an_empty_name_cell_stops_the_load_naming_its_row(self, tmp_path: Path) -> None:
        """An empty cell reads as NaN; refused where the workbook is read."""
        # Arrange
        workbook = tmp_path / "NewUnits.xlsx"
        pd.DataFrame(
            [
                {"GenName": self.ROOF, "Technology": "PV-roof", "Pmax": 2.0},
                {"GenName": None, "Technology": "PV-roof", "Pmax": 1.0},
            ]
        ).to_excel(workbook, index=False)
        message = f"1 PV-roof rows of {workbook} have no GenName, first Excel rows: [3]"

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            rooftop.ROOFTOP.read_installations(str(tmp_path), "not read by rooftop")

    def test_a_missing_input_workbook_raises(self, tmp_path: Path) -> None:
        """Without NewUnits.xlsx the load fails, rather than reusing an earlier run's groups."""
        # Act & Assert
        with pytest.raises(FileNotFoundError):
            rooftop.ROOFTOP.read_installations(str(tmp_path), "not read by rooftop")

    @pytest.mark.parametrize(
        ("column", "remaining"),
        [("Technology", ["GenName", "Pmax"]), ("Pmax", ["GenName", "Technology"])],
    )
    def test_a_workbook_without_a_read_column_is_refused(
        self, tmp_path: Path, column: str, remaining: list[str]
    ) -> None:
        """Guessed from the names instead, other PV types would pass as rooftop."""
        # Arrange
        workbook = tmp_path / "NewUnits.xlsx"
        unit = {"GenName": self.ROOF, "Technology": "PV-roof", "Pmax": 2.0}
        del unit[column]
        pd.DataFrame([unit]).to_excel(workbook, index=False)
        message = f"{workbook} has no ['{column}'] column; it has {remaining}"

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            rooftop.ROOFTOP.read_installations(str(tmp_path), "not read by rooftop")
