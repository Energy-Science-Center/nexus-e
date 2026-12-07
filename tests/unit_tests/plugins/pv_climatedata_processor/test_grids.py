"""Tests for where a strgrid2017 bus attaches on a run's grid."""

import logging
import re
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pytest

from src.plugins.pv_climatedata_processor import paths
from src.plugins.pv_climatedata_processor import grids


# strgrid2017's substations, whose bus voronois place a bus on another grid.
SUBSTATIONS = paths.DEFAULT_SUBSTATION_SHAPEFILE


class TestABusAttachesToAGridsBus:
    """By name, then the grid's alias table, then its substation's bus voronoi."""

    GRIDS = paths.DEFAULT_GRID_DATA_DIR

    def test_on_strgrid2017_every_bus_is_its_own_bus(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Arrange
        buses = list(gpd.read_file(SUBSTATIONS, ignore_geometry=True)["BusName"])

        # Act
        with caplog.at_level(logging.WARNING, logger=grids.logger.name):
            result = grids.attach_input_buses(buses, self.GRIDS, "strgrid2017", SUBSTATIONS)

        # Assert
        assert result == {bus: bus for bus in buses}
        assert "attaches to" not in caplog.text

    @pytest.mark.parametrize(
        ("bus", "grid_bus", "rule"),
        [
            ("CH_Aathal_220", "CH_Aathal_220", None),
            ("CH_Goesgen_220", "CH_Goesgen_220", None),  # its name, though its point lies in Goesgen_New
            ("CH_Rehag_YA_220", "CH_Montlingen_220", "the alias table"),  # its point lies in Ruethi_A
            ("CH_Ulrichen_380", "CH_Grimsel_220", "its substation's bus voronoi"),  # alias names no 2040 bus
            ("CH_Samstagern_220", "CH_Altgass_220", "its substation's bus voronoi"),
        ],
    )
    def test_on_strgrid2040_by_name_then_alias_then_bus_voronoi(
        self, caplog: pytest.LogCaptureFixture, bus: str, grid_bus: str, rule
    ) -> None:
        # Act
        with caplog.at_level(logging.WARNING, logger=grids.logger.name):
            result = grids.attach_input_buses([bus], self.GRIDS, "strgrid2040", SUBSTATIONS)

        # Assert
        assert result == {bus: grid_bus}
        if rule is None:
            assert "attaches to" not in caplog.text
        else:
            assert f"{bus} attaches to strgrid2040's bus {grid_bus}, by {rule}" in caplog.text

    def test_every_bus_of_the_references_finds_a_strgrid2040_bus(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Every strgrid2017 bus attaches to a strgrid2040 bus: 121 by name, 5 by alias, 9 by bus voronoi."""
        # Arrange
        buses = list(gpd.read_file(SUBSTATIONS, ignore_geometry=True)["BusName"])

        # Act
        with caplog.at_level(logging.WARNING, logger=grids.logger.name):
            result = grids.attach_input_buses(buses, self.GRIDS, "strgrid2040", SUBSTATIONS)

        # Assert
        assert len(result) == 135
        assert sum(bus == grid_bus for bus, grid_bus in result.items()) == 121
        assert caplog.text.count(", by the alias table") == 5
        assert caplog.text.count(", by its substation's bus voronoi") == 9
        assert {b for b, n in result.items() if n == "CH_Grimsel_220"} == {
            "CH_Grimsel_220", "CH_Ulrichen_380", "CH_Ulrichen_A_220", "CH_Ulrichen_B_220",
        }

    @pytest.mark.parametrize(
        "aliases", [None, {"CH_B_220": "CH_Gone_220"}], ids=["no_alias_table", "alias_to_a_missing_node"]
    )
    def test_a_bus_nothing_places_is_refused(self, tmp_path: Path, aliases: dict | None) -> None:
        """A bus that matches no bus name, no usable alias and no bus voronoi is refused."""
        # Arrange: the grid has no bus voronois; the alias, when given, names a bus the grid lacks.
        (tmp_path / "grid").mkdir()
        pd.DataFrame({"NodeId": ["CH_A_220"]}).to_excel(
            tmp_path / "grid" / "nodeCodes_grid.xlsx", index=False
        )
        if aliases is not None:
            pd.DataFrame({"bus_name": list(aliases), "node_id": list(aliases.values())}).to_csv(
                tmp_path / "grid" / paths.GRID_ALIASES_FILE, index=False
            )

        # Act & Assert
        with pytest.raises(
            ValueError, match=re.escape("1 buses attach to no bus of grid: ['CH_B_220']")
        ):
            grids.attach_input_buses(["CH_A_220", "CH_B_220"], tmp_path, "grid", SUBSTATIONS)
