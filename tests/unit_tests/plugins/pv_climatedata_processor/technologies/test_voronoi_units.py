"""Tests for units identified by their node id in a Voronoi substation shapefile.

Open-field's and agri's historic reference files identify their units so.
"""

import dataclasses
import re
from pathlib import Path

import geopandas as gpd
import pytest
import xarray as xr
from shapely.geometry import Point

from src.plugins.pv_climatedata_processor import technologies
from src.plugins.pv_climatedata_processor.technologies import voronoi_units
from src.plugins.pv_climatedata_processor.technologies.profile import DEFAULT_TECHNOLOGY_INPUTS


def units(*unit_ids: int) -> xr.Dataset:
    """A reference reduced to what is read here: its `unit` coordinate."""
    return xr.Dataset(coords={"unit": list(unit_ids)})


def write_grid(path: Path, ids: list[int], buses: list[str]) -> Path:
    """A substation shapefile giving each bus its node id."""
    gpd.GeoDataFrame(
        {"# idIntBus": ids, "BusName": buses},
        geometry=[Point(i, i) for i in range(len(ids))],
    ).to_file(path)
    return path


class TestUnitsByVoronoiId:
    def test_each_unit_id_names_its_node(self) -> None:
        """Keyed by position, as the steps select a unit with `isel`."""
        # Arrange: ids that are not their positions; 153 is larger than the
        # committed grid's 135 nodes, so the ids are not positions there either
        ds = units(5, 4, 153)

        # Act
        result = voronoi_units.calculate_units_by_voronoi_id(ds, DEFAULT_TECHNOLOGY_INPUTS)

        # Assert
        assert result == {0: "CH_Foretaille_220", 1: "CH_Verbois_220", 2: "CH_Mendrisio_150"}

    def test_an_id_the_grid_does_not_have_is_refused(self) -> None:
        """Every unit carries capacity: leaving one out builds it nowhere."""
        # Arrange
        ds = units(4, 99999)

        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape("1 unit ids are not buses of Voronoi_2050_revised_clipped.shp: [99999]"),
        ):
            voronoi_units.calculate_units_by_voronoi_id(ds, DEFAULT_TECHNOLOGY_INPUTS)

    def test_a_shapefile_giving_two_buses_one_id_is_refused(self, tmp_path: Path) -> None:
        # Arrange
        shapefile = write_grid(tmp_path / "grid.shp", [7, 7], ["CH_A_220", "CH_B_220"])
        inputs = dataclasses.replace(DEFAULT_TECHNOLOGY_INPUTS, substation_shapefile=shapefile)

        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape(
                f"{shapefile} gives several buses the ids [7]; a unit would sit on "
                "whichever came last"
            ),
        ):
            voronoi_units.calculate_units_by_voronoi_id(units(7), inputs)

    @pytest.mark.parametrize("key", ["openfield", "agri"])
    def test_a_technology_reads_its_units_from_the_configured_shapefile(
        self, tmp_path: Path, key: str
    ) -> None:
        # Arrange: node 4 is CH_Verbois_220 in the committed shapefile
        shapefile = write_grid(tmp_path / "substations.shp", [4], ["CH_Elsewhere_220"])
        sut = technologies.TECHNOLOGIES[key].bind_inputs(
            dataclasses.replace(DEFAULT_TECHNOLOGY_INPUTS, substation_shapefile=shapefile)
        )

        # Act
        result = sut.get_unit_buses(units(4))

        # Assert
        assert result == {0: "CH_Elsewhere_220"}
