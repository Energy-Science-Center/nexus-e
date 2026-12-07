from pathlib import Path

import geopandas as gpd
import pandas as pd
import pytest
from shapely.geometry import Point, box

from src.plugins.wind_processing.tools import step10_wind_capacity_potential
from src.plugins.wind_processing.tools.step10_wind_capacity_potential import (
    write_capacity_potential,
)

ANY_CRS = "EPSG:2056"
ANY_CAPACITIES_MW = [2.0, 5.5]


@pytest.fixture
def input_paths(tmp_path: Path) -> tuple[Path, Path, Path]:
    """Write two turbines in one municipality of one canton.

    Returns (GeoJSON folder, cantons file, municipalities file).
    """
    geojson_folder = tmp_path / "geojson"
    geojson_folder.mkdir()
    turbines = gpd.GeoDataFrame(
        {"cf_placement": [0.25, 0.26], "capacity_mw": ANY_CAPACITIES_MW,
         "municipality": ["any_municipality"] * 2},
        geometry=[Point(1, 1), Point(2, 2)],
        crs=ANY_CRS,
    )
    turbines.to_file(geojson_folder / "turbine_placement_any_mask.geojson", driver="GeoJSON")
    cantons_path = tmp_path / "cantons.geojson"
    gpd.GeoDataFrame({"NAME": ["any_canton"]}, geometry=[box(0, 0, 10, 10)], crs=ANY_CRS).to_file(
        cantons_path, driver="GeoJSON"
    )
    municipalities_path = tmp_path / "municipalities.geojson"
    gpd.GeoDataFrame(
        {"NAME": ["any_municipality"]}, geometry=[box(0, 0, 5, 5)], crs=ANY_CRS
    ).to_file(municipalities_path, driver="GeoJSON")
    return geojson_folder, cantons_path, municipalities_path


class TestProcess:

    def test_potential_is_the_sum_of_the_turbine_capacities(
        self, tmp_path: Path, input_paths: tuple[Path, Path, Path]
    ):
        # Arrange
        geojson_folder, cantons_path, municipalities_path = input_paths

        # Act
        csv_path = write_capacity_potential(
            str(geojson_folder), str(cantons_path), str(municipalities_path), str(tmp_path / "out")
        )

        # Assert
        potential = pd.read_csv(csv_path, encoding="utf-8-sig")
        assert potential["turbine_count"].sum() == 2
        assert potential["potential_mw"].sum() == pytest.approx(sum(ANY_CAPACITIES_MW))

    @pytest.mark.parametrize("missing_column", ["cf_placement", "capacity_mw"])
    def test_missing_column_raises(
        self, tmp_path: Path, input_paths: tuple[Path, Path, Path], missing_column: str
    ):
        # Arrange
        geojson_folder, cantons_path, municipalities_path = input_paths
        geojson_path = geojson_folder / "turbine_placement_any_mask.geojson"
        turbines = gpd.read_file(geojson_path).drop(columns=[missing_column])
        turbines.to_file(geojson_path, driver="GeoJSON")

        # Act & Assert
        with pytest.raises(ValueError, match=missing_column):
            write_capacity_potential(
                str(geojson_folder), str(cantons_path), str(municipalities_path), str(tmp_path / "out")
            )


class TestMain:

    def test_folders_of_the_config_are_passed_on(self, tmp_path: Path, monkeypatch):
        # Arrange
        config = {
            "paths": {
                "geojson_dir": "any_geojson", "cantons_path": "any_cantons.shp",
                "municipalities_path": "any_municipalities.shp", "output_dir": "any_out",
            },
            "processing": {"log_level": "INFO"},
        }
        calls: list = []
        monkeypatch.setattr(
            step10_wind_capacity_potential, "write_capacity_potential",
            lambda **kwargs: calls.append(kwargs),
        )

        # Act
        step10_wind_capacity_potential.main(config)

        # Assert
        assert calls == [{
            "geojson_folder": "any_geojson", "cantons_path": "any_cantons.shp",
            "municipalities_path": "any_municipalities.shp", "capacity_potential_dir": "any_out",
        }]
