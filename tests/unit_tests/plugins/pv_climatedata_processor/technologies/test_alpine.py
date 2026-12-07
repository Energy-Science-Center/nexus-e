"""Alpine PV, registered at node level from a CH-ALPV300 node file.

The file is one series per node of strgrid2040 in Wh, with each node's
capacity in MWp. It is read as W/Wp on strgrid2017's buses, nodes sharing a
bus combined; each node is one generator, at its own node where the run's
grid has it; its climate series is its own aspect mix, fitted from its file.
"""

import logging
import pickle
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from src.plugins.pv_climatedata_processor import technologies
from src.plugins.pv_climatedata_processor.technologies import alpine, historic_reference_files
from src.plugins.pv_climatedata_processor.technologies.profile import DEFAULT_TECHNOLOGY_INPUTS

ALPINE = technologies.TECHNOLOGIES["alpine"]


# Chavalon is not a strgrid2017 bus: its substation lies in Veytaux's
# bus voronoi, so the two share a bus. Airolo has no capacity.
NODES = ["CH_Chavalon_220", "CH_Verbois_220", "CH_Veytaux_220", "CH_Airolo_220"]
CAPACITY_MWP = [3.0, 2.0, 1.0, 0.0]
WH_PER_WP = [0.5, 0.25, 0.8, 0.0]  # every hour
HOURS = pd.date_range("2016-01-01", periods=48, freq="h")


def write_alpine(
    path: Path,
    energy_wh: np.ndarray = None,
    nodes: list = NODES,
    capacity_mwp: list = CAPACITY_MWP,
    energy_units: str = "Wh",
    tilt=60,
) -> Path:
    """A node file shaped as the delivered one: (time, node_id) in Wh."""
    if energy_wh is None:
        energy_wh = np.outer(
            np.ones(len(HOURS)),
            np.array(capacity_mwp) * 1e6 * np.array(WH_PER_WP),
        )
    attrs = {} if tilt is None else {"panel_tilt_deg": tilt}
    xr.Dataset(
        {
            "energy_yield": (("time", "node_id"), energy_wh, {"units": energy_units}),
            "installed_capacity_mwp": (("node_id",), capacity_mwp, {"units": "MWp"}),
            "geometry": (("node_id",), ["POLYGON EMPTY"] * len(nodes)),
        },
        coords={"time": HOURS[: len(energy_wh)], "node_id": nodes},
        attrs=attrs,
    ).to_netcdf(path)
    return path


class TestItsFileIsCheckedAsDelivered:
    def test_a_node_file_meets_the_contract(self, tmp_path: Path) -> None:
        # Arrange
        path = write_alpine(tmp_path / "s5_node.nc")

        # Act & Assert: raises if not
        historic_reference_files.check_historic_reference_contract(str(path), ALPINE)

    @pytest.mark.parametrize(
        ("stated", "disagreement"),
        [
            # Wh over MWp is what makes Wh/Wp; kWh would be read 1000 times low.
            ({"energy_units": "kWh"}, "{'energy_yield.units': ('kWh', 'Wh')}"),
            # The climate side reads the projection's 60-degree series.
            ({"tilt": 45}, "{'panel_tilt_deg': (45, 60)}"),
        ],
    )
    def test_a_file_stating_otherwise_is_refused(
        self, tmp_path: Path, stated: dict, disagreement: str
    ) -> None:
        # Arrange
        path = write_alpine(tmp_path / "r.nc", **stated)

        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape(
                f"{path}: the alpine file describes itself otherwise, as "
                f"{{what: (stated, assumed)}}: {disagreement}"
            ),
        ):
            historic_reference_files.check_historic_reference_contract(str(path), ALPINE)

    def test_a_file_stating_no_tilt_is_read_at_60_and_says_so(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Arrange
        path = write_alpine(tmp_path / "r.nc", tilt=None)

        # Act
        with caplog.at_level(logging.INFO, logger=alpine.logger.name):
            historic_reference_files.check_historic_reference_contract(str(path), ALPINE)

        # Assert
        assert "states no tilt; reading it as 60" in caplog.text


class TestItsNodesAreReadAtStrgrid2017Buses:
    def test_a_node_of_a_buss_name_is_that_bus(self) -> None:
        # Act
        result = alpine._calculate_alpine_buses(["CH_Veytaux_220", "CH_Airolo_220"], DEFAULT_TECHNOLOGY_INPUTS)

        # Assert
        assert result == {"CH_Veytaux_220": "CH_Veytaux_220", "CH_Airolo_220": "CH_Airolo_220"}

    def test_a_new_node_is_read_at_the_bus_whose_bus_voronoi_holds_it(self) -> None:
        # Act
        result = alpine._calculate_alpine_buses(
            ["CH_Chavalon_220", "CH_Pallazuit_220", "CH_Rotondo_220"],
            DEFAULT_TECHNOLOGY_INPUTS,
        )

        # Assert
        assert result == {
            "CH_Chavalon_220": "CH_Veytaux_220",
            "CH_Pallazuit_220": "CH_Fionnay_FFM_220",
            "CH_Rotondo_220": "CH_AllAcqua_220",
        }

    def test_the_files_are_read_once_however_often_it_is_asked(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Step 03 opens the reference once per scenario-year."""
        # Arrange
        reads = []
        read_file = alpine.gpd.read_file
        monkeypatch.setattr(
            alpine.gpd, "read_file", lambda *a, **k: reads.append(a) or read_file(*a, **k)
        )
        alpine._calculate_alpine_buses_cached.cache_clear()
        nodes = ["CH_Chavalon_220", "CH_Veytaux_220"]

        # Act
        first = alpine._calculate_alpine_buses(nodes, DEFAULT_TECHNOLOGY_INPUTS)
        second = alpine._calculate_alpine_buses(nodes, DEFAULT_TECHNOLOGY_INPUTS)

        # Assert: the shapefile and the strgrid2040 bus voronois, once each
        assert first == second
        assert len(reads) == 2

    def test_a_node_nothing_places_is_refused(self) -> None:
        """Dropped, it would take its capacity with it."""
        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape("1 alpine nodes lie in no strgrid2017 bus voronoi: ['CH_Nowhere_220']"),
        ):
            alpine._calculate_alpine_buses(["CH_Veytaux_220", "CH_Nowhere_220"], DEFAULT_TECHNOLOGY_INPUTS)


class TestItIsReadAsWattsPerWattPeakOnBuses:
    @pytest.fixture
    def read(self, tmp_path: Path) -> xr.Dataset:
        return ALPINE.read_historic_reference(str(write_alpine(tmp_path / "s5_node.nc")))

    def test_one_unit_per_bus_in_the_order_of_its_first_node(self, read: xr.Dataset) -> None:
        # Act
        result = ALPINE.get_unit_buses(read)

        # Assert: Chavalon comes first and sits on Veytaux; Airolo has nothing
        assert result == {0: "CH_Veytaux_220", 1: "CH_Verbois_220"}

    def test_nodes_on_one_bus_are_combined(self, read: xr.Dataset) -> None:
        """Capacity and energy summed, the specific series recomputed:
        (3 MWp at 0.5 + 1 MWp at 0.8) / 4 MWp = 0.575 Wh/Wp."""
        # Assert: on the file the read fixture opened
        assert read["Wp"].values.ravel().tolist() == [4e6, 2e6]
        assert read["specificPower"].isel(azimuth=0, tilt=0).values[:, 0].tolist() == [
            pytest.approx(0.575), pytest.approx(0.25),
        ]

    def test_it_has_the_shape_every_step_reads(self, read: xr.Dataset) -> None:
        # Assert: on the file the read fixture opened
        assert read["Wp"].dims == ("unit", "azimuth", "tilt")
        assert read["specificPower"].dims == ("unit", "time", "azimuth", "tilt")
        assert read["azimuth"].values.tolist() == [180]
        assert read["tilt"].values.tolist() == [60]

    def test_each_node_keeps_its_own_series(self, read: xr.Dataset) -> None:
        # Assert: on the file the read fixture opened
        assert read["node"].values.tolist() == NODES[:3]
        assert read["node_bus"].values.tolist() == ["CH_Veytaux_220", "CH_Verbois_220", "CH_Veytaux_220"]
        assert read["node_specificPower"].values[0].tolist() == [
            pytest.approx(0.5), pytest.approx(0.25), pytest.approx(0.8),
        ]
        assert read["node_Wp"].values.tolist() == [3e6, 2e6, 1e6]

    def test_it_calibrates_on_each_buss_yield_once(self, read: xr.Dataset) -> None:
        # Act
        result = ALPINE.get_annual_yield(read)

        # Assert
        assert result == pytest.approx((0.575 + 0.25) * 48 / 2)


class TestEachNodeIsOneGenerator:
    def test_one_row_per_node_with_capacity_in_file_order(self, tmp_path: Path) -> None:
        # Arrange
        reference = write_alpine(tmp_path / "s7_node.nc")

        # Act: the input folder is not read
        result = ALPINE.read_installations("/nowhere", str(reference))

        # Assert
        assert result.to_dict("list") == {
            "GenName": [
                "CH_RES_AlpinePV_S7_CH_Chavalon_220",
                "CH_RES_AlpinePV_S7_CH_Verbois_220",
                "CH_RES_AlpinePV_S7_CH_Veytaux_220",
            ],
            "BusName": ["CH_Veytaux_220", "CH_Verbois_220", "CH_Veytaux_220"],
            "Node": ["CH_Chavalon_220", "CH_Verbois_220", "CH_Veytaux_220"],
            "Azimuth": [180, 180, 180],
            "Tilt": [60, 60, 60],
            "PV Size Class": ["alpine", "alpine", "alpine"],
            "P_built": [3.0, 2.0, 1.0],  # MW
        }


def aspect_series(hours: int, seed: int) -> np.ndarray:
    """Five positive series, (hour, aspect), as the rooftop historic reference's are."""
    return np.random.default_rng(seed).uniform(0.1, 1.0, (hours, 5))


class TestItsAspectMixIsReadFromItsOwnSeries:
    MIX_CHAVALON = np.array([0.1, 0.0, 0.6, 0.2, 0.3])
    MIX_VEYTAUX = np.array([0.0, 0.5, 0.5, 0.0, 0.1])
    MIX_VERBOIS = np.array([0.2, 0.2, 0.2, 0.2, 0.2])

    @pytest.fixture
    def aspects(self, monkeypatch: pytest.MonkeyPatch) -> dict:
        series = {
            "CH_Veytaux_220": aspect_series(48, 1),
            "CH_Verbois_220": aspect_series(48, 2),
        }
        monkeypatch.setattr(
            alpine, "_read_rooftop_aspect_series", lambda time, rooftop_historic_reference: series
        )
        return series

    def reference(
        self, tmp_path: Path, aspects: dict, mix_verbois: np.ndarray = MIX_VERBOIS
    ) -> xr.Dataset:
        """Each node's series an exact mix of its bus's aspects."""
        wh_per_wp = np.stack([
            aspects["CH_Veytaux_220"] @ self.MIX_CHAVALON,
            aspects["CH_Verbois_220"] @ mix_verbois,
            aspects["CH_Veytaux_220"] @ self.MIX_VEYTAUX,
            np.zeros(48),
        ], axis=1)
        energy = wh_per_wp * np.array(CAPACITY_MWP) * 1e6
        return ALPINE.read_historic_reference(str(write_alpine(tmp_path / "s5_node.nc", energy)))

    def test_an_exact_mix_is_recovered(self) -> None:
        # Arrange
        aspects = aspect_series(200, 3)
        weights = np.array([0.1, 0.0, 0.6, 0.2, 0.3])

        # Act
        result, r2 = alpine._fit_aspect_mix(aspects @ weights, aspects)

        # Assert
        assert result == pytest.approx(weights, abs=1e-9)
        assert r2 == pytest.approx(1.0)

    def test_a_buss_mix_is_its_nodes_capacity_weighted(self, tmp_path: Path, aspects: dict) -> None:
        """Veytaux carries Chavalon at 3 MWp and itself at 1 MWp."""
        # Arrange
        reference = self.reference(tmp_path, aspects)

        # Act
        weights_of = ALPINE.get_climate_weights(reference)
        result = weights_of(alpine.ALPINE_COLUMN, "CH_Veytaux_220")

        # Assert
        expected = (3 * self.MIX_CHAVALON + 1 * self.MIX_VEYTAUX) / 4
        assert result == {
            label: pytest.approx(weight)
            for label, weight in zip(
                ["tilt-60_E", "tilt-60_SE", "tilt-60_S", "tilt-60_SW", "tilt-60_W"], expected
            )
        }

    def test_an_aspect_with_no_weight_is_not_named(self, tmp_path: Path, aspects: dict) -> None:
        """Step 02 keeps every variable the weights name."""
        # Arrange: Verbois's node is south alone
        reference = self.reference(
            tmp_path, aspects, mix_verbois=np.array([0.0, 0.0, 1.0, 0.0, 0.0])
        )

        # Act
        weights_of = ALPINE.get_climate_weights(reference)

        # Assert
        assert weights_of(alpine.ALPINE_COLUMN, "CH_Verbois_220") == {"tilt-60_S": pytest.approx(1.0)}

    def test_each_node_is_logged_with_its_fit_and_winter_share(
        self, tmp_path: Path, aspects: dict, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Arrange
        reference = self.reference(tmp_path, aspects)

        # Act
        with caplog.at_level(logging.INFO, logger=alpine.logger.name):
            ALPINE.get_climate_weights(reference)

        # Assert: the file's hours are all January
        assert (
            "Alpine CH_Chavalon_220 at CH_Veytaux_220, aspects from CH_Veytaux_220: "
            "E 8% SE 0% S 50% SW 17% W 25%, level 1.20; R2 1.000; "
            "winter share 100.0 % in the file, 100.0 % in the fit on the rooftop series"
        ) in caplog.text
        assert "Alpine aspect mixes for 3 nodes: R2 median 1.000, min 1.000" in caplog.text

    def test_a_bus_without_the_aspects_borrows_the_nearest_buss(
        self, tmp_path: Path, aspects: dict, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Arrange: Veytaux's own aspects are missing; Verbois's are all there are
        reference = self.reference(tmp_path, aspects)
        del aspects["CH_Veytaux_220"]

        # Act
        with caplog.at_level(logging.INFO, logger=alpine.logger.name):
            ALPINE.get_climate_weights(reference)

        # Assert
        assert "Alpine CH_Chavalon_220 at CH_Veytaux_220, aspects from CH_Verbois_220 (" in caplog.text

    def test_a_column_other_than_its_one_is_refused(self, tmp_path: Path, aspects: dict) -> None:
        # Arrange
        weights_of = ALPINE.get_climate_weights(self.reference(tmp_path, aspects))

        # Act & Assert
        with pytest.raises(
            ValueError, match=re.escape("alpine has one column, 'tilt-60_S'; got 'tilt-60_E'")
        ):
            weights_of("tilt-60_E", "CH_Veytaux_220")

    def test_a_bus_no_node_is_read_at_is_refused(self, tmp_path: Path, aspects: dict) -> None:
        # Arrange
        weights_of = ALPINE.get_climate_weights(self.reference(tmp_path, aspects))

        # Act & Assert
        with pytest.raises(
            ValueError, match=re.escape("no alpine node's climate is read at CH_Aathal_220")
        ):
            weights_of(alpine.ALPINE_COLUMN, "CH_Aathal_220")

    def test_the_weights_cross_into_step_03s_workers(self, tmp_path: Path, aspects: dict) -> None:
        # Arrange
        weights_of = ALPINE.get_climate_weights(self.reference(tmp_path, aspects))

        # Act
        result = pickle.loads(pickle.dumps(weights_of))

        # Assert
        assert result == weights_of

    def test_hours_that_are_not_the_rooftop_references_are_refused(
        self, tmp_path: Path
    ) -> None:
        """A shift of one hour would read as a turn east or west."""
        # Arrange
        rooftop_reference = tmp_path / "rooftop.nc"
        xr.Dataset(coords={"time": HOURS + pd.Timedelta(hours=1)}).to_netcdf(rooftop_reference)

        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape(
                "the alpine file's hours are not the rooftop historic reference's; its "
                "aspect mix cannot be read against them"
            ),
        ):
            alpine._read_rooftop_aspect_series(HOURS.values, str(rooftop_reference))
