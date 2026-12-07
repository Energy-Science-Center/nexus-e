"""Tests for `profiles_table.py`: the profiles table."""

import logging
import os
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from src.plugins.pv_climatedata_processor import (
    gens_aggregation,
    profiles_table,
)
from .conftest import (
    PROFILE_DEFAULTS,
    REAL_CONFIGURATION,
    InstallationsFromNames,
    profile_context,
    profile_dir,
    write_profile,
)


class TestAggregateCapacityCoverage:
    """An aggregate must not be exported at full capacity on partial profiles."""

    BUS = "Test_Bus_220_1-10kW"
    SOUTH = "CH_RES_PV_Test_Bus_220_35_180_1-10kW"
    EAST = "CH_RES_PV_Test_Bus_220_35_90_1-10kW"

    def aggregate(self, capacities: list) -> pd.DataFrame:
        return pd.DataFrame(
            [
                {
                    "BusName_PV Size Class": self.BUS,
                    "Export_Name": f"CH_RES_PV_{self.BUS}",
                    "BusName": "Test_Bus_220",
                    "PV Size Class": "1-10kW",
                    "GenNames": [self.SOUTH, self.EAST],
                    "Capacity_List": capacities,
                    "Total_Capacity": float(sum(capacities)),
                }
            ]
        )

    def test_a_group_missing_a_members_column_is_rejected(
        self, tmp_path: Path
    ) -> None:
        """2 MW south and 3 MW east, with only the south profile present.

        Published, the group would declare 5 MW in the generator table and
        carry only the 2 MW south contribution in the profile.
        """
        # Arrange
        write_profile(profile_dir(tmp_path), {"tilt-35_S": 1.0})
        ctx = profile_context(tmp_path)

        # Act & Assert
        with pytest.raises(ValueError):
            profiles_table.write_profiles_table(
                ctx, gens_aggregation.Gens(self.aggregate([2.0, 3.0]), InstallationsFromNames()), PROFILE_DEFAULTS,
            )

    def test_a_complete_group_is_exported(
        self, tmp_path: Path
    ) -> None:
        """Both members present: 1.0 x 2 MW + 2.0 x 3 MW = 8.0 every hour."""
        # Arrange
        write_profile(profile_dir(tmp_path), {"tilt-35_S": 1.0, "tilt-35_E": 2.0})
        ctx = profile_context(tmp_path)

        # Act
        profiles_table.write_profiles_table(
            ctx, gens_aggregation.Gens(self.aggregate([2.0, 3.0]), InstallationsFromNames()), PROFILE_DEFAULTS,
        )

        # Assert
        written = pd.read_csv(
            Path(ctx.output_dir) / "NexusInput_profiles_newPV_mv.csv"
        )
        assert len(written) == 1
        assert written["SUM"].iloc[0] == pytest.approx(8.0 * 8760)

    def test_mismatched_member_lists_are_rejected(
        self, tmp_path: Path
    ) -> None:
        """Two names and one capacity are refused, not padded with 1.0."""
        # Arrange
        write_profile(profile_dir(tmp_path), {"tilt-35_S": 1.0, "tilt-35_E": 2.0})
        ctx = profile_context(tmp_path)

        # Act & Assert
        with pytest.raises(ValueError):
            profiles_table.write_profiles_table(
                ctx, gens_aggregation.Gens(self.aggregate([2.0]), InstallationsFromNames()), PROFILE_DEFAULTS,
            )


class TestOneRejectedGroupDoesNotEndTheExport:
    """A rejected group is counted, and the groups behind it are still built.

    `_calculate_gen_hourly_energy` raises to reject a group whose members cannot be
    assembled; `write_profiles_table` catches it per group, so one broken group and every
    broken group are told apart in the message.
    """

    # Why the bad group of `_two_groups` (missing east column) is rejected.
    BAD_GROUP = (
        "Bad_Bus_220_1-10kW for 2030: profiles represent 2.0 of 5.0 declared capacity, "
        "with 1 installation(s) contributing nothing "
        "(CH_RES_PV_Bad_Bus_220_35_90_1-10kW: no tilt-35_E column in Bad_Bus_220.nc)"
    )

    @staticmethod
    def _gen(bus: str, gen_names: list, capacities: list) -> dict:
        """One aggregate row declaring the members `gen_names` on `bus`."""
        key = f"{bus}_1-10kW"
        return {
            "BusName_PV Size Class": key,
            "Export_Name": f"CH_RES_PV_{key}",
            "BusName": bus,
            "PV Size Class": "1-10kW",
            "GenNames": gen_names,
            "Capacity_List": capacities,
            "Total_Capacity": float(sum(capacities)),
        }

    def _two_groups(self, tmp_path: Path, cause: str = "missing_east_column") -> pd.DataFrame:
        """A rejected group on `Bad_Bus_220` first, then a complete one on `Good_Bus_220`.

        The bad group either declares an east member its profile file has no
        column for, or a member whose azimuth (200) maps to no compass label.
        """
        folder = profile_dir(tmp_path)
        write_profile(folder, {"tilt-35_S": 1.0}, bus="Bad_Bus_220")
        write_profile(
            folder, {"tilt-35_S": 1.0, "tilt-35_E": 2.0}, bus="Good_Bus_220"
        )
        if cause == "missing_east_column":
            bad = self._gen(
                "Bad_Bus_220",
                ["CH_RES_PV_Bad_Bus_220_35_180_1-10kW", "CH_RES_PV_Bad_Bus_220_35_90_1-10kW"],
                [2.0, 3.0],
            )
        else:
            bad = self._gen("Bad_Bus_220", ["CH_RES_PV_Bad_Bus_220_35_200_1-10kW"], [2.0])
        good = self._gen(
            "Good_Bus_220",
            ["CH_RES_PV_Good_Bus_220_35_180_1-10kW", "CH_RES_PV_Good_Bus_220_35_90_1-10kW"],
            [2.0, 3.0],
        )
        return pd.DataFrame([bad, good])

    @pytest.mark.parametrize("cause", ["missing_east_column", "unmapped_azimuth"])
    def test_a_complete_group_behind_a_rejected_one_is_still_assembled(
        self, tmp_path: Path, cause: str
    ) -> None:
        """An unmapped azimuth rejects only its group, like a missing column does."""
        # Arrange
        ctx = profile_context(tmp_path)
        top_df = self._two_groups(tmp_path, cause)

        # Act
        with pytest.raises(ValueError):
            profiles_table.write_profiles_table(
                ctx, gens_aggregation.Gens(top_df, InstallationsFromNames()), PROFILE_DEFAULTS,
            )

        # Assert
        written = pd.read_csv(
            Path(ctx.output_dir) / "NexusInput_profiles_newPV_mv.csv"
        )
        assert written["name"].tolist() == ["CH_RES_PV_Good_Bus_220_1-10kW"]
        assert written["SUM"].iloc[0] == pytest.approx(8.0 * 8760)

    def test_the_failure_counts_the_rejected_groups(
        self, tmp_path: Path
    ) -> None:
        """A count is what distinguishes one bad group from four hundred."""
        # Arrange
        ctx = profile_context(tmp_path)
        top_df = self._two_groups(tmp_path)

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(
            "1 gen(s) rejected across 1 year(s) (2030: 1) of 2 gens each. "
            "The gens table publishes the capacity these profiles would have "
            "carried, so the export is not usable. Every rejection is logged above; "
            f"the first are: {self.BAD_GROUP}"
        )):
            profiles_table.write_profiles_table(
                ctx, gens_aggregation.Gens(top_df, InstallationsFromNames()), PROFILE_DEFAULTS,
            )

    def test_every_rejection_is_logged_at_error(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The detail belongs in the log; the exception carries the tally."""
        # Arrange
        ctx = profile_context(tmp_path)
        top_df = self._two_groups(tmp_path)

        # Act
        with caplog.at_level("ERROR"):
            with pytest.raises(ValueError):
                profiles_table.write_profiles_table(
                    ctx, gens_aggregation.Gens(top_df, InstallationsFromNames()), PROFILE_DEFAULTS,
                )

        # Assert
        assert [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR] == [
            self.BAD_GROUP,
            "1 of 2 gens rejected for 2030",
        ]

    def test_an_error_that_is_not_a_rejection_still_stops_the_run(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Only `ValueError` is a statement about the data.

        Anything else is a defect in this step, and swallowing it per row would
        turn a broken stage into a quietly short export.
        """
        # Arrange
        ctx = profile_context(tmp_path)
        top_df = self._two_groups(tmp_path)

        def explode(*_args, **_kwargs):
            raise RuntimeError("a defect, not a fact about the data")

        monkeypatch.setattr(profiles_table, "_calculate_gen_hourly_energy", explode)

        # Act & Assert
        with pytest.raises(RuntimeError, match=re.escape("a defect, not a fact about the data")):
            profiles_table.write_profiles_table(
                ctx, gens_aggregation.Gens(top_df, InstallationsFromNames()), PROFILE_DEFAULTS,
            )


class TestAMembersOrientationIsReadStrictly:
    """A member's bus, tilt and compass label come from its installation record.

    A tilt or azimuth that will not read rejects the group with a `ValueError`
    naming the member, rather than naming a column no step writes.
    """

    @pytest.mark.parametrize(
        ("gen_name", "installations", "expected"),
        [
            # A rooftop name, parsed by its grammar.
            ("CH_RES_PV_Test_Bus_220_35_180_1-10kW", InstallationsFromNames(),
             ("Test_Bus_220", 35, "S")),
            # Open-field's names carry the unit, not the bus: the record gives it.
            ("CH_RES_PV-open_44_90_45",
             {"CH_RES_PV-open_44_90_45": {"BusName": "Test_Bus_220", "Tilt": "45",
                                          "Azimuth": "90", "PV Size Class": "open"}},
             ("Test_Bus_220", 45, "E")),
        ],
        ids=["rooftop_name", "open_field_record"],
    )
    def test_a_readable_member_gives_its_bus_tilt_and_compass_label(
        self, gen_name: str, installations: dict, expected: tuple,
    ) -> None:
        # Act
        result = profiles_table._get_installation_orientation(gen_name, installations)

        # Assert
        assert result == profiles_table.InstallationOrientation(*expected)

    @pytest.mark.parametrize(
        ("gen_name", "message"),
        [
            (  # azimuth outside the map
                "CH_RES_PV_Test_Bus_220_35_200_1-10kW",
                "CH_RES_PV_Test_Bus_220_35_200_1-10kW: cannot read its orientation "
                "(tilt '35', azimuth '200'): Azimuth 200 has no compass label; "
                "AZIMUTH_MAP covers [0, 90, 135, 180, 225, 270]. Naming a column after "
                "the number instead would name a variable no other step writes.",
            ),
            (  # azimuth not a number
                "CH_RES_PV_Test_Bus_220_35_S_1-10kW",
                "CH_RES_PV_Test_Bus_220_35_S_1-10kW: cannot read its orientation "
                "(tilt '35', azimuth 'S'): could not convert string to float: 'S'",
            ),
            (  # tilt not a number
                "CH_RES_PV_Test_Bus_220_flat_180_1-10kW",
                "CH_RES_PV_Test_Bus_220_flat_180_1-10kW: cannot read its orientation "
                "(tilt 'flat', azimuth '180'): could not convert string to float: 'flat'",
            ),
        ],
    )
    def test_an_unreadable_orientation_raises_a_value_error_naming_the_member(
        self, tmp_path: Path, gen_name: str, message: str
    ) -> None:
        """`ValueError` specifically: it is what `write_profiles_table` counts as a rejection."""
        # Arrange
        sut = profiles_table._get_installation_orientation

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            sut(gen_name, InstallationsFromNames())


def year_profile(year: int) -> xr.Dataset:
    """A full calendar year of hourly values, shaped like step 03's output."""
    times = pd.date_range(f"{year}-01-01 00:00", f"{year}-12-31 23:00", freq="h")
    return xr.Dataset(
        {"tilt-35_S": ("timestamp", np.arange(len(times), dtype=float))},
        coords={"timestamp": times},
    )


class TestLeapDayDrop:
    """Every exported year must cover the same 365 days."""

    def test_a_leap_year_loses_only_29_february(self) -> None:
        """29 February is dropped by date, and 31 December kept.

        RCP26 maps target 2050 to source year 2052 and RCP85 maps it to 2032,
        both leap, so this path is reached on real runs. Position 1416 is
        1 March 00:00 once the leap day is gone: 744 hours in January plus
        672 in February.
        """
        # Arrange
        sut = profiles_table._drop_leap_day

        # Act
        result = sut(year_profile(2016), "leap.nc")

        # Assert
        stamps = pd.DatetimeIndex(result["timestamp"].values)
        assert result.sizes["timestamp"] == 8760
        assert not ((stamps.month == 2) & (stamps.day == 29)).any()
        assert stamps[1416] == pd.Timestamp("2016-03-01 00:00")
        assert stamps[-1] == pd.Timestamp("2016-12-31 23:00")

    def test_a_non_leap_year_is_unchanged(self) -> None:
        """No 29 February label exists, so the filter must leave it alone."""
        # Arrange
        sut = profiles_table._drop_leap_day

        # Act
        result = sut(year_profile(2015), "normal.nc")

        # Assert
        stamps = pd.DatetimeIndex(result["timestamp"].values)
        assert result.sizes["timestamp"] == 8760
        assert stamps[0] == pd.Timestamp("2015-01-01 00:00")
        assert stamps[-1] == pd.Timestamp("2015-12-31 23:00")

    def test_a_short_profile_raises(self) -> None:
        """A short series raises rather than being zero-filled."""
        # Arrange
        short = year_profile(2015).isel(timestamp=slice(0, 100))
        sut = profiles_table._drop_leap_day

        # Act & Assert
        with pytest.raises(ValueError):
            sut(short, "short.nc")

    def test_a_profile_without_timestamps_raises(self) -> None:
        """Dropping by date is impossible without dates; position is not a date."""
        # Arrange
        no_stamps = xr.Dataset(
            {"tilt-35_S": ("time", np.zeros(8784))}, coords={"time": np.arange(8784)}
        )
        sut = profiles_table._drop_leap_day

        # Act & Assert
        with pytest.raises(ValueError):
            sut(no_stamps, "nostamps.nc")


class TestTiltColumnSelection:
    """Tilt 0 is a real orientation, not a flat roof to be re-pitched."""

    @pytest.mark.parametrize(
        ("tilt", "label", "available", "expected"),
        [
            (30, "SE", ["tilt-25_SE", "tilt-35_SE", "tilt-30_SE"], "tilt-30_SE"),
            # Tilt 0 is looked up as itself, not re-pitched to another tilt.
            (0, "S", ["tilt-0_S", "tilt-3_S", "tilt-35_S"], "tilt-0_S"),
        ],
    )
    def test_an_exact_match_wins(
        self, tilt: int, label: str, available: list, expected: str
    ) -> None:
        # Act
        result = profiles_table._find_profile_column(tilt, label, available)

        # Assert
        assert result == expected

    def test_tilt_zero_raises_rather_than_falling_back(self) -> None:
        """Tilt 0 without its own column raises, even when neighbouring tilts exist."""
        # Arrange
        available = ["tilt-3_S", "tilt-35_S"]
        sut = profiles_table._find_profile_column

        # Act & Assert
        with pytest.raises(KeyError):
            sut(0, "S", available)

    def test_a_non_zero_tilt_takes_the_nearest(self) -> None:
        # Arrange: 60 degrees on a bus without it
        available = ["tilt-25_S", "tilt-45_S", "tilt-35_S"]
        sut = profiles_table._find_profile_column

        # Act
        result = sut(60, "S", available)

        # Assert
        assert result == "tilt-45_S"

    @pytest.mark.parametrize(
        "available", [["tilt-25_SE", "tilt-35_SE"], ["tilt-35_SE", "tilt-25_SE"]]
    )
    def test_on_a_tie_the_lower_tilt_whatever_the_column_order(
        self, available: list
    ) -> None:
        """Equidistant tilts resolve to the lower, independent of column order."""
        # Arrange
        sut = profiles_table._find_profile_column

        # Act
        result = sut(30, "SE", available)

        # Assert
        assert result == "tilt-25_SE"

    def test_tilt_zero_is_never_the_fallback(self) -> None:
        """A flat roof's profile stands for nothing but a flat roof."""
        # Arrange: 2 degrees is 2 from 0 and 6 from 8
        available = ["tilt-0_S", "tilt-8_S"]
        sut = profiles_table._find_profile_column

        # Act
        result = sut(2, "S", available)

        # Assert
        assert result == "tilt-8_S"

    def test_with_nothing_to_read_the_requested_name_comes_back(self) -> None:
        """The caller finds it absent and reports the member."""
        # Arrange
        sut = profiles_table._find_profile_column

        # Act
        result = sut(2, "S", ["tilt-0_S", "tilt-35_E"])

        # Assert
        assert result == "tilt-2_S"

    def test_only_the_requested_orientation_is_considered(self) -> None:
        # Arrange
        available = ["tilt-30_S", "tilt-60_SE"]
        sut = profiles_table._find_profile_column

        # Act
        result = sut(60, "SE", available)

        # Assert
        assert result == "tilt-60_SE"


class TestTheProfileDefaults:
    """The profile table's fixed columns are read from the configuration folder."""

    def test_a_missing_profile_defaults_file_raises(
        self, tmp_path: Path
    ) -> None:
        """Defaulted in code instead, the file could change and the export not."""
        # Arrange
        sut = profiles_table.read_profile_defaults
        expected = os.path.join(str(tmp_path), "pv_profile_defaults.csv")

        # Act & Assert
        with pytest.raises(
            FileNotFoundError, match=re.escape(f"Configuration file missing: {expected}")
        ):
            sut(str(tmp_path))


class TestTheProfileCellIsHourlyEnergyInMwh:
    """What one cell of the profile table means, checked rather than asserted.

    The chain is specificPower (W/Wp, dimensionless) times installed capacity
    (MW), read at hourly resolution, so one cell is MWh. Every figure below is
    worked out by hand from that chain, not read back from the code.
    """

    BUS = "Test_Bus_220"
    GEN = "CH_RES_PV_Test_Bus_220_35_180_1-10kW"

    def one_unit(self, capacity: float) -> pd.DataFrame:
        """A single generator of `capacity` MW, facing south at tilt 35."""
        return pd.DataFrame(
            [
                {
                    "BusName_PV Size Class": f"{self.BUS}_1-10kW",
                    "Export_Name": f"CH_RES_PV_{self.BUS}_1-10kW",
                    "BusName": self.BUS,
                    "PV Size Class": "1-10kW",
                    "GenNames": [self.GEN],
                    "Capacity_List": [capacity],
                    "Total_Capacity": capacity,
                }
            ]
        )

    @pytest.mark.parametrize(
        "specific_power, capacity_mw, expected_cell_mwh",
        [
            (0.25, 4.0, 1.0),
            (1.0, 2.5, 2.5),
            (0.1, 10.0, 1.0),
            (0.0, 7.0, 0.0),
        ],
    )
    def test_a_cell_is_the_specific_power_scaled_by_the_capacity(
        self,
        tmp_path: Path,
        specific_power: float,
        capacity_mw: float,
        expected_cell_mwh: float,
    ) -> None:
        """0.25 W/Wp on 4 MW is 1 MW, and one hour of it is 1 MWh."""
        # Arrange
        write_profile(profile_dir(tmp_path), {"tilt-35_S": specific_power})
        ctx = profile_context(tmp_path)

        # Act
        profiles_table.write_profiles_table(
            ctx, gens_aggregation.Gens(self.one_unit(capacity_mw), InstallationsFromNames()), PROFILE_DEFAULTS,
        )

        # Assert
        written = pd.read_csv(
            Path(ctx.output_dir) / "NexusInput_profiles_newPV_mv.csv"
        )
        assert written["1"].iloc[0] == pytest.approx(expected_cell_mwh)
        assert written["8760"].iloc[0] == pytest.approx(expected_cell_mwh)
        assert written["SUM"].iloc[0] == pytest.approx(expected_cell_mwh * 8760)

    def test_the_row_declares_the_unit_its_cells_are_in(
        self, tmp_path: Path
    ) -> None:
        """`resolution` 1 and `unit` MWh, from the committed profile defaults, make the cells readable."""
        # Arrange
        write_profile(profile_dir(tmp_path), {"tilt-35_S": 0.25})
        ctx = profile_context(tmp_path)
        profile_defaults = profiles_table.read_profile_defaults(str(REAL_CONFIGURATION))

        # Act
        profiles_table.write_profiles_table(
            ctx, gens_aggregation.Gens(self.one_unit(4.0), InstallationsFromNames()), profile_defaults,
        )

        # Assert
        written = pd.read_csv(
            Path(ctx.output_dir) / "NexusInput_profiles_newPV_mv.csv"
        )
        assert written["resolution"].iloc[0] == 1
        assert written["unit"].iloc[0] == "MWh"

    def test_the_statistics_are_in_the_same_unit_as_the_cells(
        self, tmp_path: Path
    ) -> None:
        """MAX is one hour's MWh, which at hourly resolution is the peak MW."""
        # Arrange
        write_profile(profile_dir(tmp_path), {"tilt-35_S": 0.25})
        ctx = profile_context(tmp_path)

        # Act
        profiles_table.write_profiles_table(
            ctx, gens_aggregation.Gens(self.one_unit(4.0), InstallationsFromNames()), PROFILE_DEFAULTS,
        )

        # Assert
        written = pd.read_csv(
            Path(ctx.output_dir) / "NexusInput_profiles_newPV_mv.csv"
        )
        assert written["MAX"].iloc[0] == pytest.approx(1.0)
        assert written["MIN"].iloc[0] == pytest.approx(1.0)
        assert written["AVG"].iloc[0] == pytest.approx(1.0)
        assert written["SUM"].iloc[0] == pytest.approx(8760.0)
