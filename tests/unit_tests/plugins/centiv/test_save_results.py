import json
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest
from pyomo.environ import Constraint
from pyomo.opt import SolverFactory

import plugins.centiv.cgep.matrix_handover as matrix_handover
from plugins.centiv.cgep.save_results import SaveResults, saveSelectedStats
from plugins.centiv.cgep.system_state import SystemState

RUN_SETTINGS = {"last_stage": "operation"}


def read_labelled(folder: Path | str, parquet_filename: str) -> tuple[pd.DataFrame, dict | None]:
    """The written frame and its decoded centiv_labels metadata."""
    table = pq.read_table(f"{folder}/{parquet_filename}")
    raw = table.schema.metadata.get(b"centiv_labels")
    labels_metadata = json.loads(raw) if raw is not None else None
    return table.to_pandas(), labels_metadata


class TestLabelledParquet:
    def test_labels_follow_their_own_column_when_the_data_has_a_gap(self, tmp_path):
        """A column absent from the data must not shift the labels after it.

        This is the whole reason labels are matched by key. Aligning by position
        instead mislabels only the columns after the first gap, so most of the file
        still reads correctly and neither review nor eyeballing catches it.
        """
        # Arrange -- three labelled columns, but the middle one carries no series
        labels = {
            "country": [{0: "CH", 1: "DE", 2: "FR"}],
            "name": [{0: "alpha", 1: "beta", 2: "gamma"}],
        }
        ts = {0: [1.0, 2.0], 2: [3.0, 4.0]}
        sut = SaveResults(str(tmp_path))

        # Act
        sut.saveLabelledTable(ts, "Example_hourly_ALL_LP.xlsx", "MWh", labels)

        # Assert -- the gap survives as NaN, and the column after it keeps ITS label
        frame, labels_metadata = read_labelled(tmp_path, "Example_hourly_ALL_LP_labelled.parquet")
        assert list(frame.columns) == ["hour", "0", "1", "2"]
        assert frame["1"].isna().all()
        assert list(frame["2"]) == [3.0, 4.0]
        assert labels_metadata["labels"]["country"] == ["CH", "DE", "FR"]
        assert labels_metadata["labels"]["name"] == ["alpha", "beta", "gamma"]

    def test_a_data_column_with_no_label_raises(self, tmp_path):
        """Without this guard the column is silently dropped from the parquet while
        still present in the xlsx -- a generator quietly missing from every plot."""
        # Arrange
        labels = {"country": [{0: "CH", 1: "DE"}]}
        ts = {0: [1.0], 1: [2.0], 2: [3.0]}
        sut = SaveResults(str(tmp_path))

        # Act / Assert
        with pytest.raises(ValueError, match="no label"):
            sut.saveLabelledTable(ts, "Example.xlsx", "MWh", labels)

    def test_no_empty_columns_when_not_requested(self, tmp_path):
        """BattSoC is 34 batteries labelled from a 1531-generator table: writing the
        empty columns there would add ~1497 all-NaN columns."""
        # Arrange
        labels = {"country": [{0: "CH", 1: "DE", 2: "FR"}]}
        ts = {0: [1.0], 2: [3.0]}
        sut = SaveResults(str(tmp_path))

        # Act
        sut.saveLabelledTable(ts, "Example.xlsx", "MWh", labels, write_columns_without_data=False)

        # Assert -- exactly the data's columns, no NaN padding for the labelled gap
        frame, _ = read_labelled(tmp_path, "Example_labelled.parquet")
        assert list(frame.columns) == ["hour", "0", "2"]

    unit_data = [("MWh", "MWh"), (None, None)]

    @pytest.mark.parametrize("unit, expected", unit_data)
    def test_unit_is_written_only_when_stated(self, tmp_path, unit, expected):
        """Absence means unknown, never a default. A default here would make a reader
        stop assuming its own unit and start trusting a fabricated one."""
        # Arrange
        labels = {"country": [{0: "CH"}]}
        sut = SaveResults(str(tmp_path))

        # Act
        sut.saveLabelledTable({0: [1.0]}, "Example.xlsx", unit, labels)

        # Assert
        _, labels_metadata = read_labelled(tmp_path, "Example_labelled.parquet")
        assert labels_metadata.get("unit") == expected


class TestPlainFrame:
    def test_hour_is_written_as_column_zero(self, tmp_path):
        """A default to_parquet restores hour as an index, making column 0 the first
        plant. A reader that trusts column 0 then attributes every plant's series to
        its neighbour -- silent, and still shaped like plausible hydro."""
        # Arrange -- a frame indexed by hour, as the Reservoirs sheets are
        frame = pd.DataFrame({"plant_a": [1.0, 2.0, 3.0], "plant_b": [4.0, 5.0, 6.0]})
        sut = SaveResults(str(tmp_path))

        # Act
        sut.savePlainFrame(frame, "Reservoirs_DamLevel_hourly_CH.parquet", unit="MWh")

        # Assert
        written, _ = read_labelled(tmp_path, "Reservoirs_DamLevel_hourly_CH.parquet")
        assert written.columns[0] == "hour"
        assert list(written["hour"]) == [0, 1, 2]
        assert list(written["plant_a"]) == [1.0, 2.0, 3.0]


def read_selected_stats(folder: Path) -> pd.Series:
    """Return selected_stats.csv as one text value per statistic, as the file holds it."""
    return pd.read_csv(folder / "selected_stats.csv", index_col=0, dtype=str)["Value"]


class TestSaveSelectedStats:
    def test_writes_the_figures_of_a_matrix_handover_solve(self, tmp_path: Path) -> None:
        # Arrange
        state = SystemState(1, 1)
        report = matrix_handover.SolveReport(runtime_s=12.5, barrier_iterations=69, objective_value=162_000.0)

        # Act
        saveSelectedStats(state, {}, str(tmp_path), RUN_SETTINGS, handover_report=report)

        # Assert: the hand-over returns a report only for an optimal solve
        stats = read_selected_stats(tmp_path)
        assert stats["Termination_Condition"] == "optimal"
        assert stats["Solver_Status"] == "ok"
        assert float(stats["solve_time"]) == report.runtime_s
        assert int(stats["barrier_iterations"]) == report.barrier_iterations
        assert float(stats["Objective_Value"]) == report.objective_value

    @pytest.mark.requires_gurobi
    def test_writes_the_solve_time_of_a_pyomo_solve(self, tmp_path: Path) -> None:
        # Arrange: a solve through Pyomo leaves its results on the SystemState, as solve_linear_LP does
        state = SystemState(1, 1)
        state.model.Need = Constraint(expr=state.model.PowerGenerated[0, 0] >= 1)
        state.set_objective_function_LP(state.model.PowerGenerated[0, 0])
        state.results = SolverFactory("gurobi_direct").solve(state.model)

        # Act
        saveSelectedStats(state, {}, str(tmp_path), RUN_SETTINGS, handover_report=None)

        # Assert
        stats = read_selected_stats(tmp_path)
        assert stats["Termination_Condition"] == "optimal"
        assert float(stats["solve_time"]) == pytest.approx(state.results.solver.wallclock_time, rel=1e-12)
