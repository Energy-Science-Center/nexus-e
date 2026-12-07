import logging

import pandas as pd
import pytest

from src.plugins.wind_processing.nexus_input.wind_matching_validation import (
    log_unmatched_summary,
    write_matching_report,
)


def matched(turbine_id: int, cf_difference: float) -> dict:
    return {
        "turbine_id": turbine_id, "municipality": "any_municipality", "turbine_type": "any_type",
        "cf_value": 0.3, "matched_cf": 0.3 + cf_difference, "cf_difference": cf_difference,
        "season": "annual",
    }


def unmatched(turbine_id: int) -> dict:
    return {"turbine_id": turbine_id, "reason": "any_reason"}


class TestWriteMatchingReport:

    def test_sheets_list_every_turbine_and_the_match_rate(self, tmp_path):
        # Arrange
        report_path = tmp_path / "sub" / "report.xlsx"

        # Act
        write_matching_report(
            str(report_path),
            [matched(1, 0.01), matched(2, 0.03)],
            [unmatched(3)],
            n_placed=3,
        )

        # Assert
        turbines = pd.read_excel(report_path, sheet_name="all_turbines")
        assert list(turbines["status"]) == ["MATCHED", "MATCHED", "UNMATCHED"]
        summary = pd.read_excel(report_path, sheet_name="summary").set_index("Metric")["Value"]
        assert summary["Matched turbines"] == 2
        assert summary["Unmatched turbines"] == 1
        assert summary["Match rate (%)"] == "66.7%"
        assert float(summary["Max CF difference"]) == pytest.approx(0.03)

    def test_no_matched_turbine_leaves_out_the_cf_difference(self, tmp_path):
        # Act
        write_matching_report(str(tmp_path / "report.xlsx"), [], [unmatched(1)], n_placed=1)

        # Assert
        summary = pd.read_excel(tmp_path / "report.xlsx", sheet_name="summary")
        assert "Max CF difference" not in set(summary["Metric"])


class TestLogUnmatchedSummary:

    @pytest.mark.parametrize(
        ("n_unmatched", "total", "level"),
        [(1, 200, logging.INFO), (2, 200, logging.WARNING)],
    )
    def test_level_depends_on_the_share(self, caplog, n_unmatched, total, level):
        # Arrange
        caplog.set_level(logging.INFO)

        # Act
        log_unmatched_summary([unmatched(i) for i in range(n_unmatched)], total)

        # Assert
        records = [r for r in caplog.records if "Could not place" in r.getMessage()]
        assert [r.levelno for r in records] == [level]
        assert "any_reason" in caplog.text

    def test_nothing_unmatched_logs_nothing(self, caplog):
        # Act
        log_unmatched_summary([], total=10)

        # Assert
        assert caplog.records == []
