"""Tests of read_capacity_requests, the reader of the capacities CSV."""

from pathlib import Path
import re

import pytest

from src.plugins.fix_installed_capacity.capacity_requests import (
    REQUIRED_COLUMNS,
    CapacityRequest,
    UnitByName,
    UnitsByTechnology,
    read_capacity_requests,
)
from src.plugins.fix_installed_capacity.errors import CapacityDataError, CapacityFileError

CSV_HEADER = ",".join(REQUIRED_COLUMNS) + "\n"
EXAMPLE_CSV_PATH = (
    Path(__file__).parents[4]
    / "src" / "plugins" / "fix_installed_capacity" / "example_capacities.csv"
)


def write_capacities_csv(folder: Path, rows: list[str], header: str = CSV_HEADER) -> Path:
    csv_path = folder / "any_capacities.csv"
    csv_path.write_text(header + "".join(rows), encoding="utf-8")
    return csv_path


class TestReadCapacityRequests:
    def test_reads_selection_by_technology_and_by_name(self, tmp_path):
        # Arrange
        csv_path = write_capacities_csv(tmp_path, [
            "2040,,CH,Dam,100.5,2000,any source\n",
            "2030,unit_a,,,0,,another source\n",
        ])

        # Act
        capacity_requests = read_capacity_requests(csv_path)

        # Assert
        assert capacity_requests == [
            CapacityRequest(
                csv_line=2, year=2040, selection=UnitsByTechnology("CH", "Dam"),
                capacity_mw=100.5, emax_mwh=2000.0, citation="any source",
            ),
            CapacityRequest(
                csv_line=3, year=2030, selection=UnitByName("unit_a"),
                capacity_mw=0.0, emax_mwh=None, citation="another source",
            ),
        ]

    def test_reads_shipped_example(self):
        # Arrange: the example the playlist points users to.
        csv_path = EXAMPLE_CSV_PATH

        # Act
        capacity_requests = read_capacity_requests(csv_path)

        # Assert
        assert [request.selection for request in capacity_requests] == [
            UnitsByTechnology("CH", "PV-roof"),
            UnitsByTechnology("CH", "WindOn"),
            UnitsByTechnology("CH", "Dam"),
        ]

    def test_raises_on_missing_file(self, tmp_path):
        # Arrange
        csv_path = tmp_path / "absent.csv"

        # Act & Assert
        with pytest.raises(
            CapacityFileError, match=re.escape(f"Capacities file not found: {csv_path}")
        ):
            read_capacity_requests(csv_path)

    def test_raises_on_missing_column(self, tmp_path):
        # Arrange
        header_without_citation = ",".join(REQUIRED_COLUMNS[:-1]) + "\n"
        csv_path = write_capacities_csv(tmp_path, [], header=header_without_citation)

        # Act & Assert
        with pytest.raises(
            CapacityFileError,
            match=re.escape(f"{csv_path} is missing required columns: ['citation']"),
        ):
            read_capacity_requests(csv_path)

    def test_raises_on_file_without_rows(self, tmp_path):
        # Arrange
        csv_path = write_capacities_csv(tmp_path, [])

        # Act & Assert
        with pytest.raises(CapacityFileError, match=re.escape(f"{csv_path} holds no rows.")):
            read_capacity_requests(csv_path)

    @pytest.mark.parametrize(
        ("row", "message_end"),
        [
            ("2040,unit_a,CH,,1,,any source\n",
             "give either GenName, or both Country and Technology; "
             "found GenName 'unit_a', Country 'CH', Technology ''."),
            ("2040,,CH,,1,,any source\n",
             "give either GenName, or both Country and Technology; "
             "found GenName '', Country 'CH', Technology ''."),
            ("2040,,,,1,,any source\n",
             "give either GenName, or both Country and Technology; "
             "found GenName '', Country '', Technology ''."),
            ("2040,unit_a,,,1,,  \n", "citation is empty."),
            ("year2040,unit_a,,,1,,any source\n", "year 'year2040' is not a whole number."),
            ("2040,unit_a,,,,,any source\n", "capacity_MW '' is not a number."),
            ("2040,unit_a,,,ten,,any source\n", "capacity_MW 'ten' is not a number."),
            ("2040,unit_a,,,inf,,any source\n", "capacity_MW 'inf' is not a finite number."),
            ("2040,unit_a,,,1,nan,any source\n", "Emax_MWh 'nan' is not a finite number."),
        ],
    )
    def test_raises_on_malformed_row(self, tmp_path, row, message_end):
        # Arrange
        csv_path = write_capacities_csv(tmp_path, [row])

        # Act & Assert
        with pytest.raises(
            CapacityFileError, match=re.escape(f"{csv_path}, line 2: {message_end}")
        ):
            read_capacity_requests(csv_path)

    @pytest.mark.parametrize(
        ("row", "message_end"),
        [
            ("2040,unit_a,,,-1,,any source\n", "capacity_MW is -1.0; it must be 0 or more."),
            ("2040,unit_a,,,1,-5,any source\n", "Emax_MWh is -5.0; it must be 0 or more."),
        ],
    )
    def test_raises_on_negative_value(self, tmp_path, row, message_end):
        # Arrange
        csv_path = write_capacities_csv(tmp_path, [row])

        # Act & Assert
        with pytest.raises(
            CapacityDataError, match=re.escape(f"{csv_path}, line 2: {message_end}")
        ):
            read_capacity_requests(csv_path)
