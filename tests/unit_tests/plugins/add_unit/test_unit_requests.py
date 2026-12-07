"""Tests of read_unit_requests, the reader of the units CSV."""

from pathlib import Path
import re

import pytest

from src.plugins.add_unit.errors import AddUnitDataError, AddUnitFileError
from src.plugins.add_unit.unit_requests import (
    REQUIRED_COLUMNS,
    UnitRequest,
    read_unit_requests,
)

CSV_HEADER = ",".join(REQUIRED_COLUMNS) + "\n"
EXAMPLE_CSV_PATH = (
    Path(__file__).parents[4] / "src" / "plugins" / "add_unit" / "example_units.csv"
)


def write_units_csv(folder: Path, rows: list[str], header: str = CSV_HEADER) -> Path:
    csv_path = folder / "any_units.csv"
    csv_path.write_text(header + "".join(rows), encoding="utf-8")
    return csv_path


class TestReadUnitRequests:
    def test_reads_one_request_per_row_in_file_order(self, tmp_path):
        # Arrange: the second row has spaces around its cells, which are dropped.
        csv_path = write_units_csv(tmp_path, [
            "2040,any_source,any_template,any_new_unit,any_bus,any_technology,12.5,any source\n",
            "2050, other_source , other_template , other_new_unit , other_bus , "
            "other_technology , 3 , other source \n",
        ])

        # Act
        unit_requests = read_unit_requests(csv_path)

        # Assert
        assert unit_requests == [
            UnitRequest(
                csv_line=2, year=2040, source_database="any_source",
                template_gen_name="any_template", new_gen_name="any_new_unit",
                bus_name="any_bus", technology="any_technology", capacity_mw=12.5,
                citation="any source",
            ),
            UnitRequest(
                csv_line=3, year=2050, source_database="other_source",
                template_gen_name="other_template", new_gen_name="other_new_unit",
                bus_name="other_bus", technology="other_technology", capacity_mw=3.0,
                citation="other source",
            ),
        ]

    def test_reads_shipped_example(self):
        # Arrange: the example the playlist points users to.
        csv_path = EXAMPLE_CSV_PATH

        # Act
        unit_requests = read_unit_requests(csv_path)

        # Assert
        assert all(
            request.citation.startswith("Illustrative values only; not a scenario.")
            for request in unit_requests
        )

    def test_raises_on_missing_file(self, tmp_path):
        # Arrange
        csv_path = tmp_path / "absent.csv"

        # Act & Assert
        with pytest.raises(
            AddUnitFileError, match=re.escape(f"Units file not found: {csv_path}")
        ):
            read_unit_requests(csv_path)

    def test_raises_on_missing_columns(self, tmp_path):
        # Arrange
        header_without_bus_and_citation = ",".join(
            column for column in REQUIRED_COLUMNS if column not in ("BusName", "citation")
        ) + "\n"
        csv_path = write_units_csv(tmp_path, [], header=header_without_bus_and_citation)

        # Act & Assert
        with pytest.raises(
            AddUnitFileError,
            match=re.escape(
                f"{csv_path} is missing required columns: ['BusName', 'citation']"
            ),
        ):
            read_unit_requests(csv_path)

    def test_raises_on_file_without_rows(self, tmp_path):
        # Arrange
        csv_path = write_units_csv(tmp_path, [])

        # Act & Assert
        with pytest.raises(AddUnitFileError, match=re.escape(f"{csv_path} holds no rows.")):
            read_unit_requests(csv_path)

    @pytest.mark.parametrize(
        ("row", "message_end"),
        [
            (",src,tmpl,new,bus,tech,1,cite\n", "year '' is not a whole number."),
            ("2040.5,src,tmpl,new,bus,tech,1,cite\n", "year '2040.5' is not a whole number."),
            ("2040, ,tmpl,new,bus,tech,1,cite\n", "source_database is empty."),
            ("2040,src,,new,bus,tech,1,cite\n", "template_GenName is empty."),
            ("2040,src,tmpl,,bus,tech,1,cite\n", "new_GenName is empty."),
            ("2040,src,tmpl,new,,tech,1,cite\n", "BusName is empty."),
            ("2040,src,tmpl,new,bus,,1,cite\n", "Technology is empty."),
            ("2040,src,tmpl,new,bus,tech,1,  \n", "citation is empty."),
            ("2040,src,tmpl,new,bus,tech,,cite\n", "capacity_MW '' is not a number."),
            ("2040,src,tmpl,new,bus,tech,ten,cite\n", "capacity_MW 'ten' is not a number."),
            ("2040,src,tmpl,new,bus,tech,inf,cite\n",
             "capacity_MW 'inf' is not a finite number."),
            ("2040,src,tmpl,new,bus,tech,nan,cite\n",
             "capacity_MW 'nan' is not a finite number."),
        ],
    )
    def test_raises_on_malformed_row(self, tmp_path, row, message_end):
        # Arrange
        csv_path = write_units_csv(tmp_path, [row])

        # Act & Assert
        with pytest.raises(
            AddUnitFileError, match=re.escape(f"{csv_path}, line 2: {message_end}")
        ):
            read_unit_requests(csv_path)

    @pytest.mark.parametrize(
        ("capacity_cell", "message_end"),
        [
            ("0", "capacity_MW is 0.0; it must be more than 0."),
            ("-5", "capacity_MW is -5.0; it must be more than 0."),
        ],
    )
    def test_raises_on_capacity_not_above_zero(self, tmp_path, capacity_cell, message_end):
        # Arrange
        csv_path = write_units_csv(
            tmp_path, [f"2040,src,tmpl,new,bus,tech,{capacity_cell},cite\n"]
        )

        # Act & Assert
        with pytest.raises(
            AddUnitDataError, match=re.escape(f"{csv_path}, line 2: {message_end}")
        ):
            read_unit_requests(csv_path)

    def test_raises_when_two_rows_add_the_same_name(self, tmp_path):
        # Arrange: two years, one name; each row inserts its own gendata row.
        csv_path = write_units_csv(tmp_path, [
            "2040,src,tmpl,any_new_unit,bus,tech,1,cite\n",
            "2050,src,tmpl,other_new_unit,bus,tech,1,cite\n",
            "2050,src,tmpl,any_new_unit,bus,tech,1,cite\n",
        ])
        expected_message = (
            f"{csv_path}: new_GenName 'any_new_unit' is on lines [2, 4]; "
            f"each row adds its own unit, so each needs its own name."
        )

        # Act & Assert
        with pytest.raises(AddUnitFileError, match=re.escape(expected_message)):
            read_unit_requests(csv_path)
