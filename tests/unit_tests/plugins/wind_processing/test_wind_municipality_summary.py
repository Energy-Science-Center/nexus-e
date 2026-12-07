from src.plugins.wind_processing.common.wind_constants import CUMULATIVE_BIN_LABELS
from src.plugins.wind_processing.preprocessing.step03_wind_municipality_csv_to_nc import (
    MunicipalityWindDataProcessor,
)
from src.plugins.wind_processing.common.wind_municipality_summary import (
    build_summary_tables,
)


class TestSummaryTables:

    def test_cumulative_rows_carry_the_bin_labels_in_order(
        self, processed: MunicipalityWindDataProcessor
    ):
        # Act
        tables = build_summary_tables(processed)

        # Assert
        municipality_rows = tables["municipality"]
        cumulative_rows = municipality_rows[
            (municipality_rows["data_structure"] == "cum")
            & (municipality_rows["season"] == "annual_opti")
        ]
        assert list(cumulative_rows["bin_label"]) == list(CUMULATIVE_BIN_LABELS)
