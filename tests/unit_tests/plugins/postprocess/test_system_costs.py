import re
from pathlib import Path

import pandas as pd
import pytest

from plugins.postprocess.legacy import system_costs

# A border line has the neighbour's country at both ends; line 272 lies on the Swiss side.
COUNTRIES_BY_LINE = {272: ("CH", "DE"), 273: ("AT", "AT"), 274: ("DE", "DE"),
                     275: ("FR", "FR"), 276: ("IT", "IT")}


def _write_centiv_results(
    centiv_results_path: Path,
    flows_by_line: dict[int, list[float]],
    countries_by_line: dict[int, tuple[str, str]],
) -> None:
    """Write the flows (MW) and the line table as CentIv does, both by line number."""
    (centiv_results_path / "mappings").mkdir(parents=True)
    pd.DataFrame(flows_by_line).to_excel(
        centiv_results_path / "CrossBorderBranchFlows_hourly_CH_LP.xlsx"
    )
    pd.DataFrame.from_dict(
        countries_by_line, orient="index", columns=["FromCountry", "ToCountry"]
    ).to_csv(centiv_results_path / "mappings" / "Data_lines.csv")


class TestReadBorderFlows:

    def test_name_each_flow_by_the_country_of_its_line(self, tmp_path: Path) -> None:
        # Arrange
        flows_by_line = {273: [1.0, -1.0], 274: [2.0, -2.0], 275: [3.0, -3.0], 276: [4.0, -4.0]}
        _write_centiv_results(tmp_path, flows_by_line, COUNTRIES_BY_LINE)

        # Act
        border_flows = system_costs.read_border_flows(str(tmp_path))

        # Assert
        assert border_flows.to_dict(orient="list") == {
            "Austria": [1.0, -1.0],
            "Germany": [2.0, -2.0],
            "France": [3.0, -3.0],
            "Italy": [4.0, -4.0],
        }

    def test_follow_the_line_table_when_the_lines_have_another_order(self, tmp_path: Path) -> None:
        # Arrange
        flows_by_line = {8: [3.0], 5: [4.0], 7: [1.0], 6: [2.0]}
        countries_by_line = {5: ("IT", "IT"), 6: ("DE", "DE"), 7: ("AT", "AT"), 8: ("FR", "FR")}
        _write_centiv_results(tmp_path, flows_by_line, countries_by_line)

        # Act
        border_flows = system_costs.read_border_flows(str(tmp_path))

        # Assert
        assert border_flows.to_dict(orient="list") == {
            "France": [3.0], "Italy": [4.0], "Austria": [1.0], "Germany": [2.0]
        }

    @pytest.mark.parametrize(("line_numbers", "countries_in_message"), [
        pytest.param([273, 274, 275], "['AT', 'DE', 'FR']", id="a neighbour without a flow"),
        pytest.param([272, 273, 274, 275, 276], "['CH', 'AT', 'DE', 'FR', 'IT']",
                     id="a line that is not on the border"),
        pytest.param([273, 274, 275, 999], "['AT', 'DE', 'FR', nan]",
                     id="a line that is not in the line table"),
        pytest.param([273, 274, 275, 276, 277], "['AT', 'DE', 'FR', 'IT', 'IT']",
                     id="two lines to one neighbour"),
    ])
    def test_refuse_flows_that_are_not_one_line_per_neighbour(
        self,
        line_numbers: list[int],
        countries_in_message: str,
        tmp_path: Path,
    ) -> None:
        # Arrange
        any_flow_mw = [1.0]
        countries_by_line = {**COUNTRIES_BY_LINE, 277: ("IT", "IT")}
        _write_centiv_results(
            tmp_path, {number: any_flow_mw for number in line_numbers}, countries_by_line
        )
        expected_message = (
            f"CrossBorderBranchFlows_hourly_CH_LP.xlsx needs one line for each of "
            f"['AT', 'DE', 'FR', 'IT'], but its lines {line_numbers} are in {countries_in_message}"
        )

        # Act & Assert
        with pytest.raises(system_costs.BorderFlowsError, match=re.escape(expected_message)):
            system_costs.read_border_flows(str(tmp_path))


class TestImportsAndExportsCalculation:

    def test_value_each_border_flow_at_the_price_of_its_neighbour(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """One hour: 1000.5 MW come in from Germany and 500.5 MW go out to Italy, so Switzerland
        imports 500 MW net. Every country has another price (CHF/MWh)."""
        # Arrange
        any_year = 2050
        centiv_results_path = tmp_path / "CentIv_2050"
        _write_centiv_results(
            centiv_results_path,
            {273: [0.0], 274: [-1000.5], 275: [0.0], 276: [500.5]},
            COUNTRIES_BY_LINE,
        )
        pd.DataFrame({
            "Switzerland": [70.0], "Germany": [50.0], "Italy": [90.0], "France": [60.0], "Austria": [100.0]
        }).to_csv(tmp_path / "national_elecprice_hourly_c_2050.csv")
        pd.DataFrame({"Exports": [-0.5], "Imports (Net)": [0.5]}).to_csv(
            tmp_path / "national_generation_hourly_gwh_c_ch_2050.csv"
        )
        for table in ("df_imports_exports_balance", "df_imports", "df_exports"):
            monkeypatch.setattr(system_costs.DfStorage, table, pd.DataFrame())

        # Act
        system_costs.imports_and_exports_calculation(
            str(centiv_results_path), any_year, investment_interval=1, output_path=str(tmp_path)
        )

        # Assert
        import_cost = 500 * 50.0
        congestion_rent = 0.5 * (1000.5 * (70.0 - 50.0) + 500.5 * (90.0 - 70.0))
        yearly_costs = system_costs.DfStorage.df_imports_exports_balance[any_year]
        assert yearly_costs["Imports"] == pytest.approx(import_cost)
        assert yearly_costs["Transfer capacity payment"] == pytest.approx(-congestion_rent)
