import os
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from src.plugins.postprocess.legacy import cross_country_flow, eu_postprocess
from src.plugins.postprocess.legacy.Generation import get_plot_group_columns
from src.plugins.postprocess.simulation_results import SimulationResults


class TestEuPostprocessPaths:

    def test_read_results_and_write_output_under_the_simulation_results_folder(self, tmp_path) -> None:
        # Arrange
        simulation_results = SimulationResults(results_path=str(tmp_path))

        # Act
        with patch.object(eu_postprocess, "get_year_dic", return_value={2040: 3}):
            postprocess = eu_postprocess.EuPostprocess(
                simulation_results, "any_db", "any_host", "any_user", "any_password"
            )

        # Assert
        assert postprocess.simulation_results_path == str(tmp_path)
        assert postprocess.output_dir == os.path.join(
            str(tmp_path), "postprocess", "national_generation_and_capacity"
        )


class TestEuPostprocessWrite:

    def test_write_monthly_and_annual_curtailment_tables_without_index(self, tmp_path) -> None:
        """CH is a detailed country, so its monthly curtailment is read from the file that
        the Swiss Curtailments step already wrote; no CentIv ALL file is needed."""
        # Arrange
        any_plot_group = get_plot_group_columns()[0]
        months = range(1, 13)
        centiv_mappings = os.path.join(tmp_path, "CentIv_2040", "mappings")
        os.makedirs(centiv_mappings)
        pd.DataFrame({"Country": ["CH"]}).to_csv(
            os.path.join(centiv_mappings, "Data_buses.csv"), index=False
        )
        output_dir = os.path.join(tmp_path, "postprocess", "national_generation_and_capacity")
        os.makedirs(output_dir)
        swiss_monthly_curtailment = pd.DataFrame(
            {any_plot_group: [1.0] * len(months)}, index=pd.Index(months, name="Month")
        )
        swiss_monthly_curtailment.to_csv(
            os.path.join(output_dir, "national_curtailment_monthly_c_ch_2040.csv")
        )
        simulation_results = SimulationResults(results_path=str(tmp_path))
        with patch.object(eu_postprocess, "get_year_dic", return_value={2040: 3}):
            postprocess = eu_postprocess.EuPostprocess(
                simulation_results, "any_db", "any_host", "any_user", "any_password"
            )

        # Act
        postprocess.write_curtailment()

        # Assert
        monthly = pd.read_csv(os.path.join(output_dir, "eu_national_curtailment_monthly.csv"))
        annual = pd.read_csv(os.path.join(output_dir, "eu_national_curtailment_annual.csv"))
        assert monthly.columns[:3].tolist() == ["Country", "Year", "Month"]
        assert monthly["Month"].tolist() == list(months)
        assert annual.columns[:2].tolist() == ["Country", "Year"]
        assert annual[["Country", "Year", any_plot_group]].values.tolist() == [
            ["CH", 2040, float(len(months))]
        ]

    def test_write_cross_country_flow_tables_from_the_branch_flows_of_centiv(
        self,
        tmp_path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The getBranchData stored procedure is replaced by one AT-DE border line. The
        BranchFlows file holds a header row, a metadata row, the line names, then hourly MW."""
        # Arrange
        any_border_line = "any_border_line"
        hourly_flows_mw = [100.0, -50.0]
        centiv_dir = os.path.join(tmp_path, "CentIv_2040")
        os.makedirs(os.path.join(centiv_dir, "mappings"))
        pd.DataFrame({"Country": ["AT", "DE"]}).to_csv(
            os.path.join(centiv_dir, "mappings", "Data_buses.csv"), index=False
        )
        pd.DataFrame(
            {"any_header": ["any_metadata", any_border_line] + hourly_flows_mw}
        ).to_excel(os.path.join(centiv_dir, "BranchFlows_hourly_ALL_LP.xlsx"))
        branch_data_cursor = MagicMock()
        branch_data_cursor.fetchall.return_value = [(any_border_line, "AT", "DE", 1)]
        branch_data_cursor.description = [
            ("LineName",), ("FromCountry",), ("ToCountry",), ("Ind_CrossBord",)
        ]
        monkeypatch.setattr(cross_country_flow, "get_year_dic", lambda *_: {2040: 3})
        monkeypatch.setattr(
            cross_country_flow.pymysql,
            "connect",
            lambda **_: MagicMock(cursor=lambda: branch_data_cursor),
        )
        monkeypatch.setattr(eu_postprocess, "get_year_dic", lambda *_: {2040: 3})
        simulation_results = SimulationResults(results_path=str(tmp_path))
        postprocess = eu_postprocess.EuPostprocess(
            simulation_results, "any_db", "any_host", "any_user", "any_password"
        )
        monkeypatch.chdir(tmp_path)  # as CentivPostprocess.run() does

        # Act
        postprocess.write_cross_country_flow()

        # Assert
        annual = pd.read_csv(
            os.path.join(postprocess.output_dir, "eu_cross_country_flows_annual.csv")
        )
        MWh_to_GWh = 1000
        # BorderFlows returns the flow from AT to DE as negative exports.
        assert annual.values.tolist() == [
            ["AT", "DE", 2040, -100.0 / MWh_to_GWh, 50.0 / MWh_to_GWh]
        ]
        assert os.path.isfile(
            os.path.join(postprocess.output_dir, "eu_cross_country_flows_monthly.csv")
        )
