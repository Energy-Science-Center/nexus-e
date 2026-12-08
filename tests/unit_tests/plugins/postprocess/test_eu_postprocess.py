import os
from unittest.mock import patch

from src.plugins.postprocess.legacy import eu_postprocess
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
