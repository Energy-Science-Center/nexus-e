from pathlib import Path

from src.plugins.wind_processing.tools import step11_wind_node_nc_comparison


class TestMain:

    def test_folders_of_the_config_are_passed_on(self, tmp_path: Path, monkeypatch):
        # Arrange
        config = {
            "paths": {"nc_dir": "any_nc", "output_dir": "any_out"},
            "processing": {"log_level": "INFO"},
        }
        calls: list = []
        monkeypatch.setattr(
            step11_wind_node_nc_comparison,
            "run_comparison",
            lambda nc_dir, output_dir: calls.append((nc_dir, output_dir)),
        )

        # Act
        step11_wind_node_nc_comparison.main(config)

        # Assert
        assert calls == [("any_nc", "any_out")]
