"""Plugins must import the way `nexus-e run` loads them: with src/ on sys.path, not the repo root."""
import subprocess
import sys
from pathlib import Path

import pytest


class TestPluginImports:
    @pytest.mark.parametrize(
        "plugin",
        [
            "centiv",
            "postprocess",
            "copy_database",
            "delete_database_copies",
            "add_unit",
            "fix_installed_capacity",
            "update_ntc",
        ],
    )
    def test_plugin_imports_without_repo_root_on_path(self, plugin: str, tmp_path: Path) -> None:
        # Arrange: -I keeps the working directory off sys.path, as the nexus-e console script does.
        import_command = [sys.executable, "-I", "-c", f"import plugins.{plugin}.nexus_e_plugin"]

        # Act
        import_run = subprocess.run(import_command, capture_output=True, text=True, cwd=tmp_path)

        # Assert
        assert import_run.returncode == 0, import_run.stderr
