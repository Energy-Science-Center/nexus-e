"""Plugins must import the way `nexus-e run` loads them: with src/ on sys.path, not the repo root."""
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.parametrize("plugin", ["centiv", "postprocess", "copy_database", "delete_database_copies"])
def test_plugin_imports_without_repo_root_on_path(plugin: str, tmp_path: Path) -> None:
    # -I keeps the working directory off sys.path, as the nexus-e console script does.
    result = subprocess.run(
        [sys.executable, "-I", "-c", f"import plugins.{plugin}.nexus_e_plugin"],
        capture_output=True, text=True, cwd=tmp_path,
    )
    assert result.returncode == 0, result.stderr[-2000:]
