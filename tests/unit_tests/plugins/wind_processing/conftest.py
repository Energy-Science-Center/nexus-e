from pathlib import Path

import numpy as np
import pytest

from src.plugins.wind_processing.preprocessing.step03_wind_municipality_csv_to_nc import (
    MunicipalityWindDataProcessor,
)

HOURS_PER_YEAR = 8760
TURBINE_CAPACITY_MW = 2.0
# First CSV row: cumulative capacity per bin in W (1 to 5 turbines of 2 MW).
CUMULATIVE_CAPACITY_W = [2e6, 4e6, 6e6, 8e6, 10e6]


def write_profile_csv(path: Path) -> None:
    hourly_cf = np.full((HOURS_PER_YEAR, 5), 0.3)
    rows = np.vstack([CUMULATIVE_CAPACITY_W, hourly_cf])
    np.savetxt(path, rows, header="b1 b2 b3 b4 b5", comments="")


@pytest.fixture
def municipality_csv_dir(tmp_path: Path) -> Path:
    """One municipality with its annual and winter WIND-TOPO CSV (1 to 5 turbines of 2 MW)."""
    csv_dir = tmp_path / "csv"
    csv_dir.mkdir()
    write_profile_csv(csv_dir / "any_municipality.csv")
    write_profile_csv(csv_dir / "any_municipality_winter.csv")
    return csv_dir


@pytest.fixture
def municipality_config() -> dict:
    return {
        "turbine": {"capacity_MW": TURBINE_CAPACITY_MW},
        "time": {"n_hours": HOURS_PER_YEAR, "year": 2019},
    }


@pytest.fixture
def processed(municipality_csv_dir: Path, municipality_config: dict) -> MunicipalityWindDataProcessor:
    processor = MunicipalityWindDataProcessor(str(municipality_csv_dir), config=municipality_config)
    processor.build_municipality_data()
    processor.node_names = ["any_node"]
    return processor
