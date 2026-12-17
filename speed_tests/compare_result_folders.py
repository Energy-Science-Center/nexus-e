"""Compare the numbers in every csv and parquet file of two CentIv result folders.

Usage: python compare_result_folders.py REFERENCE_FOLDER OTHER_FOLDER
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

TIMING_FILES = {"selected_stats.csv"}


def read_table(path: Path) -> pd.DataFrame:
    return pd.read_parquet(path) if path.suffix == ".parquet" else pd.read_csv(path, header=None, low_memory=False)


def largest_gap(reference: pd.DataFrame, other: pd.DataFrame) -> tuple[float, float]:
    """Return the largest absolute difference and the largest absolute reference value; text must be equal."""
    if reference.shape != other.shape:
        raise ValueError(f"shapes differ: {reference.shape} and {other.shape}")
    gap, size = 0.0, 0.0
    for position in range(reference.shape[1]):
        first, second = reference.iloc[:, position], other.iloc[:, position]
        numbers = pd.to_numeric(first, errors="coerce").to_numpy(float), pd.to_numeric(second, errors="coerce").to_numpy(float)
        is_text = np.isnan(numbers[0])
        if not (np.isnan(numbers[1]) == is_text).all():
            raise ValueError(f"column {position}: numbers and text do not line up")
        if not (first[is_text].astype(str).to_numpy() == second[is_text].astype(str).to_numpy()).all():
            raise ValueError(f"column {position}: text differs")
        if not is_text.all():
            gap = max(gap, float(np.nanmax(np.abs(numbers[0] - numbers[1]))))
            size = max(size, float(np.nanmax(np.abs(numbers[0]))))
    return gap, size


def main() -> None:
    reference_folder, other_folder = map(Path, sys.argv[1:3])
    relative = {folder: {path.relative_to(folder) for path in folder.rglob("*") if path.suffix in {".csv", ".parquet"}}
                for folder in (reference_folder, other_folder)}
    for path in sorted(relative[reference_folder] ^ relative[other_folder]):
        print(f"ONLY IN ONE FOLDER  {path}")
    for path in sorted(relative[reference_folder] & relative[other_folder]):
        if path.name in TIMING_FILES:
            continue
        try:
            gap, size = largest_gap(read_table(reference_folder / path), read_table(other_folder / path))
        except pd.errors.EmptyDataError:
            continue
        except ValueError as problem:
            print(f"DIFFERENT  {path}: {problem}")
            continue
        print(f"{gap:12.3e} of {size:12.3e}  {path}")


if __name__ == "__main__":
    main()
