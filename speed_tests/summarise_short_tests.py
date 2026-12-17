"""Print what the short speed tests measured.

Usage: python summarise_short_tests.py SPEED_TESTS_FOLDER
Model runs: minutes per phase from nexus-e.log and the job log. Solver tests: changed setting against the reference on the same node.
"""

from __future__ import annotations

import csv
import json
import re
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import numpy as np

LOG_LINE = re.compile(r"(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) (\w+) (.*)")
PHASE_ENDS = {"built": "build sections in minutes", "handed_over": "Optimize a model with", "solved": "Barrier solved model in"}
JOB_MARKERS = {"model run starts": "launched", "model run ends": "ended"}
BASE_MVA = 100.0
PRICE_BLOCK = "NodalConstraint"


def job_clock(job_log_path: Path) -> dict[str, datetime]:
    """Return when the job launched and ended the model run: Nexus-e logs nothing while it writes the last files."""
    lines = job_log_path.read_text(errors="replace").splitlines()
    moments = {}
    for date_line, text in zip(lines, lines[1:]):
        if text in JOB_MARKERS:
            moments[JOB_MARKERS[text]] = datetime.strptime(re.sub(r" CES?T", "", date_line), "%a %b %d %I:%M:%S %p %Y")
    return moments


def model_run(log_path: Path, job_log_path: Path) -> dict[str, str | float]:
    """Return minutes per phase; the noexcel code logs no end of build, so build and hand-over are one number there."""
    moments, found = job_clock(job_log_path), {}
    for text in log_path.read_text(errors="replace").splitlines():
        line = LOG_LINE.match(text)
        if not line:
            continue
        moment, level, message = datetime.strptime(line[1], "%Y-%m-%d %H:%M:%S"), line[2], line[3]
        moments.setdefault("start", moment)
        for phase, marker in PHASE_ENDS.items():
            if marker in message:
                moments.setdefault(phase, moment)
        if level == "ERROR":
            found["error"] = message[:80]
        for name, pattern in (("fingerprint", r"Model fingerprint: (\S+)"), ("rows", r"Optimize a model with (\d+) rows"),
                              ("objective", r"Optimal objective\s+(\S+)"), ("iterations", r"solved model in (\d+) iterations"),
                              ("work", r"\((\S+) work units\)"), ("sections", r"build sections in minutes: (.*)")):
            match = re.search(pattern, message)
            if match:
                found.setdefault(name, match[1])

    def minutes(first: str, last: str) -> float | str:
        return round((moments[last] - moments[first]).total_seconds() / 60, 1) if {first, last} <= moments.keys() else ""

    return {"build": minutes("start", "built"), "handover": minutes("built", "handed_over"),
            "build+handover": minutes("start", "handed_over"), "solve": minutes("handed_over", "solved"),
            "after_solve": minutes("solved", "ended"), "total": minutes("launched", "ended"), **found}


def slurm_records() -> dict[str, dict[str, str]]:
    table = subprocess.run(["sacct", "-n", "-P", "-S", "2026-12-17T18:00", "--format=JobID,JobName%40,State,Elapsed,MaxRSS,NodeList"],
                           capture_output=True, text=True, check=True).stdout
    records, names = {}, {}
    for text in table.splitlines():
        job, name, state, elapsed, memory, node = text.split("|")
        number = job.split(".")[0]
        if "." not in job:
            names[number] = name
            records[name] = {"job": number, "state": state, "elapsed": elapsed, "node": node, "peak_GB": ""}
        elif memory.endswith("K") and number in names:
            record = records[names[number]]
            record["peak_GB"] = f"{max(float(record['peak_GB'] or 0), float(memory[:-1]) / 1024**2):.1f}"
    return records


def nodal_prices(solution_path: Path, rows_path: Path) -> np.ndarray:
    with rows_path.open(newline="") as table:
        block = next(row for row in csv.DictReader(table) if row["block"] == PRICE_BLOCK)
    first, count = int(block["first_row"]), int(block["rows"])
    return np.load(solution_path)["duals"][first:first + count] / BASE_MVA


def solver_test(folder: Path, rows_path: Path) -> dict[str, str | float]:
    summaries = {path.parent.name: json.loads(path.read_text()) for path in folder.glob("*/summary.json")}
    changed = [summaries[name] for name in sorted(summaries) if name.startswith("changed")]
    reference = [summaries[name] for name in sorted(summaries) if name.startswith("reference")]
    if not changed or not reference:
        return {"test": folder.name, "state": f"{len(reference)} reference and {len(changed)} changed solves so far"}
    middle = lambda runs, key: float(np.median([run[key] for run in runs]))
    gap = np.abs(nodal_prices(folder / "changed_1/solution.npz", rows_path) - nodal_prices(folder / "reference_1/solution.npz", rows_path))
    seconds = [round(run["solve_seconds"]) for run in reference], [round(run["solve_seconds"]) for run in changed]
    return {"test": folder.name, "time_ratio": round(middle(changed, "solve_seconds") / middle(reference, "solve_seconds"), 2),
            "work_ratio": round(middle(changed, "work_units") / middle(reference, "work_units"), 2),
            "iterations": f"{reference[0]['iterations']:.0f}->{changed[0]['iterations']:.0f}",
            "objective_gap_MCHF": round((changed[0]["objective"] - reference[0]["objective"]) / 1e6, 4),
            "price_gap_median": round(float(np.median(gap)), 4), "price_gap_p99": round(float(np.quantile(gap, 0.99)), 3),
            "row_violation": f"{reference[0]['max_row_violation']:.0e}->{changed[0]['max_row_violation']:.0e}",
            "status": changed[0]["status"], "seconds": f"{seconds[0]} -> {seconds[1]}"}


def show(title: str, table: list[dict]) -> None:
    print(f"\n{title}")
    columns = list(dict.fromkeys(name for line in table for name in line))
    cells = [columns] + [[str(line.get(name, "")) for name in columns] for line in table]
    widths = [max(len(row[position]) for row in cells) for position in range(len(columns))]
    for row in cells:
        print("  ".join(cell.ljust(width) for cell, width in zip(row, widths)))


def main() -> None:
    base = Path(sys.argv[1])
    records = slurm_records()
    for size in ("1week", "4weeks", "3months"):
        runs, sections = [], []
        for name, record in records.items():
            log_path = base / "runs" / f"{name}_{record['job']}" / "nexus-e.log"
            if name.startswith(f"{size}_") and log_path.exists():
                measured = model_run(log_path, Path.home() / "Euler_logs" / f"speed_{name}_{record['job']}.log")
                sections.append({"run": name, "sections": measured.pop("sections", "")})
                runs.append({"run": name, "state": record["state"], **measured, "peak_GB": record["peak_GB"], "node": record["node"]})
        show(f"{size}: model runs, minutes", runs)
        show(f"{size}: build sections", sections)
        rows_path = base / "models" / f"short_{size}" / "rows.csv"
        folders = sorted((base / "results" / f"short_{size}").glob("*"))
        show(f"{size}: solver tests, changed setting against reference", [solver_test(folder, rows_path) for folder in folders])


if __name__ == "__main__":
    main()
