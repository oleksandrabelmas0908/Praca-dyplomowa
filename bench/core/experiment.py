"""The loop every experiment's run.py shares: its matrix, one bench.core.runner run per cell and
repetition, one row per run in results/runs.csv.

A row's status is complete, invalid or failed. A run whose row is complete or invalid is skipped,
so a stopped matrix resumes where it stopped; --rerun runs everything again, and --cell one cell.
"""

from __future__ import annotations

import argparse
import csv
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import yaml

from bench.core import runner

MIN_REPETITIONS = 5
# Estimate per run before one has finished: make up, seed, checks and teardown
SETUP_SECONDS_ESTIMATE = 150
DONE = ("complete", "invalid")


@dataclass
class Run:
    name: str
    cell: str
    repetition: int
    scenario: str
    flags: dict[str, object]
    params: dict[str, float]
    raw_dir: Path
    # Filled by the experiment's during function, added to the run's row
    extra: dict[str, object] = field(default_factory=dict)


def cells(matrix: dict) -> list[dict]:
    """One cell per entry and rate: <entry>-<rate>, with the rate as the k6 RATE."""
    result = []
    for entry in matrix["cells"]:
        if entry["repetitions"] < MIN_REPETITIONS:
            raise SystemExit(f"{entry['name']}: {entry['repetitions']} repetitions, at least 5")
        for rate in entry["rates"]:
            result.append(
                {
                    "name": f"{entry['name']}-{rate}",
                    "entry": entry["name"],
                    "scenario": entry["scenario"],
                    "flags": entry["flags"],
                    "params": {**entry["params"], "RATE": rate},
                    "repetitions": entry["repetitions"],
                }
            )
    return result


def read_rows(path: Path) -> dict[str, dict[str, str]]:
    if not path.exists():
        return {}
    with path.open(newline="") as file:
        return {row["name"]: row for row in csv.DictReader(file)}


# The whole file again, so that a row with columns the earlier ones lack widens the header
def write_rows(path: Path, rows: dict[str, dict[str, object]]) -> None:
    columns: dict[str, None] = {}
    for row in rows.values():
        columns.update(dict.fromkeys(row))
    temporary = path.with_suffix(".tmp")
    with temporary.open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(columns))
        writer.writeheader()
        writer.writerows(rows.values())
    temporary.replace(path)


def duration(seconds: float) -> str:
    minutes = int(seconds // 60)
    return f"{minutes // 60}:{minutes % 60:02d} h"


def main(
    directory: Path,
    during: Callable[[Run], Callable[[], None]] | None = None,
    max_failed_share: float = runner.MAX_FAILED_SHARE,
) -> None:
    """Runs the matrix in directory/matrix.yaml. during, if given, makes each run's function for
    bench.core.runner.run; it may record what it did in run.extra."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--cell", help="run only this cell, <entry>-<rate> or a whole <entry>")
    parser.add_argument("--rerun", action="store_true", help="run again what is already done")
    args = parser.parse_args()

    matrix = yaml.safe_load((directory / "matrix.yaml").read_text())
    selected = cells(matrix)
    if args.cell:
        selected = [cell for cell in selected if args.cell in (cell["name"], cell["entry"])]
        if not selected:
            sys.exit(f"no cell {args.cell} in {directory / 'matrix.yaml'}")

    results = directory / "results"
    csv_path = results / "runs.csv"
    results.mkdir(parents=True, exist_ok=True)
    rows: dict[str, dict[str, object]] = dict(read_rows(csv_path))

    todo = [
        (cell, repetition)
        for cell in selected
        for repetition in range(1, cell["repetitions"] + 1)
        if args.rerun
        or str(rows.get(f"{cell['name']}-rep{repetition}", {}).get("status")) not in DONE
    ]
    skipped = sum(cell["repetitions"] for cell in selected) - len(todo)
    print(f"{directory.name}: {len(todo)} runs to do, {skipped} already done", flush=True)

    counts = dict.fromkeys(("complete", "invalid", "failed"), 0)
    spent: list[float] = []
    for index, (cell, repetition) in enumerate(todo, 1):
        left = len(todo) - index + 1
        if spent:
            per_run = sum(spent) / len(spent)
        else:
            per_run = SETUP_SECONDS_ESTIMATE + cell["params"]["WARMUP"] + cell["params"]["DURATION"]
        print(
            f"[{index}/{len(todo)}] {cell['name']} repetition {repetition}, "
            f"about {duration(per_run * left)} left",
            flush=True,
        )
        run = Run(
            name=f"{cell['name']}-rep{repetition}",
            cell=cell["name"],
            repetition=repetition,
            scenario=cell["scenario"],
            flags=cell["flags"],
            params=cell["params"],
            raw_dir=results / "raw",
        )
        started = time.monotonic()
        row: dict[str, object] = {
            "name": run.name,
            "cell": run.cell,
            "repetition": repetition,
            "scenario": run.scenario,
            **run.flags,
            **run.params,
        }
        try:
            record = runner.run(
                run.name,
                run.flags,
                run.scenario,
                run.params,
                results / "raw",
                results / "logs",
                during=during(run) if during else None,
                max_failed_share=max_failed_share,
            )
            status = "complete" if record["valid"] else "invalid"
            row = {**row, "status": status, "reason": record["invalid_reason"], **record}
        except runner.Failed as error:  # one failed run must not stop the others
            status = "failed"
            row = {**row, "status": status, "reason": str(error)}
        spent.append(time.monotonic() - started)
        row.update(run.extra)
        row["duration_seconds"] = round(spent[-1])
        # timezone.utc rather than datetime.UTC, which needs Python 3.11; the host has 3.9
        row["finished_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")  # noqa: UP017
        rows[run.name] = row
        write_rows(csv_path, rows)
        counts[status] += 1
        print(f"    {status} in {spent[-1]:.0f} s {row['reason']}", flush=True)

    print(
        f"{directory.name}: {counts['complete']} complete, {counts['invalid']} invalid, "
        f"{counts['failed']} failed, {skipped} skipped as already done"
    )
    sys.exit(1 if counts["failed"] else 0)
