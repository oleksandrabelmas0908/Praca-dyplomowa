"""Stops every inventory container OUTAGE_AFTER_SECONDS into the measured run and starts them
again OUTAGE_SECONDS after they are down, then measures how long the system takes to recover.
The times go into the run's row.

Recovery under kafka: until inventory's consumer group has no lag left, read from Prometheus, so
to within one 5 s scrape. Under http, where nothing queues: until the first order created after
the restart is paid, from the database's timestamps.

Afterwards it waits until LAG_AFTER_SECONDS past the end of the measured run and saves the consumer
lag of every group over the whole sequence, from the start of the measured run, to
raw/<run>.lag.csv at Prometheus' 5 s step.

Failed requests are what E4a measures, so a run is never invalid for them.
"""

from __future__ import annotations

import csv
import time
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path

from bench.core import collect, experiment, runner

OUTAGE_AFTER_SECONDS = 60
OUTAGE_SECONDS = 30
# The runner waits for this function up to 120 s after k6 ends, and the outage ends 90 s into
# the 180 s measured run
RECOVERY_TIMEOUT_SECONDS = 180
POLL_SECONDS = 1
# How long the lag series goes on after the measured run ends; with the recovery inside the
# runner's limit of 120 s after k6 ends
LAG_AFTER_SECONDS = 30


def now() -> str:
    # timezone.utc rather than datetime.UTC, which needs Python 3.11; the host has 3.9
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")  # noqa: UP017


def outage(run: experiment.Run) -> Callable[[], None]:
    def during() -> None:
        measured_from = time.time()
        time.sleep(OUTAGE_AFTER_SECONDS)
        run.extra["inventory_containers"] = " ".join(runner.containers("inventory"))
        run.extra["inventory_stop_requested_at"] = now()
        runner.sh([*runner.APP, "stop", "inventory"])
        run.extra["inventory_stopped_at"] = now()
        time.sleep(OUTAGE_SECONDS)
        runner.sh([*runner.APP, "start", "inventory"])
        started = time.time()
        run.extra["inventory_started_at"] = now()
        run.extra["inventory_recovery_seconds"] = recovery(str(run.flags["TRANSPORT"]), started)
        time.sleep(
            max(0.0, measured_from + run.params["DURATION"] + LAG_AFTER_SECONDS - time.time())
        )
        run.extra["lag_series"] = save_lag(run, measured_from, time.time())

    return during


def save_lag(run: experiment.Run, start: float, end: float) -> str:
    prometheus = f"http://localhost:{runner.read_env()['PROMETHEUS_PORT']}"
    params = {
        "query": "sum by (consumergroup) (kafka_consumergroup_lag)",
        "start": str(start),
        "end": str(end),
        "step": str(collect.STEP_SECONDS),
    }
    path = run.raw_dir / f"{run.name}.lag.csv"
    with path.open("w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(["seconds", "group", "lag"])
        for series in collect.get(prometheus, "/api/v1/query_range", params):
            for timestamp, value in series["values"]:
                writer.writerow(
                    [round(timestamp - start, 1), series["metric"]["consumergroup"], value]
                )
    return path.name


def inventory_lag() -> float | None:
    prometheus = f"http://localhost:{runner.read_env()['PROMETHEUS_PORT']}"
    query = 'sum(kafka_consumergroup_lag{consumergroup="inventory"})'
    result = collect.get(prometheus, "/api/v1/query", {"query": query})
    return float(result[0]["value"][1]) if result else None


def first_paid_after(started: float) -> float | None:
    value = runner.psql(
        "SELECT extract(epoch FROM min(created_at)) FROM orders "
        f"WHERE status = 'paid' AND created_at > to_timestamp({started})"
    )
    return float(value) if value else None


def recovery(transport: str, started: float) -> float | None:
    while time.time() - started < RECOVERY_TIMEOUT_SECONDS:
        if transport == "kafka":
            if inventory_lag() == 0:
                return round(time.time() - started, 1)
        else:
            paid = first_paid_after(started)
            if paid is not None:
                return round(paid - started, 3)
        time.sleep(POLL_SECONDS)
    return None


experiment.main(Path(__file__).parent, during=outage, max_failed_share=1.0)
