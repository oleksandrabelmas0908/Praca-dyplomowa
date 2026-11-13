"""Stops every inventory container OUTAGE_AFTER_SECONDS into the measured run and starts them
again OUTAGE_SECONDS after they are down, then measures how long the system takes to recover.
The times go into the run's row.

Recovery under kafka: until inventory's consumer group has no lag left, read from Prometheus, so
to within one 5 s scrape. Under http, where nothing queues: until the first order created after
the restart is paid, from the database's timestamps.

Failed requests are what E4a measures, so a run is never invalid for them.
"""

from __future__ import annotations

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


def now() -> str:
    # timezone.utc rather than datetime.UTC, which needs Python 3.11; the host has 3.9
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")  # noqa: UP017


def outage(run: experiment.Run) -> Callable[[], None]:
    def during() -> None:
        time.sleep(OUTAGE_AFTER_SECONDS)
        run.extra["inventory_stop_requested_at"] = now()
        runner.sh([*runner.APP, "stop", "inventory"])
        run.extra["inventory_stopped_at"] = now()
        time.sleep(OUTAGE_SECONDS)
        runner.sh([*runner.APP, "start", "inventory"])
        started = time.time()
        run.extra["inventory_started_at"] = now()
        run.extra["inventory_recovery_seconds"] = recovery(str(run.flags["TRANSPORT"]), started)

    return during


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
