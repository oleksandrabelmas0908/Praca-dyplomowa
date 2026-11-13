"""Stops every inventory container OUTAGE_AFTER_SECONDS into the measured run and starts them
again OUTAGE_SECONDS after they are down. The times go into the run's row.

Failed requests are what E4a measures, so a run is never invalid for them.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path

from bench.core import experiment, runner

OUTAGE_AFTER_SECONDS = 60
OUTAGE_SECONDS = 30


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def outage(run: experiment.Run) -> Callable[[], None]:
    def during() -> None:
        time.sleep(OUTAGE_AFTER_SECONDS)
        run.extra["inventory_stop_requested_at"] = now()
        runner.sh([*runner.APP, "stop", "inventory"])
        run.extra["inventory_stopped_at"] = now()
        time.sleep(OUTAGE_SECONDS)
        runner.sh([*runner.APP, "start", "inventory"])
        run.extra["inventory_started_at"] = now()

    return during


experiment.main(Path(__file__).parent, during=outage, max_failed_share=1.0)
