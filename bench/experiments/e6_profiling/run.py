"""Runs py-spy in the catalog and orders containers for the whole measured run and saves a flame
graph of each to raw/<run>.<service>.svg. --nonblocking reads the stacks without pausing the
process: pausing it 100 times a second pushed both drivers past their knee at the E6 rate, and the
sync driver's threads made py-spy fall behind and overrun the run. A sample can therefore catch a
stack mid-change, which a flame graph averages out.
"""

from __future__ import annotations

import subprocess
from collections.abc import Callable
from pathlib import Path

from bench.core import experiment, runner

SERVICES = ("catalog", "orders")
# py-spy writes the flame graph when it has finished sampling
WRITE_TIMEOUT_SECONDS = 60


def profile(run: experiment.Run) -> Callable[[], None]:
    def during() -> None:
        seconds = int(run.params["DURATION"])
        started = []
        for service in SERVICES:
            container = runner.container(service)
            path = f"/tmp/{run.name}.svg"
            # PID 1 is Uvicorn, --subprocesses adds its workers when UVICORN_WORKERS is above 1
            command = ["docker", "exec", container, "py-spy", "record", "--pid", "1",
                       "--subprocesses", "--nonblocking", "--duration", str(seconds),
                       "--format", "flamegraph", "--output", path]  # fmt: skip
            process = subprocess.Popen(
                command, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True
            )
            started.append((service, container, path, process))
        for service, container, path, process in started:
            _, stderr = process.communicate(timeout=seconds + WRITE_TIMEOUT_SECONDS)
            if process.returncode != 0:
                lines = stderr.strip().splitlines()
                raise runner.Failed(f"py-spy in {service}: {lines[-1] if lines else 'no output'}")
            output = run.raw_dir / f"{run.name}.{service}.svg"
            runner.sh(["docker", "cp", f"{container}:{path}", str(output)])
            run.extra[f"profile_{service}"] = output.name

    return during


experiment.main(Path(__file__).parent, during=profile)
