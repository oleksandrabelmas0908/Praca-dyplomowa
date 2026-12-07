"""Ramp test on the measurement host, to place each cell's rates below, near and above its knee.

A configuration is a scenario, its k6 parameters apart from the rate and a flag set, the distinct
ones in bench/experiments/*/matrix.yaml. Per configuration: .env with its flags, docker compose
down -v, make up OBS=false, wait until every container is healthy, make seed, the runner's flag
checks, then steps at constant rates from the scenario's START_RATES, each RATE_FACTOR times the
last, until two steps in a row saturate or MAX_RATE is passed. A step is a 10 s warm-up and a 40 s
measured k6 run, two runs as in the runner. Before a step that sends orders, the previous step's
orders are left to finish (up to BACKLOG_TIMEOUT_SECONDS) and make seed restores the stock.

A step is saturated when more than 1 % of its requests failed or were dropped. Under kafka, orders
are only accepted by the HTTP call, so an orders.js step is also saturated when some of its orders
are still pending DRAIN_SECONDS after it ends: a backlog, which in a 180 s run would keep growing.
invoices_pending records the same for invoices, and saturates the step too in a configuration only
the experiments in INVOICE_EXPERIMENTS use: they are measured for invoice throughput, which
saturates long before the saga, so they start at INVOICE_START_RATE and wait before each step
until the previous step's invoices are done. A configuration other experiments share goes on to
the saga's knee; its first step with invoices pending is still its invoice knee, since every step
before it left no invoice behind.

One CSV per configuration in bench/results/ramp/, the k6 summaries in raw/, a failing
configuration's logs next to them, and a summary table at the end. .env is restored and the stack
left down. Usage: make ramp, or make ramp ENTRY=<name> with a name from the summary table.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
import time
import traceback
from datetime import datetime
from pathlib import Path

import yaml

from bench.core import collect, runner
from bench.core.runner import ALL, Failed, env_value, psql, sh

EXPERIMENTS = Path("bench/experiments")
RESULTS = Path("bench/results/ramp")
WARMUP_SECONDS = 10
MEASURED_SECONDS = 40
START_RATES = {"catalog.js": 200, "mixed.js": 100, "orders.js": 20}
# One billing-worker process finished about 8 invoices/s on the server
INVOICE_START_RATE = 4
RATE_FACTOR = 1.3
# k6 has one physical core of its own; at 2,500/s it used 0.62 of it (TASK-37)
MAX_RATE = 4000
MAX_FAILED_SHARE = 0.01
SATURATED_IN_A_ROW = 2
# Below the knee the saga's p99 is under half a second (TASK-37), so anything left after this is
# a queue
DRAIN_SECONDS = 5
BACKLOG_TIMEOUT_SECONDS = 300
POLL_SECONDS = 1
INVOICE_EXPERIMENTS = {"e4c_workers"}


# One name per distinct scenario, parameters and flags: the first <experiment>/<cell> with them
def configurations() -> dict[str, dict]:
    found: dict[str, dict] = {}
    for path in sorted(EXPERIMENTS.glob("*/matrix.yaml")):
        for cell in yaml.safe_load(path.read_text())["cells"]:
            config = {
                "scenario": cell["scenario"],
                "params": {
                    k: v for k, v in cell["params"].items() if k not in ("WARMUP", "DURATION")
                },
                "flags": {key: env_value(value) for key, value in cell["flags"].items()},
            }
            same = [c for c in found.values() if c["key"] == config]
            if same:
                same[0]["experiments"].add(path.parent.name)
            else:
                found[f"{path.parent.name}/{cell['name']}"] = {
                    **config,
                    "key": config,
                    "experiments": {path.parent.name},
                }
    return found


def wait_until_none(sql: str, seconds: float) -> int:
    """Polls sql, a count, until it is 0 or seconds have passed; returns the last count."""
    deadline = time.monotonic() + seconds
    while True:
        count = int(psql(sql))
        if count == 0 or time.monotonic() > deadline:
            return count
        time.sleep(POLL_SECONDS)


def step(name: str, config: dict, rate: int) -> dict[str, object]:
    scenario, flags = config["scenario"], config["flags"]
    orders = scenario != "catalog.js"
    saga = scenario == "orders.js" and flags["TRANSPORT"] == "kafka"
    invoices_only = config["experiments"] <= INVOICE_EXPERIMENTS
    unfinished_invoices = (
        "FROM orders o LEFT JOIN invoices i ON i.order_id = o.id "
        "WHERE o.status = 'paid' AND (i.id IS NULL OR i.status = 'pending')"
    )
    if orders:
        left = wait_until_none(
            "SELECT count(*) FROM orders WHERE status = 'pending'", BACKLOG_TIMEOUT_SECONDS
        )
        if left:
            raise Failed(f"{left} orders still pending {BACKLOG_TIMEOUT_SECONDS} s after a step")
        if invoices_only:
            left = wait_until_none(
                f"SELECT count(*) {unfinished_invoices}", BACKLOG_TIMEOUT_SECONDS
            )
            if left:
                raise Failed(
                    f"{left} invoices still pending {BACKLOG_TIMEOUT_SECONDS} s after a step"
                )
        sh(["make", "seed"], timeout=runner.UP_TIMEOUT_SECONDS)

    raw = RESULTS / "raw"
    stem = f"{name.replace('/', '-')}-{rate}"
    params = {**config["params"], "RATE": rate, "WARMUP": 0}
    runner.k6(scenario, {**params, "DURATION": WARMUP_SECONDS}, raw / f"{stem}.warmup.json")
    summary = raw / f"{stem}.k6.json"
    runner.k6(scenario, {**params, "DURATION": MEASURED_SECONDS}, summary)

    k6 = collect.k6_summary(summary)
    errors, dropped = int(k6["k6_errors"]), int(k6["k6_dropped_iterations"])  # type: ignore[call-overload]
    attempted = int(k6["k6_count"]) + dropped  # type: ignore[call-overload]
    failed_share = (errors + dropped) / attempted if attempted else 1.0
    row: dict[str, object] = {
        "rate": rate,
        "achieved": k6["k6_rate_per_second"],
        "failed_share": round(failed_share, 4),
        "p50_ms": k6["k6_latency_ms_med"],
        "p99_ms": k6["k6_latency_ms_p99"],
    }
    saturated = failed_share > MAX_FAILED_SHARE
    if saga:
        # Python 3.9 on the laptop does not read the Z suffix
        started_at = str(k6["k6_started_at"]).replace("Z", "+00:00")
        start = datetime.fromisoformat(started_at).timestamp()
        end = start + float(k6["k6_total_seconds"])  # type: ignore[arg-type]
        window = f"o.created_at >= to_timestamp({start}) AND o.created_at < to_timestamp({end})"
        pending = wait_until_none(
            f"SELECT count(*) FROM orders o WHERE {window} AND o.status = 'pending'",
            max(0.0, end + DRAIN_SECONDS - time.time()),
        )
        invoices = wait_until_none(
            f"SELECT count(*) {unfinished_invoices} AND {window}",
            max(0.0, end + DRAIN_SECONDS - time.time()),
        )
        row.update({"orders_pending": pending, "invoices_pending": invoices})
        saturated = saturated or pending > 0 or (invoices_only and invoices > 0)
    row["saturated"] = saturated
    return row


def ramp(name: str, config: dict, original_env: str) -> list[dict[str, object]]:
    flags = config["flags"]
    runner.write_env(original_env, flags)
    sh([*ALL, "down", "-v", "--remove-orphans"])
    sh(["make", "up", "OBS=false"], timeout=runner.UP_TIMEOUT_SECONDS)
    runner.wait_healthy()
    sh(["make", "seed"], timeout=runner.UP_TIMEOUT_SECONDS)
    runner.check_flags(flags)

    rows: list[dict[str, object]] = []
    path = RESULTS / f"{name.replace('/', '-')}.csv"
    invoices_only = config["experiments"] <= INVOICE_EXPERIMENTS
    rate = float(INVOICE_START_RATE if invoices_only else START_RATES[config["scenario"]])
    in_a_row = 0
    while in_a_row < SATURATED_IN_A_ROW and rate <= MAX_RATE:
        row = step(name, config, round(rate))
        rows.append(row)
        with path.open("w", newline="") as file:
            writer = csv.DictWriter(file, fieldnames=list({k: None for r in rows for k in r}))
            writer.writeheader()
            writer.writerows(rows)
        print(f"    {json.dumps(row)}", flush=True)
        in_a_row = in_a_row + 1 if row["saturated"] else 0
        rate *= RATE_FACTOR
    return rows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("entry", nargs="?", help="ramp only this configuration")
    args = parser.parse_args()

    selected = configurations()
    if args.entry:
        selected = {name: config for name, config in selected.items() if name == args.entry}
        if not selected:
            sys.exit(f"no configuration {args.entry}")

    (RESULTS / "raw").mkdir(parents=True, exist_ok=True)
    original_env = runner.ENV_FILE.read_text()
    results = []
    try:
        for name, config in selected.items():
            print(f"{name} ({config['scenario']}) ...", flush=True)
            started = time.monotonic()
            clean, saturated, invoices, reason = "", "", "", ""
            try:
                rows = ramp(name, config, original_env)
                clean = str(max((r["rate"] for r in rows if not r["saturated"]), default=""))
                saturated = str(min((r["rate"] for r in rows if r["saturated"]), default=""))
                invoices = str(
                    min((r["rate"] for r in rows if r.get("invoices_pending")), default="")
                )
            except Exception as error:  # noqa: BLE001 - one broken configuration must not stop the others
                reason = str(error) if isinstance(error, Failed) else repr(error)
                path = RESULTS / f"{name.replace('/', '-')}.log"
                runner.capture_logs(path, f"{reason}\n\n{traceback.format_exc()}")
                reason = f"{reason} (logs: {path})"
            finally:
                try:
                    sh([*ALL, "down", "-v", "--remove-orphans"])
                except Failed as error:
                    reason = reason or f"teardown failed: {error}"
            minutes = (time.monotonic() - started) / 60
            results.append((name, clean, saturated, invoices, minutes, reason))
            print(
                f"{name}: last clean {clean}, first saturated {saturated}, first with invoices "
                f"pending {invoices} in {minutes:.0f} min {reason}",
                flush=True,
            )
    finally:
        runner.ENV_FILE.write_text(original_env)

    width = max(len(name) for name, *_ in results)
    print(
        f"\n{'configuration':<{width}}  last clean  first saturated  invoices pending  minutes  "
        "reason"
    )
    for name, clean, saturated, invoices, minutes, reason in results:
        print(
            f"{name:<{width}}  {clean:>10}  {saturated:>15}  {invoices:>16}  {minutes:>7.0f}  "
            f"{reason}"
        )
    sys.exit(1 if any(reason for *_, reason in results) else 0)


if __name__ == "__main__":
    main()
