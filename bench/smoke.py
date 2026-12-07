"""Boots every configuration the experiments measure and proves an order still flows through it.

The configurations are the distinct flag sets in bench/experiments/*/matrix.yaml. Per configuration:
.env with its flags, docker compose down -v, make up OBS=false, wait until every container is
healthy, make seed, the runner's flag checks, one order that must end paid and one that must end
rejected, the stock totals, docker compose down -v. Under kafka POST /orders answers pending and
the order is polled; under http the answer carries the final status.

A failing configuration's logs go to bench/results/smoke/<name>.log and the loop goes on. .env is
restored at the end, and the stack is left down. Exits 1 if any configuration failed.
Usage: make smoke, or make smoke ENTRY=<name> with a name from the summary table.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import traceback
from pathlib import Path

import yaml

from bench.core import runner
from bench.core.runner import ALL, Failed, env_value, psql, sh

EXPERIMENTS = Path("bench/experiments")
LOGS = Path("bench/results/smoke")
ORDER_TIMEOUT_SECONDS = 30


# One name per distinct flag set: the first <experiment>/<cell> that uses it
def configurations() -> dict[str, dict[str, str]]:
    found: dict[str, dict[str, str]] = {}
    for path in sorted(EXPERIMENTS.glob("*/matrix.yaml")):
        for cell in yaml.safe_load(path.read_text())["cells"]:
            flags = {key: env_value(value) for key, value in cell["flags"].items()}
            if flags not in found.values():
                found[f"{path.parent.name}/{cell['name']}"] = flags
    return found


def place_order(product_id: str) -> dict:
    body = json.dumps({"customer_id": 1, "lines": [{"product_id": int(product_id), "quantity": 1}]})
    status, text = runner.request(runner.container("orders"), "POST", "/orders", body)
    if status != 201:
        raise Failed(f"POST /orders for product {product_id} answered {status}")
    return json.loads(text)


def check_order(flags: dict[str, str], product_id: str, expected: str) -> None:
    order = place_order(product_id)
    if flags["TRANSPORT"] == "kafka":
        if order["status"] != "pending":
            raise Failed(f"order {order['id']} answered {order['status']}, under kafka pending")
        deadline = time.monotonic() + ORDER_TIMEOUT_SECONDS
        while order["status"] == "pending":
            if time.monotonic() > deadline:
                raise Failed(f"order {order['id']} still pending after {ORDER_TIMEOUT_SECONDS} s")
            time.sleep(0.2)
            _, text = runner.request(runner.container("orders"), "GET", f"/orders/{order['id']}")
            order = json.loads(text)
    if order["status"] != expected:
        raise Failed(
            f"order {order['id']} for product {product_id} {order['status']}, expected {expected}"
        )


def check_stock(seeded: int) -> None:
    total, negative = psql(
        "SELECT sum(stock_quantity + stock_reserved), "
        "count(*) FILTER (WHERE stock_quantity < 0 OR stock_reserved < 0) FROM products"
    ).split("|")
    if int(total) != seeded or int(negative):
        raise Failed(f"stock {total} units, seeded {seeded}, {negative} products negative")


def smoke(original_env: str, flags: dict[str, str]) -> None:
    runner.write_env(original_env, flags)
    sh([*ALL, "down", "-v", "--remove-orphans"])
    sh(["make", "up", "OBS=false"], timeout=runner.UP_TIMEOUT_SECONDS)
    runner.wait_healthy()
    sh(["make", "seed"], timeout=runner.UP_TIMEOUT_SECONDS)
    seeded = int(psql("SELECT sum(stock_quantity + stock_reserved) FROM products"))
    runner.check_flags(flags)
    in_stock = psql("SELECT id FROM products WHERE stock_quantity >= 1 ORDER BY id LIMIT 1")
    no_stock = psql("SELECT id FROM products WHERE stock_quantity = 0 ORDER BY id LIMIT 1")
    check_order(flags, in_stock, "paid")
    check_order(flags, no_stock, "rejected")
    check_stock(seeded)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("entry", nargs="?", help="run only this configuration")
    args = parser.parse_args()

    selected = configurations()
    if args.entry:
        selected = {name: flags for name, flags in selected.items() if name == args.entry}
        if not selected:
            sys.exit(f"no configuration {args.entry}")

    original_env = runner.ENV_FILE.read_text()
    results = []
    try:
        for name, flags in selected.items():
            print(f"{name} ...", flush=True)
            started = time.monotonic()
            reason = ""
            try:
                smoke(original_env, flags)
            except Exception as error:  # noqa: BLE001 - one broken configuration must not stop the others
                reason = str(error) if isinstance(error, Failed) else repr(error)
                LOGS.mkdir(parents=True, exist_ok=True)
                path = LOGS / f"{name.replace('/', '-')}.log"
                runner.capture_logs(path, f"{reason}\n\n{traceback.format_exc()}")
                reason = f"{reason} (logs: {path})"
            finally:
                try:
                    sh([*ALL, "down", "-v", "--remove-orphans"])
                except Failed as error:
                    reason = reason or f"teardown failed: {error}"
            seconds = time.monotonic() - started
            results.append((name, "FAIL" if reason else "PASS", seconds, reason))
            print(f"{name} {results[-1][1]} in {seconds:.0f} s {reason}", flush=True)
    finally:
        runner.ENV_FILE.write_text(original_env)

    width = max(len(name) for name, *_ in results)
    print(f"\n{'configuration':<{width}}  result  duration  reason")
    for name, result, seconds, reason in results:
        print(f"{name:<{width}}  {result:<6}  {seconds:>6.0f} s  {reason}")
    sys.exit(1 if any(result == "FAIL" for _, result, _, _ in results) else 0)


if __name__ == "__main__":
    main()
