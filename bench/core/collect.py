"""Results of one run: the k6 summary, Prometheus over the measurement window, and the orders
created in that window from the database."""

from __future__ import annotations

import json
import math
import re
import time
import urllib.parse
import urllib.request
from collections.abc import Callable
from pathlib import Path

STEP_SECONDS = 5
# Three scrapes at the 5 s interval, the shortest window rate() is reliable over
RATE_WINDOW = "15s"
SCRAPE_TIMEOUT_SECONDS = 60
POLL_SECONDS = 1
# Orders still pending after this, counted from the end of the window, count as never finished.
# Long enough for the Celery backlog of E4c's slowest cell above its knee
DRAIN_TIMEOUT_SECONDS = 600

# Every Compose container, the k6 run containers included
CONTAINERS = 'container_label_com_docker_compose_service!=""'


def histogram_mean(metric: str, by: str) -> str:
    grouping = f"sum by ({by}) " if by else "sum "
    total = f"{grouping}(rate({metric}_sum[{RATE_WINDOW}]))"
    count = f"{grouping}(rate({metric}_count[{RATE_WINDOW}]))"
    return f"{total} / {count}"


def hit_ratio() -> str:
    hits = f"sum by (cache) (rate(cache_hits_total[{RATE_WINDOW}]))"
    misses = f"sum by (cache) (rate(cache_misses_total[{RATE_WINDOW}]))"
    return f"{hits} / ({hits} + {misses})"


# Name in the record, query, and the label that tells its series apart (None for one series).
# Histograms are the mean over each RATE_WINDOW, so their max is the worst 15 s, not the worst event
QUERIES: list[tuple[str, str, str | None]] = [
    (
        "cpu",
        (
            f"sum by (name, container_label_com_docker_compose_service) "
            f"(rate(container_cpu_usage_seconds_total{{{CONTAINERS}}}[{RATE_WINDOW}]))"
        ),
        "name",
    ),
    (
        "memory_mib",
        (
            f"sum by (name, container_label_com_docker_compose_service) "
            f"(container_memory_working_set_bytes{{{CONTAINERS}}}) / 1048576"
        ),
        "name",
    ),
    ("consumer_lag", "sum by (consumergroup) (kafka_consumergroup_lag)", "consumergroup"),
    ("queue_depth", 'sum(redis_key_size{instance="redis-broker"})', None),
    ("queue_wait_seconds", histogram_mean("celery_task_queue_wait_seconds", ""), None),
    ("cache_hit_ratio", hit_ratio(), "cache"),
    ("outbox_lag_seconds", histogram_mean("outbox_lag_seconds", "service"), "service"),
    ("event_loop_lag_seconds", histogram_mean("event_loop_lag_seconds", "service"), "service"),
]


def k6_summary(path: Path) -> dict[str, object]:
    data = json.loads(path.read_text())
    record: dict[str, object] = {}
    for key, value in data.items():
        if key in ("scenario", "params"):
            continue
        if key == "endpoints":
            for endpoint, values in value.items():
                flatten(f"k6_{endpoint}", values, record)
        else:
            flatten(f"k6_{key}", value, record)
    return record


def flatten(prefix: str, value: object, record: dict[str, object]) -> None:
    if isinstance(value, dict):
        for key, inner in value.items():
            # p(99) -> p99
            flatten(f"{prefix}_{re.sub(r'[()]', '', key)}", inner, record)
    else:
        record[prefix] = value


def get(prometheus: str, path: str, params: dict[str, str]) -> list[dict]:
    url = f"{prometheus}{path}?{urllib.parse.urlencode(params)}"
    with urllib.request.urlopen(url, timeout=30) as response:
        body = json.load(response)
    if body["status"] != "success":
        raise RuntimeError(f"Prometheus {params.get('query')}: {body.get('error')}")
    return body["data"]["result"]


# The window's last samples exist only once every target has been scraped after it ends
def wait_for_scrape(prometheus: str, end: float) -> None:
    deadline = time.monotonic() + SCRAPE_TIMEOUT_SECONDS
    while True:
        result = get(prometheus, "/api/v1/query", {"query": "min(timestamp(up))"})
        if result and float(result[0]["value"][1]) >= end:
            return
        if time.monotonic() > deadline:
            raise RuntimeError(
                f"Prometheus has not scraped every target {SCRAPE_TIMEOUT_SECONDS} s after the run"
            )
        time.sleep(POLL_SECONDS)


# catalog-1, inventory-3; k6 for every k6 run container, whose names end in a random ID
def series_key(metric: dict[str, str], label: str | None) -> str:
    if label is None:
        return ""
    if label != "name":
        return metric.get(label, "")
    service = metric["container_label_com_docker_compose_service"]
    if service == "k6":
        return "k6"
    number = re.search(r"-(\d+)$", metric["name"])
    return f"{service}-{number.group(1)}" if number else service


def prometheus_window(prometheus: str, start: float, end: float) -> dict[str, object]:
    wait_for_scrape(prometheus, end)
    record: dict[str, object] = {}
    for name, query, label in QUERIES:
        params = {"query": query, "start": str(start), "end": str(end), "step": str(STEP_SECONDS)}
        # Series with the same key (two k6 containers in one window) are added up per timestamp
        values: dict[str, dict[float, float]] = {}
        for series in get(prometheus, "/api/v1/query_range", params):
            key = series_key(series["metric"], label)
            for timestamp, value in series["values"]:
                points = values.setdefault(key, {})
                points[timestamp] = points.get(timestamp, 0.0) + float(value)
        for key, points in sorted(values.items()):
            samples = [value for value in points.values() if not math.isnan(value)]
            column = f"{name}_{key}".rstrip("_").replace("-", "_")
            record[f"{column}_mean"] = sum(samples) / len(samples) if samples else None
            record[f"{column}_max"] = max(samples) if samples else None
    return record


def percentiles(expression: str, condition: str) -> str:
    return (
        "percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP "
        f"(ORDER BY extract(epoch FROM {expression}) * 1000) FILTER (WHERE {condition})"
    )


# {p50,p95,p99} as psql prints an array, empty for no rows
def split_percentiles(prefix: str, text: str, record: dict[str, object]) -> None:
    values = text.strip("{}").split(",") if text else []
    for name, value in zip(("p50", "p95", "p99"), values):
        record[f"{prefix}_{name}"] = round(float(value), 3)


def drain(query: Callable[[str], str], sql: str, end: float) -> float | None:
    """Seconds after the window's end until sql counts nothing, None after DRAIN_TIMEOUT_SECONDS."""
    while True:
        if int(query(sql)) == 0:
            return round(time.time() - end, 1)
        if time.time() - end > DRAIN_TIMEOUT_SECONDS:
            return None
        time.sleep(POLL_SECONDS)


def orders_window(
    query: Callable[[str], str], start: float, end: float, stock_seeded: int, invoices: bool
) -> dict[str, object]:
    """The orders created in [start, end), once each has a final status (and, with invoices, its
    invoice is no longer pending) or DRAIN_TIMEOUT_SECONDS have passed.

    Latencies come from the database's own timestamps, all on one clock: order created, stock
    reserved (reservations), payment recorded (payments), final status set (orders.updated_at).
    """
    window = f"o.created_at >= to_timestamp({start}) AND o.created_at < to_timestamp({end})"
    drained = drain(
        query, f"SELECT count(*) FROM orders o WHERE {window} AND o.status = 'pending'", end
    )
    # The poll starts only after the wait for Prometheus, so it cannot see an earlier drain; the
    # last final status in the window can
    last = query(f"SELECT extract(epoch FROM max(o.updated_at)) FROM orders o WHERE {window}")
    record: dict[str, object] = {
        "orders_drain_seconds": (
            round(max(0.0, float(last) - end), 1) if drained is not None and last else None
        )
    }
    unfinished_invoices = (
        f"FROM orders o LEFT JOIN invoices i ON i.order_id = o.id "
        f"WHERE {window} AND o.status = 'paid' AND (i.id IS NULL OR i.status = 'pending')"
    )
    # invoices have no completion time, so their drain is the poll's, at least the few seconds
    # the wait for Prometheus takes
    if invoices:
        record["invoices_drain_seconds"] = drain(
            query, f"SELECT count(*) {unfinished_invoices}", end
        )
        record["invoices_not_finished"] = int(query(f"SELECT count(*) {unfinished_invoices}"))
        record["invoices_failed"] = int(
            query(
                "SELECT count(*) FROM orders o JOIN invoices i ON i.order_id = o.id "
                f"WHERE {window} AND i.status = 'failed'"
            )
        )

    row = query(f"""
        WITH w AS (
            SELECT o.status, o.created_at, o.updated_at,
                   r.created_at AS reserved_at, p.created_at AS paid_at
            FROM orders o
            LEFT JOIN reservations r ON r.order_id = o.id
            LEFT JOIN payments p ON p.order_id = o.id
            WHERE {window}
        )
        SELECT count(*),
               count(*) FILTER (WHERE status = 'paid'),
               count(*) FILTER (WHERE status = 'rejected'),
               count(*) FILTER (WHERE status = 'pending'),
               count(*) FILTER (WHERE status IN ('paid', 'rejected')
                                AND updated_at < to_timestamp({end})),
               {percentiles("updated_at - created_at", "status = 'paid'")},
               {percentiles("updated_at - created_at", "status = 'rejected'")},
               {percentiles("reserved_at - created_at", "status = 'paid'")},
               {percentiles("paid_at - reserved_at", "status = 'paid'")},
               {percentiles("updated_at - paid_at", "status = 'paid'")}
        FROM w
    """).split("|")
    created, paid, rejected, pending, finished_in_window = (int(value) for value in row[:5])
    record.update(
        {
            "orders_created": created,
            "orders_paid": paid,
            "orders_rejected": rejected,
            # Still pending after the drain: never finished
            "orders_not_finished": pending,
            # Orders that reached a final status within the window, per second: the rate the
            # saga kept up with, where k6's rate is only the rate orders were accepted
            "saga_completed_per_second": round(finished_in_window / (end - start), 2),
        }
    )
    split_percentiles("saga_paid_ms", row[5], record)
    split_percentiles("saga_rejected_ms", row[6], record)
    split_percentiles("stage_reserve_ms", row[7], record)
    split_percentiles("stage_pay_ms", row[8], record)
    split_percentiles("stage_confirm_ms", row[9], record)

    units, negative = query(
        "SELECT sum(stock_quantity + stock_reserved), "
        "count(*) FILTER (WHERE stock_quantity < 0 OR stock_reserved < 0) FROM products"
    ).split("|")
    record["stock_units_seeded"] = stock_seeded
    record["stock_units_after"] = int(units)
    record["stock_consistent"] = int(units) == stock_seeded and int(negative) == 0
    return record
