"""Results of one run: the k6 summary, and Prometheus over the measurement window."""

from __future__ import annotations

import json
import math
import re
import time
import urllib.parse
import urllib.request
from pathlib import Path

STEP_SECONDS = 5
# Three scrapes at the 5 s interval, the shortest window rate() is reliable over
RATE_WINDOW = "15s"
SCRAPE_TIMEOUT_SECONDS = 60
POLL_SECONDS = 1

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
        f"sum by (name, container_label_com_docker_compose_service) "
        f"(rate(container_cpu_usage_seconds_total{{{CONTAINERS}}}[{RATE_WINDOW}]))",
        "name",
    ),
    (
        "memory_mib",
        f"sum by (name, container_label_com_docker_compose_service) "
        f"(container_memory_working_set_bytes{{{CONTAINERS}}}) / 1048576",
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
