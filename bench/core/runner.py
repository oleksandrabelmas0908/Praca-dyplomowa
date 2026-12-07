"""One measured run, the same sequence for every experiment.

Write the flags to .env, docker compose down -v, make up (Postgres and Kafka, migrations, topics,
then the services), poll until every container is healthy, make seed, check that every flag took
effect, a warm-up k6 run, the measured k6 run with the experiment's function alongside it, the
k6 summary and Prometheus over the measured window, docker compose down -v. .env is restored and
the stack taken down whatever happens; on a fault the container logs are written first.
"""

from __future__ import annotations

import json
import os
import platform
import re
import subprocess
import threading
import time
import traceback
from collections.abc import Callable
from datetime import datetime
from pathlib import Path

from bench.core import collect

ENV_FILE = Path(".env")
APP = ["docker", "compose", "-f", "infra/docker-compose.yml", "--project-directory", "."]
# Both files, as make down, so monitoring containers go too
ALL = [*APP[:4], "-f", "infra/docker-compose.obs.yml", *APP[4:]]
TOPICS = ["order.created", "inventory.reserved", "inventory.rejected", "payment.completed"]
HTTP_SERVICES = ["catalog", "orders", "inventory", "payments", "billing"]

COMMAND_TIMEOUT_SECONDS = 120
# make up builds the images
UP_TIMEOUT_SECONDS = 600
HEALTHY_TIMEOUT_SECONDS = 180
# On top of a k6 run's duration: VU creation, setup, and up to 30 s gracefulStop
K6_TIMEOUT_EXTRA_SECONDS = 120
POLL_SECONDS = 1
# Consumers join their group a few seconds after a container turns healthy
GROUP_JOIN_SECONDS = 15
# Share of requests that failed or were dropped above which a run is invalid: the 5xx alert
# threshold from TASK-27
MAX_FAILED_SHARE = 0.05

# Runs inside a container: every process with its parent, command line and whether psycopg2's
# C extension is mapped into it
PROCESSES = """
import json, os
processes = []
for pid in filter(str.isdigit, os.listdir("/proc")):
    try:
        cmdline = open(f"/proc/{pid}/cmdline", "rb").read().replace(b"\\0", b" ").decode()
        ppid = int(open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()[1])
        psycopg = "_psycopg" in open(f"/proc/{pid}/maps").read()
    except OSError:
        continue
    processes.append({"pid": int(pid), "ppid": ppid, "cmdline": cmdline, "psycopg": psycopg})
print(json.dumps(processes))
"""

# Runs inside a container: method, path and optional body of a request to the service itself,
# prints the status and the body
REQUEST = """
import sys, urllib.error, urllib.request
body = sys.argv[3].encode() if len(sys.argv) > 3 else None
request = urllib.request.Request("http://localhost:8000" + sys.argv[2], body,
                                 {"content-type": "application/json"}, method=sys.argv[1])
try:
    with urllib.request.urlopen(request, timeout=5) as response:
        print(response.status, response.read().decode())
except urllib.error.HTTPError as error:
    print(error.code, "{}")
"""


class Failed(Exception):
    pass


def read_env() -> dict[str, str]:
    env = {}
    for line in ENV_FILE.read_text().splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            key, value = line.split("=", 1)
            env[key.strip()] = value.strip()
    return env


def env_value(value: object) -> str:
    return str(value).lower() if isinstance(value, bool) else str(value)


def write_env(original: str, flags: dict[str, str]) -> None:
    text = original
    for key, value in flags.items():
        line = f"{key}={value}"
        text, replaced = re.subn(rf"^{key}=.*$", line, text, flags=re.MULTILINE)
        if not replaced:
            text = text.rstrip("\n") + f"\n{line}\n"
    ENV_FILE.write_text(text)


# Compose prefers shell variables over .env, so variables a calling make exported from the old
# .env would win over the rewritten file in every docker compose call
def child_environment() -> dict[str, str]:
    dropped = set(read_env()) | {"MAKEFLAGS", "MFLAGS", "MAKELEVEL"}
    return {key: value for key, value in os.environ.items() if key not in dropped}


CHILD_ENV = child_environment()


# stdout only, so that Compose's warnings on stderr cannot end up in JSON it prints
def sh(args: list[str], timeout: float = COMMAND_TIMEOUT_SECONDS) -> str:
    try:
        result = subprocess.run(
            args,
            check=False,
            capture_output=True,
            text=True,
            timeout=timeout,
            env=CHILD_ENV,
        )
    except subprocess.TimeoutExpired:
        raise Failed(f"{command(args)} timed out after {timeout:.0f} s") from None
    if result.returncode != 0:
        lines = [
            line
            for line in (result.stdout + result.stderr).splitlines()
            if line.strip()
            and not line.startswith("make: ***")
            and "variable is not set" not in line
        ]
        last = lines[-1].strip() if lines else "no output"
        raise Failed(f"{command(args)} exited {result.returncode}: {last}")
    return result.stdout


def command(args: list[str]) -> str:
    for prefix in (ALL, APP):
        if args[: len(prefix)] == prefix:
            args = ["docker compose", *args[len(prefix) :]]
    return " ".join(args)[:80]


def containers(service: str) -> list[str]:
    return sorted(sh([*APP, "ps", "--format", "{{.Name}}", service]).split())


# docker compose ps lists only running containers, so a stopped service has none
def container(service: str) -> str:
    found = containers(service)
    if not found:
        raise Failed(f"no running {service} container")
    return found[0]


def psql(sql: str) -> str:
    env = read_env()
    return sh(
        [*APP, "exec", "-T", "postgres", "psql", "-U", env["POSTGRES_USER"],
         "-d", env["POSTGRES_DB"], "-At", "-c", sql]
    ).strip()  # fmt: skip


# .env keys that are not part of a configuration: credentials, ports, logging, addresses
NOT_CONSTANTS = {"LOG_LEVEL", "ENV", "OBS", "POSTGRES_DB", "KAFKA_BOOTSTRAP_SERVERS"}


# Everything else in .env and every container's limits as Compose resolved them, recorded with
# each run because .env and the Compose files may change between the run and its analysis
def configuration(flags: dict[str, str]) -> dict[str, object]:
    record: dict[str, object] = {
        f"const_{key}": value
        for key, value in sorted(read_env().items())
        if key not in flags
        and key not in NOT_CONSTANTS
        and not any(word in key for word in ("PASSWORD", "USER", "PORT"))
    }
    config = json.loads(sh([*ALL, "--profile", "k6", "config", "--format", "json"]))
    for name, service in sorted(config["services"].items()):
        if "cpus" in service:
            record[f"limit_{name}_cpus"] = service["cpus"]
        if "mem_limit" in service:
            record[f"limit_{name}_memory_mib"] = int(service["mem_limit"]) // 2**20
    return record


# Where the run took place, for the configuration section of a report
def environment() -> dict[str, object]:
    info = json.loads(sh(["docker", "info", "--format", "{{json .}}"]))
    return {
        "env_host": platform.platform(),
        "env_docker_version": info["ServerVersion"],
        "env_docker_os": info["OperatingSystem"],
        "env_docker_cpus": info["NCPU"],
        "env_docker_memory_gib": round(info["MemTotal"] / 2**30, 1),
        "env_code_version": sh(["git", "rev-parse", "--short", "HEAD"]).strip(),
        # Files of the measured system that differ from that commit, empty when none do
        "env_code_changed": " ".join(
            line[3:]
            for line in sh(["git", "status", "--porcelain", "--", *SYSTEM_CODE]).splitlines()
        ),
    }


SYSTEM_CODE = ["catalog", "orders", "inventory", "payments", "billing", "shared", "infra",
               "migrations", "pyproject.toml", ".env.example"]  # fmt: skip
# What runs the containers rather than competing with them: Docker Desktop's processes and its VM
# on macOS; on Linux the Docker and containerd daemons, and the containers' processes by cgroup
DOCKER_PROCESSES = ("docker", "containerd", "virtualization", "vpnkit")


# Linux only: CPU seconds so far of every process outside Docker, by PID, with its name
def other_cpu_seconds() -> dict[int, tuple[str, float]]:
    ticks = os.sysconf("SC_CLK_TCK")
    found = {}
    for proc in Path("/proc").iterdir():
        if not proc.name.isdigit():
            continue
        try:
            # Kernel threads have no command line
            if not (proc / "cmdline").read_bytes():
                continue
            cgroup = (proc / "cgroup").read_text()
            stat = (proc / "stat").read_text()
        except OSError:
            continue  # exited meanwhile
        name = stat[stat.index("(") + 1 : stat.rindex(")")]
        if any(word in cgroup or word in name.lower() for word in DOCKER_PROCESSES):
            continue
        # utime and stime, fields 14 and 15 of /proc/<pid>/stat, counted from the state, field 3
        fields = stat[stat.rindex(")") + 2 :].split()
        found[int(proc.name)] = (name, (int(fields[11]) + int(fields[12])) / ticks)
    return found


# Host processes outside Docker share the host's CPUs with the containers. On macOS: ps's %CPU as
# the measured run ends, which decays over about a minute, so it covers the end of the window. On
# Linux ps's %CPU is the average over a process's whole life, so before is other_cpu_seconds() from
# the start of the window and the result is the CPU each process used during it; a process that
# exits during the window is missed
def host_load(before: dict[int, tuple[str, float]] | None, seconds: float) -> dict[str, object]:
    others = []
    if before is None:
        for line in sh(["ps", "-A", "-o", "%cpu=,comm="]).splitlines():
            cpu, _, path = line.strip().partition(" ")
            if not any(word in path.lower() for word in DOCKER_PROCESSES):
                others.append((float(cpu.replace(",", ".")), Path(path.strip()).name))
    else:
        for pid, (name, cpu_seconds) in other_cpu_seconds().items():
            used = cpu_seconds - before.get(pid, (name, 0.0))[1]
            others.append((max(0.0, 100 * used / seconds), name))
    others.sort(reverse=True)
    return {
        "env_host_load_1m": round(os.getloadavg()[0], 2),
        "env_host_other_cpu": round(sum(cpu for cpu, _ in others) / 100, 2),
        "env_host_top_other": " ".join(f"{name}:{cpu:.1f}%" for cpu, name in others[:3]),
    }


def wait_healthy() -> None:
    deadline = time.monotonic() + HEALTHY_TIMEOUT_SECONDS
    while True:
        output = sh([*ALL, "ps", "--all", "--format", "json"])
        rows = [json.loads(line) for line in output.splitlines() if line.strip()]
        exited = [row for row in rows if row["State"] != "running"]
        if exited:
            row = exited[0]
            raise Failed(f"{row['Name']} {row['State']} with code {row['ExitCode']}")
        waiting = [row for row in rows if row["Health"] != "healthy"]
        if rows and not waiting:
            return
        if time.monotonic() > deadline:
            names = ", ".join(f"{row['Name']} {row['Health'] or 'no health'}" for row in waiting)
            raise Failed(f"not healthy after {HEALTHY_TIMEOUT_SECONDS} s: {names}")
        time.sleep(POLL_SECONDS)


def request(container: str, method: str, path: str, body: str | None = None) -> tuple[int, str]:
    args = ["docker", "exec", container, "python", "-c", REQUEST, method, path]
    status, text = sh([*args, body] if body is not None else args).split(" ", 1)
    return int(status), text


def processes(container: str) -> list[dict]:
    return json.loads(sh(["docker", "exec", container, "python", "-c", PROCESSES]))


# With --workers 1 Uvicorn serves from its own process, above that from spawned children
def uvicorn_workers(container: str) -> list[dict]:
    found = processes(container)
    children = [
        process
        for process in found
        if process["ppid"] == 1
        and "multiprocessing" in process["cmdline"]
        and "resource_tracker" not in process["cmdline"]
    ]
    return children or [process for process in found if process["pid"] == 1]


def kafka_tool(tool: str, *args: str) -> str:
    return sh(
        ["docker", "exec", "-e", "KAFKA_HEAP_OPTS=-Xmx128m", container("kafka"),
         f"/opt/kafka/bin/{tool}", "--bootstrap-server", "localhost:9092", *args]
    )  # fmt: skip


def group_members() -> dict[str, int]:
    members: dict[str, int] = {}
    output = kafka_tool("kafka-consumer-groups.sh", "--describe", "--all-groups", "--members")
    for line in output.splitlines():
        fields = line.split()
        if fields and fields[0] != "GROUP" and not line.startswith("Consumer group"):
            members[fields[0]] = members.get(fields[0], 0) + 1
    return members


def check_db_driver(flags: dict[str, str]) -> str | None:
    observed = []
    for service in ("catalog", "orders"):
        for name in containers(service):
            for worker in uvicorn_workers(name):
                driver = "sync" if worker["psycopg"] else "async"
                if driver != flags["DB_DRIVER"]:
                    observed.append(f"{name} {driver}")
    return ", ".join(observed) or None


def check_uvicorn_workers(flags: dict[str, str]) -> str | None:
    observed = []
    for service in HTTP_SERVICES:
        for name in containers(service):
            count = len(uvicorn_workers(name))
            if count != int(flags["UVICORN_WORKERS"]):
                observed.append(f"{name} {count}")
    return ", ".join(observed) or None


def cache_ttl() -> int | None:
    catalog = container("catalog")
    status, text = request(catalog, "GET", "/catalog/products?limit=1")
    if status != 200:
        raise Failed(f"GET /catalog/products answered {status}")
    product_id = json.loads(text)["items"][0]["id"]
    key = f"product:{product_id}"
    redis = ["docker", "exec", container("redis-cache"), "redis-cli"]
    sh([*redis, "DEL", key])
    request(catalog, "GET", f"/catalog/products/{product_id}")
    ttl = int(sh([*redis, "TTL", key]))
    # -2: no such key
    return None if ttl == -2 else ttl


def check_cache(flags: dict[str, str]) -> list[tuple[str, str]]:
    ttl = cache_ttl()
    if flags["CACHE_ENABLED"] == "false":
        return [] if ttl is None else [("CACHE_ENABLED", "product cached")]
    if ttl is None:
        return [("CACHE_ENABLED", "product not cached")]
    configured = int(flags["CACHE_TTL_SECONDS"])
    # The TTL counts down from when the entry was written, a second or two ago at most
    if not configured - 5 <= ttl <= configured:
        return [("CACHE_TTL_SECONDS", f"TTL {ttl}")]
    return []


def check_transport(flags: dict[str, str]) -> str | None:
    http_transport = flags["TRANSPORT"] == "http"
    observed = []
    for service, path in (("inventory", "/reservations"), ("payments", "/payments")):
        for name in containers(service):
            status, _ = request(name, "POST", path, "{}")
            # An empty body fails validation (422) where the route exists, 404 where it does not
            if status != (422 if http_transport else 404):
                observed.append(f"{name} POST {path} {status}")
    deadline = time.monotonic() + GROUP_JOIN_SECONDS
    while True:
        members = group_members()
        consuming = {group: members.get(group, 0) for group in ("orders", "inventory", "payments")}
        wrong = [
            f"group {group} {count} members"
            for group, count in consuming.items()
            if (count > 0) == http_transport
        ]
        if not wrong or time.monotonic() > deadline:
            break
        time.sleep(2)
    return ", ".join(observed + wrong) or None


def check_partitions(flags: dict[str, str]) -> str | None:
    output = kafka_tool("kafka-topics.sh", "--describe")
    pattern = r"^Topic: (\S+)\s+TopicId: \S+\s+PartitionCount: (\d+)"
    counts = dict(re.findall(pattern, output, re.MULTILINE))
    wrong = [
        f"{topic} {counts.get(topic, 'missing')}"
        for topic in TOPICS
        if counts.get(topic) != flags["KAFKA_PARTITIONS"]
    ]
    return ", ".join(wrong) or None


def check_replicas(flags: dict[str, str], service: str) -> str | None:
    count = len(containers(service))
    flag = f"{service.upper().replace('-', '_')}_REPLICAS"
    return None if count == int(flags[flag]) else f"{count} containers"


def check_celery_concurrency(flags: dict[str, str]) -> str | None:
    observed = []
    for name in containers("billing-worker"):
        count = sum(
            1
            for process in processes(name)
            if process["ppid"] == 1 and "celery" in process["cmdline"]
        )
        if count != int(flags["CELERY_CONCURRENCY"]):
            observed.append(f"{name} {count} pool children")
    return ", ".join(observed) or None


def check_flags(flags: dict[str, str]) -> None:
    mismatches = [
        ("DB_DRIVER", check_db_driver(flags)),
        ("UVICORN_WORKERS", check_uvicorn_workers(flags)),
        *check_cache(flags),
        ("TRANSPORT", check_transport(flags)),
        ("KAFKA_PARTITIONS", check_partitions(flags)),
        ("INVENTORY_REPLICAS", check_replicas(flags, "inventory")),
        ("PAYMENTS_REPLICAS", check_replicas(flags, "payments")),
        ("BILLING_WORKER_REPLICAS", check_replicas(flags, "billing-worker")),
        ("CELERY_CONCURRENCY", check_celery_concurrency(flags)),
    ]
    wrong = [f"{flag}={flags[flag]} but {observed}" for flag, observed in mismatches if observed]
    if wrong:
        raise Failed("flag not applied: " + "; ".join(wrong))


def k6(scenario: str, params: dict[str, float], output: Path) -> None:
    args = [*APP, "run", "--rm", "-T", "k6", "run", "-q"]
    for key, value in params.items():
        args += ["-e", f"{key}={value}"]
    args.append(f"scenarios/{scenario}")
    timeout = params["DURATION"] + K6_TIMEOUT_EXTRA_SECONDS
    with output.open("w") as stdout:
        try:
            result = subprocess.run(
                args,
                check=False,
                stdout=stdout,
                stderr=subprocess.PIPE,
                text=True,
                timeout=timeout,
                env=CHILD_ENV,
            )
        except subprocess.TimeoutExpired:
            raise Failed(f"k6 {scenario} timed out after {timeout:.0f} s") from None
    if result.returncode != 0:
        lines = [line for line in result.stderr.splitlines() if "variable is not set" not in line]
        last = lines[-1] if lines else "no output"
        raise Failed(f"k6 {scenario} exited {result.returncode}: {last}")


# The experiment's function runs in a thread from the start of the measured k6 run, about a
# second before its first request. An exception in it fails the run
def measure(
    scenario: str, params: dict[str, float], output: Path, during: Callable[[], None] | None
) -> None:
    errors: list[BaseException] = []

    def target() -> None:
        assert during is not None
        try:
            during()
        except BaseException as error:  # noqa: BLE001 - re-raised in the main thread
            errors.append(error)

    thread = threading.Thread(target=target, daemon=True) if during else None
    if thread:
        thread.start()
    k6(scenario, params, output)
    if thread:
        thread.join(COMMAND_TIMEOUT_SECONDS)
        if thread.is_alive():
            raise Failed(
                f"during function still running {COMMAND_TIMEOUT_SECONDS} s after k6 ended"
            )
        if errors:
            raise Failed(f"during function failed: {errors[0]!r}") from errors[0]


# Every order k6 got a 2xx for, warm-up included, must be a row: the database starts empty and
# nothing else places orders. A failed request can leave a row too (under http the order is written
# before the chain fails), so with failures a missing row can be hidden by such a row
def lost_orders(warmup: Path, k6_results: dict[str, object]) -> dict[str, object]:
    accepted = int(k6_results["k6_order_count"]) - int(k6_results["k6_order_errors"])  # type: ignore[call-overload]
    if warmup.exists():
        order = json.loads(warmup.read_text())["endpoints"]["order"]
        accepted += int(order["count"]) - int(order["errors"])
    rows = int(psql("SELECT count(*) FROM orders"))
    return {
        "orders_accepted": accepted,
        "orders_in_db": rows,
        "orders_lost": max(0, accepted - rows),
    }


def capture_logs(path: Path, reason: str) -> None:
    try:
        logs = sh([*ALL, "logs", "--no-color", "--timestamps"], timeout=300)
    except Failed as error:
        logs = f"docker compose logs failed: {error}\n"
    path.write_text(f"{reason}\n\n{logs}")


def run(
    name: str,
    flags: dict[str, object],
    scenario: str,
    params: dict[str, float],
    raw_dir: Path,
    logs_dir: Path,
    during: Callable[[], None] | None = None,
    max_failed_share: float = MAX_FAILED_SHARE,
) -> dict[str, object]:
    """One run of scenario (a file in bench/scenarios) against the configuration flags.

    params are the scenario's k6 parameters: WARMUP is the length of the warm-up run, DURATION of
    the measured run. Writes <name>.warmup.json and <name>.k6.json to raw_dir, and <name>.log to
    logs_dir on a fault or an invalid run. Returns the parameters, the k6 results, the
    Prometheus results and, for scenarios with orders, the orders of the measured window from
    the database once they have reached a final status, in one flat record. A run with more
    than max_failed_share of its requests failed or dropped is returned with valid False; any
    other fault raises Failed after the logs are written. E4a raises max_failed_share, because
    failures are what it measures.
    """
    flags = {key: env_value(value) for key, value in flags.items()}
    raw_dir.mkdir(parents=True, exist_ok=True)
    logs_dir.mkdir(parents=True, exist_ok=True)
    log = logs_dir / f"{name}.log"
    original_env = ENV_FILE.read_text()
    try:
        write_env(original_env, flags)
        sh([*ALL, "down", "-v", "--remove-orphans"])
        sh(["make", "up", "OBS=true"], timeout=UP_TIMEOUT_SECONDS)
        wait_healthy()
        sh(["make", "seed"], timeout=UP_TIMEOUT_SECONDS)
        stock_seeded = int(psql("SELECT sum(stock_quantity + stock_reserved) FROM products"))
        check_flags(flags)

        if params["WARMUP"] > 0:
            warmup = {**params, "WARMUP": 0, "DURATION": params["WARMUP"]}
            k6(scenario, warmup, raw_dir / f"{name}.warmup.json")
        summary = raw_dir / f"{name}.k6.json"
        before = other_cpu_seconds() if platform.system() == "Linux" else None
        measure_started = time.monotonic()
        measure(scenario, {**params, "WARMUP": 0}, summary, during)
        host = host_load(before, time.monotonic() - measure_started)

        k6_results = collect.k6_summary(summary)
        # Python 3.9 on the host does not read the Z suffix
        started_at = str(k6_results["k6_started_at"]).replace("Z", "+00:00")
        start = datetime.fromisoformat(started_at).timestamp()
        end = start + float(k6_results["k6_total_seconds"])  # type: ignore[arg-type]
        prometheus = f"http://localhost:{read_env()['PROMETHEUS_PORT']}"
        record: dict[str, object] = {
            "name": name,
            "scenario": scenario,
            **flags,
            **params,
            "valid": True,
            "invalid_reason": "",
            **k6_results,
            **collect.prometheus_window(prometheus, start, end),
            **configuration(flags),
            **environment(),
            **host,
        }
        # Only scenarios that send orders; billing makes invoices only under kafka
        if "k6_order_count" in k6_results:
            invoices = flags["TRANSPORT"] == "kafka"
            record.update(collect.orders_window(psql, start, end, stock_seeded, invoices))
            record.update(lost_orders(raw_dir / f"{name}.warmup.json", k6_results))
        # A dropped request was never sent because every VU was stuck, as when a container is
        # down: the system did not serve it either
        errors = int(k6_results["k6_errors"])  # type: ignore[call-overload]
        dropped = int(k6_results["k6_dropped_iterations"])  # type: ignore[call-overload]
        attempted = int(k6_results["k6_count"]) + dropped  # type: ignore[call-overload]
        failed_share = (errors + dropped) / attempted if attempted else 1.0
        record["failed_share"] = failed_share
        if failed_share > max_failed_share:
            record["valid"] = False
            record["invalid_reason"] = (
                f"{failed_share:.1%} of requests failed or dropped, above {max_failed_share:.0%}"
            )
            capture_logs(log, f"invalid: {record['invalid_reason']}")
        return record
    except Exception as error:
        reason = str(error) if isinstance(error, Failed) else repr(error)
        capture_logs(log, f"{reason}\n\n{traceback.format_exc()}")
        raise Failed(f"{name}: {reason} (logs: {log})") from error
    finally:
        try:
            sh([*ALL, "down", "-v", "--remove-orphans"])
        finally:
            ENV_FILE.write_text(original_env)
