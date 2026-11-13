"""E6 report: where catalog and orders spend their CPU time, from py-spy flame graphs."""

from __future__ import annotations

from pathlib import Path

from bench.core import report
from bench.core.report import Stat, number

exp = report.load(Path(__file__).parent, "e6")
flags = {entry["name"]: entry["flags"] for entry in exp.matrix["cells"]}
series = [(str(flags[entry]["DB_DRIVER"]), entry) for entry in exp.entries()]
drivers = [name for name, _ in series]
SERVICES = ("catalog", "orders")
TOP = 10
raw = exp.directory / "results" / "raw"


def cell_of(entry: str) -> report.Cell | None:
    return next((cell for (name, _), cell in exp.cells.items() if name == entry), None)


cells = {name: cell_of(entry) for name, entry in series}
planned = {name: cell.planned if cell else 0 for name, cell in cells.items()}


def stat_of(name: str, metric: str) -> Stat | None:
    cell = cells[name]
    return report.stat(cell.values(metric)) if cell else None


report.bar_chart(
    exp,
    "czas_odpowiedzi",
    "Czas odpowiedzi w scenariuszu mieszanym podczas profilowania, według sterownika bazy danych.",
    "Czas odpowiedzi [ms]",
    [
        (
            "",
            drivers,
            [(p, [stat_of(n, f"k6_latency_ms_{p}") for n in drivers]) for p in ("p95", "p99")],
        )
    ],
)
report.bar_chart(
    exp,
    "cpu",
    "Zużycie procesora przez kontenery catalog i orders podczas "
    "profilowania (średnia w oknie pomiaru).",
    "Zużycie CPU [rdzenie]",
    [("", drivers, [(s, [stat_of(n, f"cpu_{s}_1_mean") for n in drivers]) for s in SERVICES])],
)

conclusions = []
for service in SERVICES:
    shares: dict[str, dict[str, list[float]]] = {}
    for name in drivers:
        cell = cells[name]
        for run in cell.runs if cell else []:
            svg = raw / run.get(f"profile_{service}", "")
            if run.get(f"profile_{service}") and svg.exists():
                for function, share in report.self_shares(svg).items():
                    shares.setdefault(function, {}).setdefault(name, []).append(share * 100)
    if not shares:
        continue
    medians = {
        function: max((report.stat(values).median for values in by_driver.values()), default=0.0)
        for function, by_driver in shares.items()
    }
    top = sorted(medians, key=lambda function: (-medians[function], function))[:TOP]
    rows = [
        [
            function,
            *(
                report.cell_text(report.stat(shares[function].get(name, [])), planned[name], 1)
                for name in drivers
            ),
        ]
        for function in top
    ]
    report.table(
        exp,
        f"funkcje_{service}",
        f"Funkcje usługi {service} o największym udziale "
        "własnego czasu (bez wywoływanych funkcji) w próbkach py-spy [%].",
        ["Funkcja", *drivers],
        rows,
    )
    for name in drivers:
        ranked = sorted(
            (
                (function, report.stat(values))
                for function, values in ((f, shares[f].get(name, [])) for f in shares)
                if values
            ),
            key=lambda item: (-item[1].median, item[0]),
        )
        if ranked:
            function, value = ranked[0]
            conclusions.append(
                f"{service}, {name}: najwięcej własnego czasu zajmuje {function} — "
                f"{number(value.median, 1)} % próbek."
            )
p95 = {name: stat_of(name, "k6_latency_ms_p95") for name in drivers}
if len(drivers) == 2 and all(p95.values()):
    a, b = drivers
    conclusions.append(
        f"Czas odpowiedzi p95 podczas profilowania — "
        f"{report.ratio_text(a, p95[a], b, p95[b], 'ms')}."
    )

files = sorted(path.name for path in raw.glob("*.svg")) if raw.exists() else []
notes = ["### Wykresy płomieniowe", ""]
notes += [f"- `results/raw/{name}`" for name in files] or ["Brak plików SVG w results/raw."]

report.write(
    exp,
    "6.8",
    "Profilowanie: gdzie jest wąskie gardło (E6)",
    "W których funkcjach usługi catalog i orders spędzają czas procesora pod obciążeniem bliskim "
    "nasycenia i czy rozkład ten różni się dla sterownika async i sync?",
    conclusions,
    [
        (
            "py-spy wstrzymuje profilowany proces przy każdej próbce, więc czasy odpowiedzi w tym "
            "eksperymencie zawierają narzut profilera i nie są porównywalne z E1."
        ),
        (
            "Profilowane są tylko wątki wykonujące kod; czas poza procesorem (oczekiwanie na "
            "planistę, blokady jądra) z measurements.md wymaga narzędzi perf lub eBPF na serwerze "
            "z Linuksem i nie został zmierzony."
        ),
        (
            "Udział własnego czasu funkcji sumuje wszystkie jej wystąpienia w wykresie; dla funkcji "
            "rekurencyjnych może być zawyżony."
        ),
        "Wykresy płomieniowe są plikami SVG w results/raw i nie trafiają do pracy jako rysunki.",
        "Zbadano jeden poziom obciążenia z jednym procesem Uvicorn.",
    ],
    notes,
)
