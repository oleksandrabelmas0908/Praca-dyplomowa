"""E2 report: the catalog cache, off and with two TTLs."""

from __future__ import annotations

from pathlib import Path

from bench.core import report
from bench.core.report import number, percent

exp = report.load(Path(__file__).parent, "e2")
flags = {entry["name"]: entry["flags"] for entry in exp.matrix["cells"]}


def label(entry: str) -> str:
    if not flags[entry]["CACHE_ENABLED"]:
        return "bez pamięci podręcznej"
    return f"TTL {flags[entry]['CACHE_TTL_SECONDS']} s"


series = [(label(entry), entry) for entry in exp.entries()]
cached = [(name, entry) for name, entry in series if flags[entry]["CACHE_ENABLED"]]
uncached = [(name, entry) for name, entry in series if not flags[entry]["CACHE_ENABLED"]]

report.line_chart(
    exp,
    "p95",
    "Czas odpowiedzi p95 odczytów katalogu bez pamięci podręcznej i z "
    "nią przy dwóch czasach życia wpisów (TTL).",
    "k6_latency_ms_p95",
    "Czas odpowiedzi p95 [ms]",
    series,
    log=True,
)
report.line_chart(
    exp,
    "p99",
    "Czas odpowiedzi p99 odczytów katalogu.",
    "k6_latency_ms_p99",
    "Czas odpowiedzi p99 [ms]",
    series,
    log=True,
)
report.line_chart(
    exp,
    "trafienia",
    "Odsetek trafień w pamięć podręczną dla pojedynczych produktów (średnia w oknie pomiaru).",
    "cache_hit_ratio_product_mean",
    "Trafienia [%]",
    cached,
    scale=100,
)
report.line_chart(
    exp,
    "postgres_cpu",
    "Zużycie procesora przez PostgreSQL (średnia w oknie pomiaru).",
    "cpu_postgres_1_mean",
    "Zużycie CPU [rdzenie]",
    series,
)

report.metric_table(
    exp, "p95", "Czas odpowiedzi p95 odczytów katalogu [ms].", "k6_latency_ms_p95", series
)
report.metric_table(
    exp,
    "trafienia",
    "Odsetek trafień w pamięć podręczną dla pojedynczych produktów [%].",
    "cache_hit_ratio_product_mean",
    cached,
    scale=100,
    digits=1,
)
report.metric_table(
    exp,
    "postgres_cpu",
    "Zużycie procesora przez PostgreSQL [rdzenie].",
    "cpu_postgres_1_mean",
    series,
)

conclusions = []
points = [
    f"{name} {report.saturation_text(exp, entry, report.saturation(exp, entry))}"
    for name, entry in series
    if exp.rates(entry)
]
if points:
    conclusions.append("Nasycenie: " + "; ".join(points) + ".")
for off_name, off in uncached:
    for on_name, on in cached:
        for rate in sorted(set(exp.rates(off)) & set(exp.rates(on))):
            a = exp.stat(off, rate, "k6_latency_ms_p95", off_name)
            b = exp.stat(on, rate, "k6_latency_ms_p95", on_name)
            if a and b:
                conclusions.append(
                    f"{number(rate, 0)} żąd./s, p95 — {report.ratio_text(off_name, a, on_name, b, 'ms')}."
                )
        db_off = [exp.stat(off, rate, "cpu_postgres_1_mean", "CPU") for rate in exp.rates(off)]
        db_on = [exp.stat(on, rate, "cpu_postgres_1_mean", "CPU") for rate in exp.rates(on)]
        if db_off and db_on and db_off[-1] and db_on[-1]:
            conclusions.append(
                f"Zużycie CPU PostgreSQL przy najwyższym obciążeniu — "
                f"{report.ratio_text(off_name, db_off[-1], on_name, db_on[-1], 'rdzenia')}."
            )
for name, entry in cached:
    ratios = [
        exp.stat(entry, rate, "cache_hit_ratio_product_mean", name) for rate in exp.rates(entry)
    ]
    ratios = [value for value in ratios if value]
    if ratios:
        low = min(value.median for value in ratios)
        high = max(value.median for value in ratios)
        conclusions.append(
            f"{name}: mediana odsetka trafień od {percent(low)} do {percent(high)} w badanym "
            "zakresie obciążeń."
        )

report.write(
    exp,
    "6.2",
    "Pamięć podręczna katalogu (E2)",
    "Jak bardzo pamięć podręczna przed odczytami katalogu zmienia czas odpowiedzi, przepustowość i "
    "obciążenie bazy danych oraz jak czas życia wpisów wpływa na odsetek trafień?",
    conclusions,
    [
        (
            "Odsetek trafień zależy od rozkładu żądanych identyfikatorów (rozkład potęgowy w "
            "bench/scenarios/common.js) tak samo jak od czasu życia wpisów; wynik dotyczy tego "
            "rozkładu."
        ),
        (
            "Pamięć podręczna ma ograniczony rozmiar z polityką allkeys-lru, więc mieści tylko część "
            "katalogu; przy nieograniczonej pamięci każdy odczyt po rozgrzewce byłby trafieniem."
        ),
        (
            "Każdy przebieg zaczyna od pustej pamięci podręcznej; rozgrzewka ją wypełnia, ale przy "
            "krótkim TTL wpisy wygasają także w trakcie pomiaru."
        ),
        (
            "Wpisy list nie są unieważniane przy zmianie produktu, tylko wygasają; scenariusz nie "
            "zmienia produktów, więc nie mierzy kosztu nieaktualnych danych."
        ),
        "Odsetek trafień pochodzi z liczników usługi catalog z jednym procesem Uvicorn.",
    ],
)
