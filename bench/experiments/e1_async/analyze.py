"""E1 report: async vs sync handlers and the number of Uvicorn workers."""

from __future__ import annotations

from pathlib import Path

from bench.core import report
from bench.core.report import number

exp = report.load(Path(__file__).parent, "e1")
catalog = exp.entries("catalog.js")
mixed = exp.entries("mixed.js")


def label(entry: str) -> str:
    return entry.removeprefix("mixed-")


catalog_series = [(label(entry), entry) for entry in catalog]
mixed_series = [(label(entry), entry) for entry in mixed]
CONFIG = "pamięć podręczna wyłączona"

report.line_chart(
    exp,
    "katalog_p95",
    f"Czas odpowiedzi p95 odczytów katalogu dla sterowników async i sync przy różnej "
    f"liczbie procesów Uvicorn ({CONFIG}).",
    "k6_latency_ms_p95",
    "Czas odpowiedzi p95 [ms]",
    catalog_series,
    log=True,
)
report.line_chart(
    exp,
    "katalog_p99",
    f"Czas odpowiedzi p99 odczytów katalogu dla sterowników async i sync ({CONFIG}).",
    "k6_latency_ms_p99",
    "Czas odpowiedzi p99 [ms]",
    catalog_series,
    log=True,
)
report.line_chart(
    exp,
    "katalog_przepustowosc",
    "Osiągnięta przepustowość odczytów katalogu na tle obciążenia zadanego.",
    "k6_rate_per_second",
    "Przepustowość [żąd./s]",
    catalog_series,
    diagonal=True,
)
report.line_chart(
    exp,
    "katalog_cpu",
    "Zużycie procesora przez kontener catalog (średnia w oknie pomiaru).",
    "cpu_catalog_1_mean",
    "Zużycie CPU [rdzenie]",
    catalog_series,
)
report.line_chart(
    exp,
    "mieszany_p95",
    "Czas odpowiedzi p95 wszystkich żądań w scenariuszu mieszanym (odczyty i zamówienia).",
    "k6_latency_ms_p95",
    "Czas odpowiedzi p95 [ms]",
    mixed_series,
    log=True,
)
report.line_chart(
    exp,
    "mieszany_zamowienia_p95",
    "Czas odpowiedzi p95 żądań POST /orders w scenariuszu mieszanym.",
    "k6_order_latency_ms_p95",
    "Czas odpowiedzi p95 [ms]",
    mixed_series,
    log=True,
)

report.metric_table(
    exp,
    "katalog_p95",
    "Czas odpowiedzi p95 odczytów katalogu [ms].",
    "k6_latency_ms_p95",
    catalog_series,
)
report.metric_table(
    exp,
    "katalog_przepustowosc",
    "Osiągnięta przepustowość odczytów katalogu [żąd./s].",
    "k6_rate_per_second",
    catalog_series,
    digits=0,
)
report.metric_table(
    exp,
    "mieszany_p95",
    "Czas odpowiedzi p95 w scenariuszu mieszanym [ms].",
    "k6_latency_ms_p95",
    mixed_series,
)

conclusions = []
for scenario, series in (
    ("odczyty katalogu", catalog_series),
    ("scenariusz mieszany", mixed_series),
):
    if not series:
        continue
    points = [
        f"{name} {report.saturation_text(exp, entry, report.saturation(exp, entry))}"
        for name, entry in series
        if exp.rates(entry)
    ]
    if points:
        conclusions.append(f"Nasycenie ({scenario}): " + "; ".join(points) + ".")
    for rate in sorted({rate for _, entry in series for rate in exp.rates(entry)}):
        values = [
            (name, value)
            for name, entry in series
            if (value := exp.stat(entry, rate, "k6_latency_ms_p95", name)) is not None
        ]
        if len(values) > 1:
            best = min(values, key=lambda item: item[1].median)
            worst = max(values, key=lambda item: item[1].median)
            conclusions.append(
                f"{scenario.capitalize()}, {number(rate, 0)} żąd./s: najniższa mediana p95 — "
                f"{best[0]} ({number(best[1].median)} ms), najwyższa — {worst[0]} "
                f"({number(worst[1].median)} ms)."
            )

# async against sync at the same number of workers, at the highest rate both reached
for workers in ("w1", "w2", "w4"):
    pair = (f"async-{workers}", f"sync-{workers}")
    if not all(entry in catalog for entry in pair):
        continue
    rates = sorted(set(exp.rates(pair[0])) & set(exp.rates(pair[1])))
    limits = [report.saturation(exp, entry) for entry in pair]
    below = [rate for rate in rates if all(limit is None or rate < limit for limit in limits)]
    if not below:
        continue
    rate = below[-1]
    sync = exp.stat(pair[1], rate, "k6_latency_ms_p95", pair[1])
    asynchronous = exp.stat(pair[0], rate, "k6_latency_ms_p95", pair[0])
    if sync and asynchronous:
        conclusions.append(
            f"Przy {number(rate, 0)} żąd./s (najwyższe obciążenie poniżej nasycenia obu "
            f"wariantów) p95 — {report.ratio_text(pair[1], sync, pair[0], asynchronous, 'ms')}."
        )

report.write(
    exp,
    "6.1",
    "Asynchroniczność a współbieżność oparta na wątkach (E1)",
    "Czy asynchroniczna obsługa żądań (async def, asyncpg) obsługuje te same zapytania do bazy "
    "danych lepiej niż obsługa w puli wątków (def, psycopg2) i jak każdy z wariantów skaluje się "
    "wraz z liczbą procesów Uvicorn?",
    conclusions,
    [
        (
            "Oba sterowniki korzystają z tej samej, małej puli połączeń na proces, więc wynik pokazuje, "
            "jak każdy z nich czeka na bazę danych, a nie wydajność samej bazy."
        ),
        (
            "Kontener catalog ma wyższy limit CPU niż pozostałe usługi; dodatkowe procesy Uvicorn w "
            "usługach z jednym rdzeniem dodają procesy i połączenia, a nie moc obliczeniową."
        ),
        (
            "Przy więcej niż jednym procesie Uvicorn metryki z rejestrów usług (Prometheus) są "
            "niewiarygodne; czasy odpowiedzi i przepustowość pochodzą z k6, zasoby z cAdvisora."
        ),
        (
            "W scenariuszu mieszanym POST /orders przy transporcie kafka mierzy zapis zamówienia i "
            "wiersza outboxa, a nie całą sagę."
        ),
        (
            "Wariant sync z czterema procesami może przekroczyć limit połączeń PostgreSQL "
            "(docs/PLAN.md, Connection ceiling)."
        ),
        (
            "Poziomy obciążenia wyznaczono testem narastającym dla wariantu async-w1; warianty z "
            "większą liczbą procesów mogą nie osiągnąć nasycenia w badanym zakresie."
        ),
        (
            "Przypinanie rdzeni (cpuset) w Docker Desktop dotyczy procesorów wirtualnych maszyny "
            "wirtualnej, a nie wyłącznych rdzeni fizycznych; patrz sekcja Środowisko."
        ),
    ],
)
