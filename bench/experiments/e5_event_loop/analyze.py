"""E5 report: catalog's event-loop lag as the load rises."""

from __future__ import annotations

from pathlib import Path

from bench.core import report
from bench.core.report import number

exp = report.load(Path(__file__).parent, "e5")
entry = exp.entries()[0]
LAG_MEAN = "event_loop_lag_seconds_catalog_mean"
LAG_MAX = "event_loop_lag_seconds_catalog_max"

report.line_chart(
    exp,
    "opoznienie_petli",
    "Opóźnienie pętli zdarzeń usługi catalog: średnia i "
    "maksimum w oknie pomiaru (sterownik async, jeden proces, pamięć podręczna "
    "wyłączona).",
    LAG_MEAN,
    "Opóźnienie pętli zdarzeń [ms]",
    [("średnia", entry, LAG_MEAN), ("maksimum (najgorsze 15 s)", entry, LAG_MAX)],
    scale=1000,
    log=True,
)
report.line_chart(
    exp,
    "czas_odpowiedzi",
    "Czas odpowiedzi odczytów katalogu przy tym samym obciążeniu.",
    "k6_latency_ms_p95",
    "Czas odpowiedzi [ms]",
    [("p95", entry, "k6_latency_ms_p95"), ("p99", entry, "k6_latency_ms_p99")],
    log=True,
)
report.line_chart(
    exp,
    "cpu",
    "Zużycie procesora przez kontener catalog (średnia w oknie pomiaru).",
    "cpu_catalog_1_mean",
    "Zużycie CPU [rdzenie]",
    [("catalog", entry)],
)

rates = exp.rates(entry)
rows = []
for name, metric, scale in (
    ("Opóźnienie pętli, średnia [ms]", LAG_MEAN, 1000),
    ("Opóźnienie pętli, maksimum [ms]", LAG_MAX, 1000),
    ("Czas odpowiedzi p95 [ms]", "k6_latency_ms_p95", 1),
    ("Czas odpowiedzi p99 [ms]", "k6_latency_ms_p99", 1),
    ("Zużycie CPU catalog [rdzenie]", "cpu_catalog_1_mean", 1),
):
    row = [name]
    for rate in rates:
        cell = exp.cells[(entry, rate)]
        row.append(report.cell_text(exp.stat(entry, rate, metric, name, scale), cell.planned))
    rows.append(row)
report.table(
    exp,
    "podsumowanie",
    "Opóźnienie pętli zdarzeń, czas odpowiedzi i zużycie CPU usługi catalog.",
    ["Wskaźnik", *(f"{number(rate, 0)} żąd./s" for rate in rates)],
    rows,
)

conclusions = []
if rates:
    conclusions.append(
        f"Usługa catalog {report.saturation_text(exp, entry, report.saturation(exp, entry))}."
    )
    low, high = rates[0], rates[-1]
    lag_low = exp.stat(entry, low, LAG_MEAN, "średnia", 1000)
    lag_high = exp.stat(entry, high, LAG_MEAN, "średnia", 1000)
    p99_low = exp.stat(entry, low, "k6_latency_ms_p99", "p99")
    p99_high = exp.stat(entry, high, "k6_latency_ms_p99", "p99")
    if lag_low and lag_high and len(rates) > 1:
        conclusions.append(
            f"Średnie opóźnienie pętli zdarzeń przy {number(high, 0)} i {number(low, 0)} żąd./s — "
            f"{report.ratio_text(f'{number(high, 0)} żąd./s', lag_high, f'{number(low, 0)} żąd./s', lag_low, 'ms')}."
        )
    if p99_low and p99_high and len(rates) > 1:
        conclusions.append(
            f"Czas odpowiedzi p99 w tym samym zakresie — "
            f"{report.ratio_text(f'{number(high, 0)} żąd./s', p99_high, f'{number(low, 0)} żąd./s', p99_low, 'ms')}."
        )
    for rate in rates:
        lag = exp.stat(entry, rate, LAG_MAX, "maksimum", 1000)
        p99 = exp.stat(entry, rate, "k6_latency_ms_p99", "p99")
        if lag and p99:
            conclusions.append(
                f"{number(rate, 0)} żąd./s: najgorsze 15 s opóźnienia pętli {number(lag.median)} ms "
                f"przy p99 czasu odpowiedzi {number(p99.median)} ms."
            )

report.write(
    exp,
    "6.7",
    "Opóźnienie pętli zdarzeń (E5)",
    "Jak opóźnienie pętli zdarzeń asynchronicznej usługi catalog zmienia się wraz z obciążeniem "
    "aż do nasycenia i jak przekłada się na czas odpowiedzi?",
    conclusions,
    [
        (
            "Opóźnienie mierzy zadanie, które co stały interwał (EVENT_LOOP_LAG_INTERVAL_SECONDS w "
            "shared/metrics.py) usypia i notuje, o ile później się obudziło; krótsze blokady pętli "
            "między pomiarami nie są widoczne pojedynczo."
        ),
        (
            "Średnia i maksimum pochodzą z okien rate() w Prometheusie, więc maksimum to najgorsze "
            "okno, a nie najgorsze pojedyncze opóźnienie."
        ),
        "Badana jest tylko usługa catalog z jednym procesem Uvicorn i sterownikiem async.",
        (
            "Wariant z measurements.md (praca obliczeniowa w async def wobec przekazania jej do "
            "Celery, mierzona p99 niezwiązanego endpointu) nie został zbudowany."
        ),
        (
            "Metryka opóźnienia działa zawsze, także poza tym eksperymentem; jej narzut nie jest "
            "mierzony."
        ),
    ],
)
