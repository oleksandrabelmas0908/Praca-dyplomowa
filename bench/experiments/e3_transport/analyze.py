"""E3 report: the choreographed Kafka saga against the synchronous HTTP chain."""

from __future__ import annotations

from pathlib import Path

from bench.core import report
from bench.core.report import number

exp = report.load(Path(__file__).parent, "e3")
flags = {entry["name"]: entry["flags"] for entry in exp.matrix["cells"]}
series = [(str(flags[entry]["TRANSPORT"]), entry) for entry in exp.entries()]
STAGES = [
    ("rezerwacja", "stage_reserve_ms_p50"),
    ("płatność", "stage_pay_ms_p50"),
    ("potwierdzenie", "stage_confirm_ms_p50"),
]

report.line_chart(
    exp,
    "saga_p95",
    "Czas od utworzenia zamówienia do statusu paid, p95, dla "
    "zdarzeń Kafka i synchronicznego łańcucha HTTP.",
    "saga_paid_ms_p95",
    "Czas do statusu końcowego p95 [ms]",
    series,
    log=True,
)
report.line_chart(
    exp,
    "saga_p50",
    "Czas od utworzenia zamówienia do statusu paid, mediana w przebiegu (p50).",
    "saga_paid_ms_p50",
    "Czas do statusu końcowego p50 [ms]",
    series,
    log=True,
)
report.line_chart(
    exp,
    "post_p95",
    "Czas odpowiedzi p95 na POST /orders; przy kafka odpowiedź "
    "zapada przed wykonaniem sagi, przy http po jej zakończeniu.",
    "k6_latency_ms_p95",
    "Czas odpowiedzi p95 [ms]",
    series,
    log=True,
)
report.line_chart(
    exp,
    "przepustowosc",
    "Zamówienia, które osiągnęły status końcowy w oknie "
    "pomiaru, na sekundę, na tle obciążenia zadanego.",
    "saga_completed_per_second",
    "Zakończone zamówienia [1/s]",
    series,
    diagonal=True,
)
report.line_chart(
    exp,
    "bledy",
    "Odsetek żądań POST /orders zakończonych błędem lub niewysłanych.",
    "failed_share",
    "Błędy [%]",
    series,
    scale=100,
)
rates = sorted({rate for _, entry in series for rate in exp.rates(entry)})
report.bar_chart(
    exp,
    "etapy",
    "Mediana czasu poszczególnych etapów sagi dla zamówień opłaconych: rezerwacja (od utworzenia "
    "do rezerwacji), płatność (od rezerwacji do zapisu płatności), potwierdzenie (od płatności "
    "do statusu paid).",
    "Czas etapu [ms]",
    [
        (
            stage,
            [number(rate, 0) for rate in rates],
            [
                (
                    transport,
                    [exp.stat(entry, rate, metric, f"{transport} {stage}") for rate in rates],
                )
                for transport, entry in series
            ],
        )
        for stage, metric in STAGES
    ],
    log=True,
    xlabel=report.LOAD_LABEL,
)

rows = []
for transport, entry in series:
    for percentile in ("p50", "p95", "p99"):
        row = [f"{transport} {percentile}"]
        for rate in rates:
            cell = exp.cells.get((entry, rate))
            value = exp.stat(entry, rate, f"saga_paid_ms_{percentile}", transport) if cell else None
            row.append(report.cell_text(value, cell.planned if cell else 0))
        rows.append(row)
report.table(
    exp,
    "saga",
    "Czas od utworzenia zamówienia do statusu paid [ms].",
    ["Transport, percentyl", *(f"{number(rate, 0)} żąd./s" for rate in rates)],
    rows,
)

conclusions = []
for transport, entry in series:
    limit = report.saturation(exp, entry, "saga_completed_per_second", "saga_paid_ms_p99")
    conclusions.append(
        f"Saga przy transporcie {transport} {report.saturation_text(exp, entry, limit)}."
    )
if len(series) == 2:
    (name_a, a), (name_b, b) = series
    for rate in sorted(set(exp.rates(a)) & set(exp.rates(b))):
        first = exp.stat(a, rate, "saga_paid_ms_p95", name_a)
        second = exp.stat(b, rate, "saga_paid_ms_p95", name_b)
        if first and second:
            conclusions.append(
                f"{number(rate, 0)} żąd./s, czas do statusu paid p95 — "
                f"{report.ratio_text(name_a, first, name_b, second, 'ms')}."
            )
for transport, entry in series:
    if not exp.rates(entry):
        continue
    rate = exp.rates(entry)[0]
    stages = [(name, exp.stat(entry, rate, metric, name)) for name, metric in STAGES]
    stages = [(name, value) for name, value in stages if value]
    if stages:
        longest = max(stages, key=lambda item: item[1].median)
        conclusions.append(
            f"{transport}, {number(rate, 0)} żąd./s: najdłuższy etap to {longest[0]} "
            f"({number(longest[1].median)} ms z "
            f"{number(sum(value.median for _, value in stages))} ms sumy median etapów)."
        )
    unfinished = sum(
        sum(cell.values("orders_not_finished"))
        for (name, _), cell in exp.cells.items()
        if name == entry
    )
    inconsistent = sum(
        1
        for (name, _), cell in exp.cells.items()
        if name == entry
        for value in cell.values("stock_consistent")
        if value == 0
    )
    conclusions.append(
        f"{transport}: zamówienia bez statusu końcowego po opróżnieniu we wszystkich przebiegach: "
        f"{number(unfinished, 0)}; przebiegi z niezgodnym stanem magazynu: {inconsistent}."
    )

report.write(
    exp,
    "6.3",
    "Zdarzenia Kafka a synchroniczny łańcuch HTTP (E3)",
    "Czy choreografia oparta na zdarzeniach (Kafka, transakcyjny outbox) czy synchroniczny "
    "łańcuch wywołań HTTP wykonujący tę samą pracę daje krótszy czas do statusu końcowego "
    "zamówienia, wyższą przepustowość i mniej błędów?",
    conclusions,
    [
        (
            "Czas odpowiedzi na POST /orders nie jest porównywalny między transportami: przy kafka "
            "odpowiedź poprzedza sagę; porównywany jest czas do statusu końcowego z bazy danych."
        ),
        (
            "Przy kafka trzy zdarzenia czekają w outboxach na kolejny cykl odpytywania; ta część "
            "czasu jest własnością wzorca outbox i jego interwału, a nie Kafki."
        ),
        (
            "Znaczniki czasu etapów to czasy rozpoczęcia transakcji (now()) w tabelach orders, "
            "reservations i payments; status reserved nie jest ustawiany, więc etapy wyznacza się z "
            "tabel innych usług."
        ),
        (
            "Przy kafka billing generuje faktury PDF na tym samym hoście; przy http nie generuje ich "
            "wcale, co obciąża tylko wariant kafka."
        ),
        (
            "Zamówienia, które nie osiągnęły statusu końcowego w limicie czasu opróżniania, nie wchodzą "
            "do percentyli; ich liczba jest podana we wnioskach."
        ),
        (
            "Ścieżka kafka wykonuje dodatkowo wpis idempotencji w każdym konsumencie, ścieżka http — "
            "trzy wywołania HTTP i ewentualne zwolnienie rezerwacji."
        ),
    ],
)
