"""E4c report: billing-worker containers and Celery pool processes."""

from __future__ import annotations

from pathlib import Path

from bench.core import report
from bench.core.report import number

exp = report.load(Path(__file__).parent, "e4c")
flags = {entry["name"]: entry["flags"] for entry in exp.matrix["cells"]}


def label(entry: str) -> str:
    f = flags[entry]
    return f"{f['BILLING_WORKER_REPLICAS']} kont. × {f['CELERY_CONCURRENCY']} proc."


series = [(label(entry), entry) for entry in exp.entries()]

report.line_chart(
    exp,
    "czekanie",
    "Czas oczekiwania zadania generate_invoice_pdf w kolejce "
    "(średnia w oknie pomiaru) dla różnej liczby kontenerów billing-worker i "
    "procesów w każdym.",
    "queue_wait_seconds_mean",
    "Czas oczekiwania w kolejce [ms]",
    series,
    scale=1000,
    log=True,
)
report.line_chart(
    exp,
    "glebokosc",
    "Maksymalna liczba zadań w kolejce cpu w oknie pomiaru.",
    "queue_depth_max",
    "Głębokość kolejki [zadania]",
    series,
)
report.line_chart(
    exp,
    "oproznianie",
    "Czas od końca pomiaru do wygenerowania faktur wszystkich opłaconych zamówień z okna pomiaru.",
    "invoices_drain_seconds",
    "Czas opróżniania kolejki [s]",
    series,
)

report.metric_table(
    exp,
    "czekanie",
    "Czas oczekiwania w kolejce [ms].",
    "queue_wait_seconds_mean",
    series,
    scale=1000,
)
report.metric_table(
    exp,
    "oproznianie",
    "Czas opróżniania kolejki po pomiarze [s].",
    "invoices_drain_seconds",
    series,
    digits=0,
)

# Even a queue that keeps up needs a few seconds after the window for the last orders' invoices;
# one that falls behind needs a share of the whole measured run, or never finishes in the limit
BEHIND_SHARE = 0.1


def behind(entry: str, rate: float, name: str) -> bool:
    cell = exp.cells[(entry, rate)]
    drain = exp.stat(entry, rate, "invoices_drain_seconds", name)
    if drain is None:
        return bool(cell.runs)
    return drain.median > BEHIND_SHARE * float(cell.runs[0]["DURATION"])


conclusions = []
rates = sorted({rate for _, entry in series for rate in exp.rates(entry)})
for name, entry in series:
    growing = [rate for rate in exp.rates(entry) if behind(entry, rate, name)]
    unfinished = sum(
        sum(cell.values("invoices_not_finished"))
        for (cell_entry, _), cell in exp.cells.items()
        if cell_entry == entry
    )
    first = (
        f"kolejka nie nadąża od {number(growing[0], 0)} żąd./s (opróżnianie trwa ponad "
        f"{number(BEHIND_SHARE * 100, 0)} % czasu pomiaru albo nie kończy się w limicie)"
        if growing
        else "kolejka nadąża w całym badanym zakresie"
    )
    conclusions.append(
        f"{name}: {first}; faktur niedokończonych w limicie czasu: {number(unfinished, 0)}."
    )
if rates:
    top = rates[-1]
    waits = [
        (name, exp.stat(entry, top, "queue_wait_seconds_mean", name, 1000))
        for name, entry in series
    ]
    waits = [(name, value) for name, value in waits if value]
    if len(waits) > 1:
        lowest = min(waits, key=lambda item: item[1].median)
        highest = max(waits, key=lambda item: item[1].median)
        conclusions.append(
            f"Przy {number(top, 0)} żąd./s czas oczekiwania w kolejce — "
            f"{report.ratio_text(highest[0], highest[1], lowest[0], lowest[1], 'ms')}."
        )

report.write(
    exp,
    "6.6",
    "Skalowanie workerów Celery (E4c)",
    "Jak liczba kontenerów billing-worker i procesów puli Celery w każdym z nich zmienia czas "
    "oczekiwania zadań w kolejce, głębokość kolejki i czas jej opróżniania?",
    conclusions,
    [
        (
            "Przy więcej niż jednym procesie puli metryki zadań (w tym czas oczekiwania) pochodzą z "
            "jednego procesu potomnego w każdym kontenerze; głębokość kolejki odczytywana jest z "
            "brokera i jest pełna."
        ),
        (
            "Czas oczekiwania to średnia z okien rate() w Prometheusie, a nie percentyl pojedynczych "
            "zadań."
        ),
        (
            "Generowanie PDF obciąża procesor; procesy ponad liczbę przydzielonych rdzeni dzielą je "
            "między sobą, a wszystkie kontenery dzielą rdzenie hosta (SUT_CPUSET)."
        ),
        (
            "Czas opróżniania kolejki jest mierzony odpytywaniem bazy, które zaczyna się dopiero po "
            "ostatnim odczycie Prometheusa, więc nie spada poniżej kilku sekund nawet bez zaległości."
        ),
        (
            "Faktury niedokończone w limicie czasu opróżniania nie mają czasu opróżniania; ich liczba "
            "jest podana we wnioskach."
        ),
        "Zadania trafiają do kolejki tylko przy transporcie kafka, po zakończonej płatności.",
    ],
)
