"""E4b report: Kafka partitions and consumer replicas."""

from __future__ import annotations

from pathlib import Path

from bench.core import report
from bench.core.report import number

exp = report.load(Path(__file__).parent, "e4b")
flags = {entry["name"]: entry["flags"] for entry in exp.matrix["cells"]}


def label(entry: str) -> str:
    f = flags[entry]
    return f"{f['KAFKA_PARTITIONS']} part., {f['INVENTORY_REPLICAS']} repl."


series = [(label(entry), entry) for entry in exp.entries()]

report.line_chart(
    exp,
    "przepustowosc",
    "Zamówienia, które osiągnęły status końcowy w oknie "
    "pomiaru, na sekundę, dla różnej liczby partycji i replik konsumentów "
    "(inventory i payments).",
    "saga_completed_per_second",
    "Zakończone zamówienia [1/s]",
    series,
    diagonal=True,
)
report.line_chart(
    exp,
    "saga_p95",
    "Czas od utworzenia zamówienia do statusu paid, p95.",
    "saga_paid_ms_p95",
    "Czas do statusu końcowego p95 [ms]",
    series,
    log=True,
)
report.line_chart(
    exp,
    "opoznienie_payments",
    "Maksymalne opóźnienie konsumenta payments w oknie pomiaru.",
    "consumer_lag_payments_max",
    "Opóźnienie konsumenta [komunikaty]",
    series,
)
report.line_chart(
    exp,
    "opoznienie_inventory",
    "Maksymalne opóźnienie konsumenta inventory w oknie pomiaru.",
    "consumer_lag_inventory_max",
    "Opóźnienie konsumenta [komunikaty]",
    series,
)

report.metric_table(
    exp,
    "przepustowosc",
    "Zamówienia zakończone w oknie pomiaru [1/s].",
    "saga_completed_per_second",
    series,
    digits=0,
)
report.metric_table(
    exp,
    "opoznienie_payments",
    "Maksymalne opóźnienie konsumenta payments [komunikaty].",
    "consumer_lag_payments_max",
    series,
    digits=0,
)

conclusions = []
best: dict[str, float] = {}
for name, entry in series:
    if not exp.rates(entry):
        continue
    limit = report.saturation(exp, entry, "saga_completed_per_second", "saga_paid_ms_p99")
    done = [exp.stat(entry, rate, "saga_completed_per_second", name) for rate in exp.rates(entry)]
    top = max((value.median for value in done if value), default=None)
    if top is not None:
        best[name] = top
        conclusions.append(
            f"{name}: saga {report.saturation_text(exp, entry, limit)}; najwyższa mediana "
            f"zakończonych zamówień {number(top, 0)}/s."
        )
names = list(best)
# itertools.pairwise needs Python 3.10, the host has 3.9
for index in range(1, len(names)):
    previous, current = names[index - 1], names[index]
    if best[previous]:
        conclusions.append(
            f"Przejście z {previous} na {current}: najwyższa przepustowość sagi "
            f"{number(best[previous], 0)}/s → {number(best[current], 0)}/s "
            f"(stosunek {number(best[current] / best[previous])})."
        )

report.write(
    exp,
    "6.5",
    "Skalowanie konsumentów: partycje i repliki (E4b)",
    "Jak liczba partycji tematów Kafki i liczba replik konsumentów inventory i payments zmienia "
    "przepustowość sagi i opóźnienie konsumentów?",
    conclusions,
    [
        (
            "Jeden broker i współczynnik replikacji 1: wynik nie zawiera kosztu replikacji ani "
            "przełączania brokerów."
        ),
        (
            "Liczba partycji dotyczy wszystkich czterech tematów, także payment.completed, więc "
            "zmienia również konsumenta billing."
        ),
        (
            "Repliki ponad liczbę partycji nie dostają partycji i pozostają bezczynne; to jest wynik, "
            "a nie błąd pomiaru."
        ),
        (
            "Opóźnienie konsumenta pochodzi z kafka-exporter z rozdzielczością jednego odczytu "
            "Prometheusa."
        ),
        (
            "Każda replika ma osobny limit CPU, ale wszystkie dzielą te same rdzenie hosta "
            "(SUT_CPUSET)."
        ),
        (
            "Usunięcie tematów przy zmianie liczby partycji zeruje offsety; każdy przebieg zaczyna od "
            "pustych tematów."
        ),
    ],
)
