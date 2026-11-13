"""E4a report: an inventory outage during the measured run, under Kafka and under HTTP."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

from bench.core import report
from bench.core.report import Stat, number, percent

exp = report.load(Path(__file__).parent, "e4a")
flags = {entry["name"]: entry["flags"] for entry in exp.matrix["cells"]}
params = exp.matrix["cells"][0]["params"]
series = [(str(flags[entry]["TRANSPORT"]), entry) for entry in exp.entries()]
transports = [name for name, _ in series]
# Every cell has one rate: the outage is measured at a single load
cells = {
    name: next(cell for (entry_name, _), cell in exp.cells.items() if entry_name == entry)
    for name, entry in series
    if exp.rates(entry)
}


def per_run(name: str, value: Callable[[dict[str, str]], float | None]) -> Stat | None:
    cell = cells.get(name)
    found = [result for run in cell.runs if (result := value(run)) is not None] if cell else []
    return report.stat(found)


def number_or_none(run: dict[str, str], key: str, scale: float = 1.0) -> float | None:
    return float(run[key]) * scale if run.get(key, "") != "" else None


def rejected_share(run: dict[str, str]) -> float | None:
    if run.get("orders_created", "") in ("", "0"):
        return None
    return float(run["orders_rejected"]) / float(run["orders_created"]) * 100


recovery = {
    name: per_run(name, lambda run: number_or_none(run, "inventory_recovery_seconds"))
    for name in transports
}
rejected = {name: per_run(name, rejected_share) for name in transports}
lag = {
    name: per_run(name, lambda run: number_or_none(run, "consumer_lag_inventory_max"))
    for name in transports
}
saga = {
    name: per_run(name, lambda run: number_or_none(run, "saga_paid_ms_p99")) for name in transports
}

report.bar_chart(
    exp,
    "odtworzenie",
    "Czas od ponownego uruchomienia inventory do odtworzenia: "
    "przy kafka do zerowego opóźnienia konsumenta inventory, przy http do pierwszego "
    "opłaconego zamówienia utworzonego po restarcie.",
    "Czas odtworzenia [s]",
    [("", transports, [("", [recovery[name] for name in transports])])],
)
report.bar_chart(
    exp,
    "odrzucone",
    "Odsetek zamówień odrzuconych w oknie pomiaru, w którym "
    "inventory było niedostępne; bez awarii odrzucane są tylko zamówienia bez stanu "
    f"magazynowego ({percent(params['NO_STOCK_SHARE'], 0)}).",
    "Zamówienia odrzucone [%]",
    [("", transports, [("", [rejected[name] for name in transports])])],
)
report.bar_chart(
    exp,
    "opoznienie_konsumenta",
    "Maksymalne opóźnienie konsumenta inventory "
    "w oknie pomiaru (tylko kafka; przy http brak kolejki).",
    "Opóźnienie konsumenta [komunikaty]",
    [("", transports, [("", [lag[name] for name in transports])])],
)


def counted(name: str, key: str) -> str:
    cell = cells.get(name)
    return number(sum(cell.values(key)), 0) if cell and cell.values(key) else "—"


def consistent(name: str) -> str:
    cell = cells.get(name)
    values = cell.values("stock_consistent") if cell else []
    return f"{int(sum(values))} z {len(values)}" if values else "—"


planned = {name: cells[name].planned if name in cells else 0 for name in transports}
rows = [
    ["Czas odtworzenia [s]", *(report.cell_text(recovery[n], planned[n]) for n in transports)],
    [
        "Zamówienia odrzucone [%]",
        *(report.cell_text(rejected[n], planned[n], 1) for n in transports),
    ],
    [
        "Maks. opóźnienie konsumenta inventory",
        *(report.cell_text(lag[n], planned[n], 0) for n in transports),
    ],
    ["Czas do statusu paid p99 [ms]", *(report.cell_text(saga[n], planned[n]) for n in transports)],
    [
        "Zamówienia bez statusu końcowego (suma)",
        *(counted(n, "orders_not_finished") for n in transports),
    ],
    ["Przebiegi ze zgodnym stanem magazynu", *(consistent(n) for n in transports)],
]
report.table(
    exp,
    "podsumowanie",
    "Skutki niedostępności inventory przy obu transportach.",
    ["Wskaźnik", *transports],
    rows,
)

conclusions = []
for name in transports:
    cell = cells.get(name)
    if not cell:
        continue
    lost = sum(cell.values("orders_not_finished"))
    conclusions.append(
        f"{name}: {number(lost, 0)} zamówień bez statusu końcowego po opróżnieniu we wszystkich "
        f"{len(cell.runs)} przebiegach; stan magazynu zgodny w {consistent(name)} przebiegach."
    )
    if recovery[name]:
        conclusions.append(
            f"{name}: mediana czasu odtworzenia {number(recovery[name].median)} s "
            f"(Q1–Q3 {number(recovery[name].q1)}–{number(recovery[name].q3)} s)."
        )
    if rejected[name]:
        conclusions.append(
            f"{name}: odrzucono {number(rejected[name].median, 1)} % zamówień z okna pomiaru wobec "
            f"{percent(params['NO_STOCK_SHARE'], 0)} zamówień bez stanu magazynowego."
        )
if lag.get("kafka"):
    conclusions.append(
        f"kafka: zdarzenia czekały w Kafce — mediana maksymalnego opóźnienia "
        f"konsumenta inventory {number(lag['kafka'].median, 0)} komunikatów."
    )

report.write(
    exp,
    "6.4",
    "Odporność na awarię usługi inventory (E4a)",
    "Co dzieje się z zamówieniami, gdy usługa inventory jest niedostępna w trakcie pracy "
    "systemu, i jak szybko system wraca do normalnego działania — przy zdarzeniach Kafka i przy "
    "synchronicznym łańcuchu HTTP? Czy jakiekolwiek zamówienie zostaje utracone?",
    conclusions,
    [
        (
            "Czas odtworzenia jest zdefiniowany inaczej dla obu transportów: przy kafka to powrót "
            "opóźnienia konsumenta do zera (z dokładnością jednego odczytu Prometheusa), przy http "
            "pierwsze opłacone zamówienie po restarcie (ze znaczników czasu bazy danych)."
        ),
        (
            "Przy http klient dostaje odpowiedź rejected, której nie da się odróżnić od braku "
            "towaru; k6 nie liczy jej jako błędu, więc skutek awarii widać w odsetku odrzuconych "
            "zamówień, a nie w odsetku błędów."
        ),
        (
            "Zbadano jedną awarię jednej usługi o stałym czasie i momencie, przy jednym obciążeniu "
            "poniżej nasycenia obu wariantów."
        ),
        (
            "Kontenery są zatrzymywane poleceniem docker compose stop (SIGTERM), a nie zabijane; "
            "nagłe zabicie procesu w trakcie transakcji nie jest badane."
        ),
        (
            "Zamówienia bez statusu końcowego liczone są po upływie limitu czasu opróżniania; "
            "zamówienie dokończone później byłoby policzone jako utracone."
        ),
    ],
)
