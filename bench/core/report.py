"""What every experiment's analyze.py shares: statistics per cell, warnings, the chart style, the
LaTeX tables and the structure of the report, so the eight reports read as one chapter.

A cell is one matrix entry at one rate. Every number is the median over the cell's runs with
the interquartile range (Q1-Q3) as its spread. Failed runs have no data and are counted, invalid
ones are used and warned about; nothing is removed.

Charts and tables go to thesis/figures and thesis/tables as <experiment>_<name>, each with a .tex
file to \\input; the report goes to the experiment's results/report.md. The same runs.csv gives
the same files byte for byte.
"""

from __future__ import annotations

import csv
import html
import re
import statistics
import sys
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import yaml
from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter

THESIS = Path("thesis")
FIGURES = THESIS / "figures"
TABLES = THESIS / "tables"

# Warnings only, nothing is filtered: a run of the cell with more than this share of requests
# failed or dropped (the runner's own threshold), and IQR / median above this for a shown metric
ERROR_WARNING = 0.05
SPREAD_WARNING = 0.25
# Where a variant stops keeping up: achieved below this share of the offered rate, more than
# this share failed or dropped, or p99 above this multiple of p99 at the lowest rate
SATURATION_ACHIEVED = 0.95
SATURATION_FAILED = 0.01
SATURATION_LATENCY = 10

# Okabe-Ito, readable in grey and for colour-blind readers, in a fixed order per variant
COLORS = ["#0072B2", "#D55E00", "#009E73", "#CC79A7", "#E69F00", "#56B4E9", "#000000", "#F0E442"]
MARKERS = ["o", "s", "D", "^", "v", "<", ">", "p"]
# Text width of an A4 thesis page
FIGURE_SIZE = (15 / 2.54, 8 / 2.54)
# No dates or producer strings, so the same data gives the same file
PDF_METADATA = {"CreationDate": None, "ModDate": None, "Producer": None, "Creator": None}
PNG_METADATA = {"Software": None}

LOAD_LABEL = "Zadane obciążenie [żąd./s]"

plt.rcParams.update(
    {
        "figure.figsize": FIGURE_SIZE,
        "savefig.dpi": 200,
        "font.family": "DejaVu Sans",
        "font.size": 9,
        "axes.labelsize": 9,
        "axes.titlesize": 9,
        "legend.fontsize": 8,
        "axes.grid": True,
        "grid.color": "#dddddd",
        "grid.linewidth": 0.6,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "legend.frameon": False,
        "lines.linewidth": 1.4,
        "lines.markersize": 4,
        # TrueType in the PDF, so Polish letters stay text
        "pdf.fonttype": 42,
    }
)


# --- numbers -----------------------------------------------------------------------------------


def number(value: float, digits: int | None = None) -> str:
    """Polish format: decimal comma, narrow space between thousands. Digits by magnitude unless
    given: 2 below 10, 1 below 100, 0 above."""
    if digits is None:
        digits = 2 if abs(value) < 10 else 1 if abs(value) < 100 else 0
    text = f"{value:,.{digits}f}"
    return text.replace(",", "\u202f").replace(".", ",")


def percent(share: float, digits: int = 1) -> str:
    return f"{number(share * 100, digits)}\u00a0%"


def tick(value: float, _position: object = None) -> str:
    if abs(value) >= 1000:
        return number(value, 0)
    return f"{value:g}".replace(".", ",")


def latex(text: str) -> str:
    for char, escaped in (
        ("\\", r"\textbackslash{}"),
        ("&", r"\&"),
        ("%", r"\%"),
        ("#", r"\#"),
        ("_", r"\_"),
        ("$", r"\$"),
    ):
        text = text.replace(char, escaped)
    for char, escaped in (
        ("\u202f", r"\,"),
        ("\u00a0", "~"),
        ("–", "--"),
        ("—", "---"),
        ("…", r"\dots{}"),
        ("×", r"$\times$"),
        ("→", r"$\rightarrow$"),
    ):
        text = text.replace(char, escaped)
    return text


# --- statistics --------------------------------------------------------------------------------


@dataclass
class Stat:
    median: float
    q1: float
    q3: float
    n: int

    @property
    def iqr(self) -> float:
        return self.q3 - self.q1


def stat(values: list[float]) -> Stat | None:
    if not values:
        return None
    if len(values) == 1:
        return Stat(values[0], values[0], values[0], 1)
    q1, median, q3 = statistics.quantiles(values, n=4, method="inclusive")
    return Stat(median, q1, q3, len(values))


def spread_text(value: Stat, digits: int | None = None) -> str:
    return f"{number(value.median, digits)} ({number(value.q1, digits)}–{number(value.q3, digits)})"


@dataclass
class Cell:
    entry: str
    rate: float
    planned: int
    runs: list[dict[str, str]]
    failed: int

    @property
    def name(self) -> str:
        return f"{self.entry}-{self.rate:g}"

    def values(self, metric: str, scale: float = 1.0) -> list[float]:
        found = []
        for run in self.runs:
            value = run.get(metric, "")
            if value in ("True", "False"):
                found.append(float(value == "True"))
            elif value != "":
                found.append(float(value) * scale)
        return found


@dataclass
class Figure:
    stem: str
    caption: str


@dataclass
class Table:
    stem: str
    caption: str
    columns: list[str]
    rows: list[list[str]]


@dataclass
class Experiment:
    key: str
    directory: Path
    matrix: dict
    rows: list[dict[str, str]]
    cells: dict[tuple[str, float], Cell]
    figures: list[Figure] = field(default_factory=list)
    tables: list[Table] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    # (cell, metric) pairs already checked for spread, so a metric shown twice warns once
    checked: set[tuple[str, str]] = field(default_factory=set)

    def entries(self, scenario: str | None = None) -> list[str]:
        return [
            entry["name"]
            for entry in self.matrix["cells"]
            if scenario is None or entry["scenario"] == scenario
        ]

    def rates(self, entry: str) -> list[float]:
        return sorted(rate for name, rate in self.cells if name == entry)

    def stat(
        self, entry: str, rate: float, metric: str, label: str, scale: float = 1.0
    ) -> Stat | None:
        cell = self.cells.get((entry, rate))
        if cell is None:
            return None
        result = stat(cell.values(metric, scale))
        if (cell.name, metric) in self.checked:
            return result
        self.checked.add((cell.name, metric))
        if result and result.median and result.iqr / abs(result.median) > SPREAD_WARNING:
            self.warn(
                f"{cell.name}: duży rozrzut {metric} ({label}): IQR {number(result.iqr)} przy medianie "
                f"{number(result.median)}, {percent(result.iqr / abs(result.median), 0)} mediany"
            )
        return result

    def warn(self, text: str) -> None:
        if text not in self.warnings:
            self.warnings.append(text)
            print(f"OSTRZEŻENIE {self.key}: {text}", file=sys.stderr)

    def common(self, prefix: str) -> dict[str, str]:
        """Columns starting with prefix, each with its distinct values across all runs."""
        found: dict[str, set[str]] = {}
        for row in self.rows:
            for key, value in row.items():
                if key.startswith(prefix) and value != "":
                    found.setdefault(key, set()).add(value)
        return {
            key[len(prefix) :]: ", ".join(sorted(values)) for key, values in sorted(found.items())
        }


def load(directory: Path, key: str) -> Experiment:
    matrix = yaml.safe_load((directory / "matrix.yaml").read_text())
    path = directory / "results" / "runs.csv"
    if not path.exists():
        sys.exit(f"{path} does not exist: run make bench-{key} first")
    with path.open(newline="") as file:
        rows = list(csv.DictReader(file))
    cells: dict[tuple[str, float], Cell] = {}
    for entry in matrix["cells"]:
        for rate in entry["rates"]:
            cells[(entry["name"], float(rate))] = Cell(
                entry["name"], float(rate), entry["repetitions"], [], 0
            )
    for row in rows:
        entry = row["cell"].rsplit("-", 1)[0]
        cell = cells.get((entry, float(row["RATE"])))
        if cell is None:
            continue
        if row["status"] == "failed":
            cell.failed += 1
        else:
            cell.runs.append(row)
    for cell_key in [
        cell_key for cell_key, cell in cells.items() if not cell.runs and not cell.failed
    ]:
        del cells[cell_key]
    experiment = Experiment(key, directory, matrix, rows, cells)
    for cell in cells.values():
        missing = cell.planned - len(cell.runs)
        if missing > 0:
            experiment.warn(f"{cell.name}: {missing} z {cell.planned} powtórzeń bez danych")
        shares = cell.values("failed_share")
        high = [share for share in shares if share > ERROR_WARNING]
        if high:
            experiment.warn(
                f"{cell.name}: wysoki odsetek błędów — w {len(high)} z {len(shares)} powtórzeń "
                f"ponad {percent(ERROR_WARNING, 0)} żądań zakończyło się błędem lub nie zostało "
                f"wysłanych (najwięcej {percent(max(high))})"
            )
    return experiment


def saturation(
    exp: Experiment,
    entry: str,
    achieved: str = "k6_rate_per_second",
    latency: str = "k6_latency_ms_p99",
) -> float | None:
    """The lowest rate at which the variant no longer keeps up, None if it keeps up throughout."""
    rates = exp.rates(entry)
    base = exp.stat(entry, rates[0], latency, "p99") if rates else None
    for rate in rates:
        done = exp.stat(entry, rate, achieved, "przepustowość")
        late = exp.stat(entry, rate, latency, "p99")
        failed = exp.stat(entry, rate, "failed_share", "odsetek błędów")
        if (
            (done and done.median < SATURATION_ACHIEVED * rate)
            or (failed and failed.median > SATURATION_FAILED)
            or (late and base and late.median > SATURATION_LATENCY * base.median)
        ):
            return rate
    return None


def saturation_text(exp: Experiment, entry: str, value: float | None) -> str:
    rates = exp.rates(entry)
    if value is None:
        return f"nie nasyca się w badanym zakresie (do {number(rates[-1], 0)} żąd./s)"
    return f"nasyca się od {number(value, 0)} żąd./s"


# --- charts ------------------------------------------------------------------------------------


def n_text(stats: list[Stat]) -> str:
    counts = sorted({value.n for value in stats})
    return f"n = {counts[0]}" if len(counts) == 1 else f"n = {counts[0]}–{counts[-1]}"


def save_figure(exp: Experiment, fig: plt.Figure, name: str, caption: str) -> None:
    FIGURES.mkdir(parents=True, exist_ok=True)
    stem = f"{exp.key}_{name}"
    if not fig.legends:
        fig.tight_layout()
    fig.savefig(FIGURES / f"{stem}.pdf", metadata=PDF_METADATA)
    fig.savefig(FIGURES / f"{stem}.png", metadata=PNG_METADATA)
    plt.close(fig)
    (FIGURES / f"{stem}.tex").write_text(
        "\\begin{figure}[htbp]\n"
        "  \\centering\n"
        f"  \\includegraphics[width=\\textwidth]{{figures/{stem}.pdf}}\n"
        f"  \\caption{{{latex(caption)}}}\n"
        f"  \\label{{fig:{stem}}}\n"
        "\\end{figure}\n"
    )
    exp.figures.append(Figure(stem, caption))


def axis_style(ax: plt.Axes, xlabel: str, ylabel: str, log: bool, numeric_x: bool = True) -> None:
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    if log:
        ax.set_yscale("log")
        # 1, 2, 5, 10, 20 ... labelled, so even a narrow range has labelled ticks
        ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1, 2, 5)))
        ax.yaxis.set_minor_formatter(NullFormatter())
    if numeric_x:
        ax.xaxis.set_major_formatter(FuncFormatter(tick))
    ax.yaxis.set_major_formatter(FuncFormatter(tick))
    if not log:
        ax.set_ylim(bottom=0)


def line_chart(
    exp: Experiment,
    name: str,
    caption: str,
    metric: str,
    ylabel: str,
    series: list[tuple[str, ...]],
    scale: float = 1.0,
    log: bool = False,
    diagonal: bool = False,
) -> None:
    """One line per (label, entry) against the offered load, or (label, entry, metric) to show
    another metric than metric: the median, with Q1-Q3 shaded."""
    fig, ax = plt.subplots()
    shown: list[Stat] = []
    for index, item in enumerate(series):
        label, entry = item[0], item[1]
        series_metric = item[2] if len(item) > 2 else metric
        points = [
            (rate, value)
            for rate in exp.rates(entry)
            if (value := exp.stat(entry, rate, series_metric, label, scale)) is not None
        ]
        if not points:
            continue
        xs = [rate for rate, _ in points]
        values = [value for _, value in points]
        shown += values
        color = COLORS[index % len(COLORS)]
        medians = [v.median for v in values]
        ax.plot(xs, medians, marker=MARKERS[index % len(MARKERS)], color=color, label=label)
        # The band shows the spread along the curve, the whiskers at each point, also at one rate
        ax.fill_between(
            xs, [v.q1 for v in values], [v.q3 for v in values], color=color, alpha=0.2, linewidth=0
        )
        ax.errorbar(
            xs,
            medians,
            yerr=[
                [m - v.q1 for m, v in zip(medians, values)],
                [v.q3 - m for m, v in zip(medians, values)],
            ],
            fmt="none",
            ecolor=color,
            elinewidth=1,
            capsize=2,
        )
    if diagonal:
        rates = sorted({rate for item in series for rate in exp.rates(item[1])})
        ax.plot(
            rates, rates, linestyle="--", color="#888888", linewidth=1, label="obciążenie zadane"
        )
    axis_style(ax, LOAD_LABEL, ylabel, log)
    ax.set_xticks(sorted({rate for item in series for rate in exp.rates(item[1])}))
    if len(series) > 1 or diagonal:
        ax.legend()
    note = (
        f" Punkty: mediana ({n_text(shown)}), obszar i wąsy: rozstęp międzykwartylowy (Q1–Q3)."
        if shown
        else ""
    )
    save_figure(exp, fig, name, caption + note)


def bar_chart(
    exp: Experiment,
    name: str,
    caption: str,
    ylabel: str,
    panels: list[tuple[str, list[str], list[tuple[str, list[Stat | None]]]]],
    log: bool = False,
    xlabel: str = "",
) -> None:
    """Grouped bars, one panel per (title, groups, [(series label, one Stat per group)]): the
    median, with whiskers from Q1 to Q3. xlabel, if given, is shared by all panels."""
    fig, axes = plt.subplots(1, len(panels), sharey=True, squeeze=False)
    shown: list[Stat] = []
    for ax, (title, groups, series) in zip(axes[0], panels):
        width = 0.8 / max(len(series), 1)
        for index, (label, values) in enumerate(series):
            xs, medians, low, high = [], [], [], []
            for group_index, value in enumerate(values):
                if value is None:
                    continue
                shown.append(value)
                xs.append(group_index + (index - (len(series) - 1) / 2) * width)
                medians.append(value.median)
                low.append(value.median - value.q1)
                high.append(value.q3 - value.median)
            ax.bar(
                xs,
                medians,
                width=width * 0.95,
                color=COLORS[index % len(COLORS)],
                label=label,
                yerr=[low, high],
                capsize=3,
                error_kw={"elinewidth": 1, "ecolor": "#333333"},
            )
        ax.set_xticks(range(len(groups)))
        ax.set_xticklabels(groups)
        ax.grid(axis="x", visible=False)
        if title:
            ax.set_title(title)
        axis_style(ax, "", ylabel if ax is axes[0][0] else "", log, numeric_x=False)
    if xlabel:
        fig.supxlabel(xlabel, fontsize=plt.rcParams["axes.labelsize"])
    if any(len(series) > 1 for _, _, series in panels):
        # Above the panels, where it covers no bar
        handles, labels = axes[0][0].get_legend_handles_labels()
        fig.legend(handles, labels, loc="upper center", ncol=len(labels))
        fig.tight_layout(rect=(0, 0, 1, 0.9))
    note = f" Słupki: mediana ({n_text(shown)}), wąsy: Q1–Q3." if shown else ""
    save_figure(exp, fig, name, caption + note)


# --- tables ------------------------------------------------------------------------------------


def cell_text(value: Stat | None, planned: int, digits: int | None = None) -> str:
    if value is None:
        return "—"
    text = spread_text(value, digits)
    return text if value.n >= planned else f"{text} [n={value.n}]"


def table(
    exp: Experiment, name: str, caption: str, columns: list[str], rows: list[list[str]]
) -> None:
    """A booktabs table: first column text, the others numbers as median (Q1–Q3)."""
    TABLES.mkdir(parents=True, exist_ok=True)
    stem = f"{exp.key}_{name}"
    caption += " Wartości: mediana (Q1–Q3); [n=…] przy mniejszej niż planowana liczbie powtórzeń."
    lines = [
        "\\begin{table}[htbp]",
        "  \\centering",
        f"  \\caption{{{latex(caption)}}}",
        f"  \\label{{tab:{stem}}}",
        f"  \\begin{{tabular}}{{l{'r' * (len(columns) - 1)}}}",
        "    \\toprule",
        "    " + " & ".join(latex(column) for column in columns) + " \\\\",
        "    \\midrule",
        *("    " + " & ".join(latex(value) for value in row) + " \\\\" for row in rows),
        "    \\bottomrule",
        "  \\end{tabular}",
        "\\end{table}",
    ]
    (TABLES / f"{stem}.tex").write_text("\n".join(lines) + "\n")
    exp.tables.append(Table(stem, caption, columns, rows))


def metric_table(
    exp: Experiment,
    name: str,
    caption: str,
    metric: str,
    series: list[tuple[str, str]],
    scale: float = 1.0,
    digits: int | None = None,
) -> None:
    """One row per (label, entry), one column per offered rate."""
    rates = sorted({rate for _, entry in series for rate in exp.rates(entry)})
    rows = []
    for label, entry in series:
        row = [label]
        for rate in rates:
            cell = exp.cells.get((entry, rate))
            value = exp.stat(entry, rate, metric, label, scale) if cell else None
            row.append(cell_text(value, cell.planned if cell else 0, digits))
        rows.append(row)
    columns = ["Wariant", *(f"{number(rate, 0)} żąd./s" for rate in rates)]
    table(exp, name, caption, columns, rows)


def ratio_text(label_a: str, a: Stat, label_b: str, b: Stat, unit: str) -> str:
    """'A: x unit wobec B: y unit (A/B = z)', the medians and their ratio."""
    ratio = f"{number(a.median / b.median)}" if b.median else "—"
    return (
        f"{label_a}: {number(a.median)} {unit} wobec {label_b}: {number(b.median)} {unit} "
        f"(stosunek {ratio})"
    )


# --- flame graphs ------------------------------------------------------------------------------

FRAME = re.compile(
    r'<title>(?P<title>[^<]*)</title><rect x="[^"]*" y="(?P<y>\d+)"[^>]*fg:x="(?P<x>\d+)" fg:w="(?P<w>\d+)"'
)


def self_shares(svg: Path) -> dict[str, float]:
    """Share of all samples spent in each function itself, not in what it calls, from a py-spy
    flame graph: a frame's samples minus those of the frames one row below it."""
    frames = []
    for match in FRAME.finditer(svg.read_text()):
        title = html.unescape(match["title"]).rsplit(" (", 1)[0]
        # name (path:line) -> name (path) without the line, and the path from the package on
        function = re.sub(r":\d+\)$", ")", title)
        function = re.sub(r"\(\S*?(site-packages|/app)/", "(", function)
        frames.append((int(match["y"]), int(match["x"]), int(match["w"]), function))
    total = max((w for _, _, w, _ in frames), default=0)
    rows: dict[int, list[tuple[int, int]]] = {}
    for y, x, w, _ in frames:
        rows.setdefault(y, []).append((x, w))
    row_height = min((b - a for a, b in zip(sorted(rows), sorted(rows)[1:])), default=0)
    shares: dict[str, float] = {}
    for y, x, w, function in frames:
        children = sum(cw for cx, cw in rows.get(y + row_height, []) if x <= cx < x + w)
        shares[function] = shares.get(function, 0.0) + (w - children) / total
    return shares


# --- report ------------------------------------------------------------------------------------


def method_section(exp: Experiment) -> list[str]:
    lines = []
    for scenario in dict.fromkeys(entry["scenario"] for entry in exp.matrix["cells"]):
        entries = [entry for entry in exp.matrix["cells"] if entry["scenario"] == scenario]
        params = {key: value for key, value in entries[0]["params"].items()}
        repetitions = sorted({entry["repetitions"] for entry in entries})
        lines.append(f"- Scenariusz `{scenario}` (k6, model otwarty, `constant-arrival-rate`):")
        for entry in entries:
            rates = ", ".join(number(rate, 0) for rate in entry["rates"])
            lines.append(f"  - `{entry['name']}`: obciążenie {rates} żąd./s")
        lines.append(
            f"  - rozgrzewka {number(params['WARMUP'], 0)} s, pomiar "
            f"{number(params['DURATION'], 0)} s, każdy przebieg od pustych wolumenów"
        )
        if "NO_STOCK_SHARE" in params:
            lines.append(
                f"  - udział zamówień bez stanu magazynowego: {percent(params['NO_STOCK_SHARE'], 0)}"
            )
        if "READ_SHARE" in params:
            lines.append(f"  - udział odczytów katalogu: {percent(params['READ_SHARE'], 0)}")
        lines.append(f"  - powtórzenia na komórkę: {', '.join(map(str, repetitions))}")
    counts = sorted({len(cell.runs) for cell in exp.cells.values()})
    lines.append(
        f"- Powtórzenia z danymi na punkt: {counts[0]}"
        + (f"–{counts[-1]}" if len(counts) > 1 else "")
        + f"; przebiegów w runs.csv: {len(exp.rows)}"
    )
    lines.append(
        "- Każdy punkt to mediana z powtórzeń, rozrzut to rozstęp międzykwartylowy (Q1–Q3). "
        "Percentyle czasu odpowiedzi pochodzą z k6, zasoby i opóźnienia kolejek z Prometheusa "
        "(średnia i maksimum w oknie pomiaru), czasy sagi z bazy danych."
    )
    return lines


def key_value_table(values: dict[str, str], left: str, right: str) -> list[str]:
    if not values:
        return ["Brak danych w runs.csv: przebiegi wykonane przed zapisem tych kolumn."]
    return [f"| {left} | {right} |", "|---|---|", *(f"| `{k}` | {v} |" for k, v in values.items())]


# As in .env: true and false, not Python's True and False
def flag_text(value: object) -> str:
    return str(value).lower() if isinstance(value, bool) else str(value)


def configuration_section(exp: Experiment) -> list[str]:
    flags = list(exp.matrix["cells"][0]["flags"])
    varying = [
        flag
        for flag in flags
        if len({flag_text(e["flags"][flag]) for e in exp.matrix["cells"]}) > 1
    ]
    fixed = {
        flag: flag_text(exp.matrix["cells"][0]["flags"][flag])
        for flag in flags
        if flag not in varying
    }
    lines = ["### Warianty", ""]
    if varying:
        lines += [
            "| Wariant | " + " | ".join(f"`{flag}`" for flag in varying) + " |",
            "|---|" + "---|" * len(varying),
        ]
        for entry in exp.matrix["cells"]:
            values = " | ".join(flag_text(entry["flags"][flag]) for flag in varying)
            lines.append(f"| `{entry['name']}` | {values} |")
    else:
        lines.append("Wszystkie komórki mają te same flagi.")
    lines += ["", "### Flagi wspólne dla wszystkich wariantów", ""]
    lines += key_value_table(fixed, "Flaga", "Wartość")
    lines += ["", "### Stałe (z `.env` w chwili przebiegu)", ""]
    lines += key_value_table(exp.common("const_"), "Stała", "Wartość")
    limits: dict[str, dict[str, str]] = {}
    for key, value in exp.common("limit_").items():
        if key.endswith("cpus"):
            service, kind = key[: -len("_cpus")], "cpus"
        else:
            service, kind = key[: -len("_memory_mib")], "mib"
        limits.setdefault(service, {})[kind] = value
    lines += ["", "### Limity kontenerów", ""]
    if limits:
        lines += ["| Kontener | CPU | Pamięć [MiB] |", "|---|---|---|"]
        lines += [
            f"| `{s}` | {v.get('cpus', '')} | {v.get('mib', '')} |" for s, v in limits.items()
        ]
    else:
        lines.append("Brak danych w runs.csv: przebiegi wykonane przed zapisem tych kolumn.")
    lines += ["", "### Środowisko", ""]
    environment = {
        key: value
        for key, value in exp.common("env_").items()
        if not key.startswith(("host_", "code_"))
    }
    lines += key_value_table(environment, "Parametr", "Wartość")
    lines += ["", "### Sesje pomiarowe", ""]
    lines += sessions_table(exp)
    lines += [
        "",
        (
            "Stałe zapisane w kodzie (opóźnienie symulowanego dostawcy płatności, rozmiar pamięci "
            "podręcznej, parametry outboxa) są opisane w `docs/PLAN.md`, sekcja *Constants*."
        ),
    ]
    return lines


# Runs further apart than this belong to different sessions
SESSION_GAP = timedelta(minutes=30)


def sessions_table(exp: Experiment) -> list[str]:
    """One row per session: runs in a row without a gap, with the code version and the CPU that
    host processes outside Docker used in each measured window (at its end on macOS)."""
    rows = sorted(
        (datetime.fromisoformat(row["finished_at"]), row)
        for row in exp.rows
        if row.get("finished_at")
    )
    sessions: list[list[tuple[datetime, dict[str, str]]]] = []
    for finished, row in rows:
        if sessions and finished - sessions[-1][-1][0] <= SESSION_GAP:
            sessions[-1].append((finished, row))
        else:
            sessions.append([(finished, row)])
    if not sessions:
        return ["Brak przebiegów."]
    lines = [
        (
            "| Początek (UTC) | Koniec (UTC) | Przebiegi | Wersja kodu | "
            "CPU innych procesów hosta, mediana / maks. [rdzenie] |"
        ),
        "|---|---|---:|---|---|",
    ]
    for session in sessions:
        first, last = session[0], session[-1]
        started = first[0] - timedelta(seconds=float(first[1].get("duration_seconds") or 0))
        versions = sorted(
            {
                row.get("env_code_version", "")
                + (" (zmieniony)" if row.get("env_code_changed") else "")
                for _, row in session
            }
            - {""}
        )
        other = [
            float(row["env_host_other_cpu"]) for _, row in session if row.get("env_host_other_cpu")
        ]
        load = (
            f"{number(statistics.median(other), 2)} / {number(max(other), 2)}"
            if other
            else "brak danych"
        )
        lines.append(
            f"| {started:%Y-%m-%d %H:%M} | {last[0]:%Y-%m-%d %H:%M} | {len(session)} | "
            f"{', '.join(versions) or 'brak danych'} | {load} |"
        )
    return lines


def results_section(exp: Experiment, notes: list[str]) -> list[str]:
    lines = []
    for figure in exp.figures:
        lines += [
            f"![{figure.stem}](../../../../{FIGURES}/{figure.stem}.png)",
            "",
            f"*{figure.caption}*",
            "",
        ]
    for result in exp.tables:
        lines += [f"**{result.caption}**", ""]
        lines.append("| " + " | ".join(result.columns) + " |")
        lines.append("|---|" + "---:|" * (len(result.columns) - 1))
        lines += ["| " + " | ".join(row) + " |" for row in result.rows]
        lines.append("")
    lines += notes
    lines += ["", "### Ostrzeżenia dotyczące danych", ""]
    lines += [f"- {text}" for text in exp.warnings] or ["Brak."]
    return lines


def write(
    exp: Experiment,
    section: str,
    title: str,
    question: str,
    conclusions: list[str],
    limitations: list[str],
    notes: list[str] | None = None,
) -> None:
    """results/report.md, always in the same six sections, then the files for the thesis."""
    # Written by hand after the results are examined: expectations against results, causes
    discussion_path = exp.directory / "results" / "discussion.md"
    discussion = discussion_path.read_text().strip() if discussion_path.exists() else ""
    files = [f"- `\\input{{figures/{figure.stem}}}`" for figure in exp.figures]
    files += [f"- `\\input{{tables/{result.stem}}}`" for result in exp.tables]
    parts = [
        f"# {section} {title}",
        "",
        "## Pytanie badawcze",
        "",
        question,
        "",
        "## Metoda",
        "",
        *method_section(exp),
        "",
        "## Konfiguracja",
        "",
        *configuration_section(exp),
        "",
        "## Wyniki",
        "",
        *results_section(exp, notes or []),
        "",
        "## Wnioski",
        "",
        *(f"- {text}" for text in conclusions),
        "",
        *([discussion, ""] if discussion else []),
        "## Ograniczenia",
        "",
        *(f"- {text}" for text in limitations),
        "",
        "## Pliki dla pracy",
        "",
        "Wygenerowane z `results/runs.csv` przez `analyze.py`; tabele wymagają pakietu `booktabs`.",
        "",
        *files,
        "",
    ]
    (exp.directory / "results" / "report.md").write_text("\n".join(parts))
    print(
        f"{exp.key}: wykresy {len(exp.figures)}, tabele {len(exp.tables)}, ostrzeżenia "
        f"{len(exp.warnings)} -> {exp.directory / 'results' / 'report.md'}"
    )
