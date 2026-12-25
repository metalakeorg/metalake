"""Q4's figure for the paper as lines, its two panels under one legend, from a session's analysis (results/q4.json), nothing
recomputed. paper_figures.py draws the same medians as bars.

    python paper_lines.py results/<session>/results/q4.json figures
"""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path

import matplotlib
import matplotlib.ticker as ticker

matplotlib.use("Agg")
import matplotlib.pyplot as plt

SIZE = (3.33, 1.45)  # inches: PVLDB's column
plt.rcParams.update({
    "font.size": 6, "axes.labelsize": 6, "xtick.labelsize": 5.5, "ytick.labelsize": 5.5, "axes.linewidth": 0.5,
    "xtick.major.width": 0.5, "ytick.major.width": 0.5, "xtick.major.size": 2, "ytick.major.size": 2, "xtick.direction": "in",
    "ytick.direction": "in", "xtick.major.pad": 2, "ytick.major.pad": 2, "axes.labelpad": 1.5, "lines.linewidth": 1.0,
    "lines.markersize": 3.6, "lines.markeredgewidth": 0.8, "pdf.fonttype": 42,
})
# Each series: its colour and its marker, the same in every figure of the paper.
STYLE = {"S3": ("#4d4d4d", "s"), "PostgreSQL": ("#7b3f98", "o"), "DataFusion, Parquet": ("#c8643c", "^"),
         "DataFusion, MetaLake": ("#26456e", "D")}


def panel(ax, title: str, ylabel: str, xlabel: str, xs: list[float], names: list[str], series: dict[str, list[float]],
          decades: tuple[int, int], limits: tuple[float, float]) -> dict:
    """A panel's lines on two log scales, and their handles for the legend."""
    lines = {}
    for label, ys in series.items():
        color, marker = STYLE[label]
        lines[label], = ax.plot(xs, ys, color=color, marker=marker, markerfacecolor="none", clip_on=False, zorder=3)
    ax.set(xscale="log", yscale="log", ylim=limits, xlim=(xs[0] / 1.7, xs[-1] * 1.7), ylabel=ylabel, xlabel=xlabel)
    ax.set_xticks(xs, names)
    ax.set_yticks([10.0 ** d for d in range(decades[0], decades[1] + 1)])
    ax.yaxis.set_major_formatter(ticker.FuncFormatter(
        lambda v, _: f"$10^{{{round(math.log10(v))}}}$" if decades[1] > 4 else f"{v:,.0f}"))
    for axis in (ax.xaxis, ax.yaxis):
        axis.set_minor_locator(ticker.NullLocator())
    ax.text(0.5, -0.31, title, transform=ax.transAxes, ha="center", va="top", fontsize=6, fontweight="bold")
    return lines


def save(fig, lines: dict, out: Path, name: str) -> None:
    legend = fig.legend(lines.values(), lines.keys(), loc="upper center", ncol=len(lines), fontsize=5.5, handlelength=1.8,
                        handletextpad=0.4, columnspacing=1.0, borderpad=0.35, borderaxespad=0.15, edgecolor="0.8")
    legend.get_frame().set_linewidth(0.5)
    fig.subplots_adjust(left=0.115, right=0.985, top=0.84, bottom=0.25, wspace=0.34)
    out.mkdir(parents=True, exist_ok=True)
    for suffix in (".pdf", ".png"):
        fig.savefig(out / f"{name}{suffix}", dpi=400)


def main(analysis: Path, out: Path) -> None:
    result = json.loads(analysis.read_text(encoding="utf-8"))
    stats, levels = result["statistics"], result["levels"]
    gb = [stats[f"B/{lv}"]["data_bytes"] / 1e9 for lv in levels]
    names = [f"{round(v):,}" for v in gb]

    def medians(case: str, measure: str, unit: float) -> list[float]:
        return [stats[f"{case}/{lv}"][measure]["median"] / unit for lv in levels]

    fig, (left, right) = plt.subplots(1, 2, figsize=SIZE)
    lines = panel(left, "(a) Network traffic per query", "MB (log scale)", "Data scanned (GB)", gb, names,
                  {"S3": medians("B", "s3_bytes", 1e6), "PostgreSQL": medians("B", "pg_bytes", 1e6)}, (0, 6), (0.8, 3e6))
    lines |= panel(right, "(b) Query time", "Seconds (log scale)", "Data scanned (GB)", gb, names,
                   {"DataFusion, Parquet": medians("A", "t_total_ms", 1e3),
                    "DataFusion, MetaLake": medians("B", "t_total_ms", 1e3)}, (1, 4), (10, 1e4))
    save(fig, lines, out, "q4-full-scan")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
