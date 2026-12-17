"""Q4's figures as the paper prints them: half a column each, the medians as grouped bars on a log scale, from a session's
analysis (results/q4.json), nothing recomputed. The analyzer's own figures (analyze.py) are the session's record; these
are their layout for print.

    python paper_figures.py results/<session>/results/q4.json <paper>/figures
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib
import matplotlib.ticker as ticker

matplotlib.use("Agg")
import matplotlib.pyplot as plt

SIZE = (1.62, 1.35)  # inches: half of PVLDB's 3.33-inch column, less the gap
plt.rcParams.update({
    "font.size": 6, "axes.labelsize": 6, "xtick.labelsize": 5.5, "ytick.labelsize": 5.5, "axes.linewidth": 0.5,
    "ytick.major.width": 0.5, "pdf.fonttype": 42,
})


def bars(out: Path, groups: list[str], series: list[tuple[str, list[float]]], decades: tuple[int, int], top: float,
         xlabel: str, ylabel: str) -> None:
    """Two bars per group: the first series in blue, MetaLake's in orange."""
    fig, ax = plt.subplots(figsize=SIZE)
    for (label, values), color, side in zip(series, ("C0", "C1"), (-1, 1)):
        ax.bar([i + side * 0.19 for i in range(len(groups))], values, 0.34, color=color, label=label, linewidth=0, zorder=2)
    ax.set(yscale="log", ylim=(10.0 ** decades[0], top), xlabel=xlabel)
    ax.set_ylabel(ylabel, labelpad=1.5, linespacing=1.0)
    ax.set_xticks(range(len(groups)), groups)
    ax.tick_params(axis="x", length=0)
    ax.tick_params(axis="y", length=2, pad=1.5)
    ax.set_yticks([10.0 ** d for d in range(decades[0], decades[1] + 1)])
    ax.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{v:,.0f}" if v >= 1 else f"{v:g}"))
    ax.yaxis.set_minor_locator(ticker.NullLocator())
    ax.grid(axis="y", color="0.88", linewidth=0.4, zorder=0)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    # One name per line: side by side, "DataFusion, MetaLake" does not fit half a column.
    ax.legend(frameon=False, loc="lower center", bbox_to_anchor=(0.5, 1.0), fontsize=5.5, handlelength=0.9,
              handletextpad=0.4, labelspacing=0.2, borderaxespad=0.2)
    fig.tight_layout(pad=0.2)
    fig.savefig(out)


def main(analysis: Path, out: Path) -> None:
    result = json.loads(analysis.read_text(encoding="utf-8"))
    stats, levels = result["statistics"], result["levels"]
    groups = [f"{round(stats[f'B/{lv}']['data_bytes'] / 1e9):,}" for lv in levels]
    out.mkdir(parents=True, exist_ok=True)

    def medians(case: str, measure: str, unit: float) -> list[float]:
        return [stats[f"{case}/{lv}"][measure]["median"] / unit for lv in levels]

    bars(out / "q4-bytes.pdf", groups, [("S3", medians("B", "s3_bytes", 1e6)), ("PostgreSQL", medians("B", "pg_bytes", 1e6))],
         (0, 6), 2e6, "Data scanned (GB)", "Network traffic per\nquery (MB, log scale)")
    bars(out / "q4-time.pdf", groups, [("DataFusion, Parquet", medians("A", "t_total_ms", 1e3)),
                                         ("DataFusion, MetaLake", medians("B", "t_total_ms", 1e3))],
         (0, 4), 2e4, "Data scanned (GB)", "Query time (s, log scale)")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
