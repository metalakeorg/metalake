"""Q7's figure for the paper, across both columns: the total time of the queries, and the time of each in two rows on a log
scale, from a session's analysis (results/q7.json), nothing recomputed. The analyzer's own figures (analyze.py) are the
session's record.

    python paper_figures.py results/<session>/results/q7.json figures
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib
import matplotlib.ticker as ticker

matplotlib.use("Agg")
import matplotlib.pyplot as plt

SIZE = (7.0, 2.3)  # inches: PVLDB's two columns
plt.rcParams.update({
    "font.size": 6, "axes.labelsize": 6, "xtick.labelsize": 5.5, "ytick.labelsize": 5.5, "axes.linewidth": 0.5,
    "ytick.major.width": 0.5, "xtick.major.size": 0, "ytick.major.size": 2, "ytick.direction": "in", "xtick.major.pad": 2,
    "ytick.major.pad": 2, "axes.labelpad": 1.5, "pdf.fonttype": 42,
})
# Each case: its key in the analysis, its name, its colour and its bar's side.
CASES = (("A", "DataFusion, Parquet", "#c8643c", -1), ("B", "DataFusion, MetaLake", "#26456e", 1))


def main(analysis: Path, out: Path) -> None:
    result = json.loads(analysis.read_text(encoding="utf-8"))
    cases, queries = result["cases"], result["queries"]
    numbers = list(queries)
    half = (len(numbers) + 1) // 2

    fig = plt.figure(figsize=SIZE)
    grid = fig.add_gridspec(2, 2, width_ratios=(1, 7.4), left=0.052, right=0.997, top=0.9, bottom=0.17, wspace=0.12, hspace=0.27)
    whole, rows = fig.add_subplot(grid[:, 0]), [fig.add_subplot(grid[i, 1]) for i in (0, 1)]
    for case, label, color, side in CASES:
        # The bar is the median of the passes; its line, their range.
        total, low, high = (v / 1e3 for v in (cases[case]["total_ms"], *cases[case]["total_ci"]))
        whole.bar(side * 0.27, total, 0.46, yerr=[[total - low], [high - total]], color=color, label=label, zorder=2,
                  error_kw={"elinewidth": 0.6, "capsize": 1.8, "capthick": 0.6})
        whole.text(side * 0.27, high + 15, f"{total:,.0f}", ha="center", va="bottom", fontsize=5.5)
        for ax, part in zip(rows, (numbers[:half], numbers[half:])):
            ax.bar([i + side * 0.2 for i in range(len(part))], [queries[n][case]["query_ms"] / 1e3 for n in part], 0.4,
                   color=color, linewidth=0, zorder=2)
            ax.set_xticks(range(len(part)), part)
    whole.set(ylim=(0, 1500), xlim=(-0.7, 0.7), ylabel="Seconds")
    whole.set_xticks([])
    whole.set_yticks([0, 500, 1000, 1500])
    whole.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{v:,.0f}"))
    for ax in rows:
        ax.set(yscale="log", ylim=(0.05, 400), xlim=(-0.7, half - 0.3))
        ax.set_yticks([0.1, 1, 10, 100])
        ax.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{v:g}"))
        ax.yaxis.set_minor_locator(ticker.NullLocator())
        ax.grid(axis="y", color="0.9", linewidth=0.4, zorder=0)
    rows[1].set_xlabel("TPC-DS query")
    fig.text(0.178, 0.535, "Seconds (log scale)", rotation=90, ha="center", va="center", fontsize=6)
    for ax, title in ((whole, "(a) Total time"), (rows[1], "(b) Time of each query")):
        box = ax.get_position()
        fig.text((box.x0 + box.x1) / 2, 0.012, title, ha="center", va="bottom", fontsize=6, fontweight="bold")
    legend = fig.legend(*whole.get_legend_handles_labels(), loc="upper center", ncol=2, fontsize=5.5, handlelength=1.2,
                        handleheight=0.7, handletextpad=0.4, columnspacing=1.2, borderpad=0.35, borderaxespad=0.1, edgecolor="0.8")
    legend.get_frame().set_linewidth(0.5)
    out.mkdir(parents=True, exist_ok=True)
    for suffix in (".pdf", ".png"):
        fig.savefig(out / f"q7-tpcds{suffix}", dpi=360)


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
