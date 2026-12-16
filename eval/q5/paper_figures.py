"""Q5's figure as the paper prints it: the median commit latency of both systems at each number of tables, as grouped
bars on a log scale, from a session's analysis (results/q5.json), nothing recomputed. The analyzer's own figures
(analyze.py) are the session's record.

    python paper_figures.py results/<session>/results/q5.json <paper>/figures
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib
import matplotlib.ticker as ticker

matplotlib.use("Agg")
import matplotlib.pyplot as plt

SIZE = (3.33, 1.6)  # inches: PVLDB's column
plt.rcParams.update({
    "font.size": 6, "axes.labelsize": 6, "xtick.labelsize": 5.5, "ytick.labelsize": 5.5, "axes.linewidth": 0.5,
    "ytick.major.width": 0.5, "pdf.fonttype": 42,
})
# Each system: its key in the analysis, its name, its colour and the side of the group its bar takes.
SYSTEMS = (("P", "Iceberg on Polaris", "C0", -1), ("M", "MetaLake", "C1", 1))


def main(analysis: Path, out: Path) -> None:
    result = json.loads(analysis.read_text(encoding="utf-8"))
    stats, ks = result["stats"], result["levels"]
    out.mkdir(parents=True, exist_ok=True)

    fig, ax = plt.subplots(figsize=SIZE)
    for system, label, color, side in SYSTEMS:
        ax.bar([i + side * 0.17 for i in range(len(ks))], [stats[f"{system}/{k}"]["median_ms"] for k in ks], 0.3,
               color=color, label=label, linewidth=0, zorder=2)
    ax.set(yscale="log", ylim=(1, 2e5), xlabel="Number of tables per commit", ylabel="Commit latency (ms, log scale)")
    ax.set_xticks(range(len(ks)), [f"{k:,}" for k in ks])
    ax.tick_params(axis="x", length=0)
    ax.set_yticks([1, 10, 100, 1e3, 1e4, 1e5])
    ax.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{v:,.0f}"))
    ax.yaxis.set_minor_locator(ticker.NullLocator())
    ax.grid(axis="y", color="0.88", linewidth=0.4, zorder=0)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.legend(frameon=False, loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=2, fontsize=5.5, handlelength=0.9,
              handletextpad=0.4)
    fig.tight_layout(pad=0.2)
    fig.savefig(out / "q5-commit-latency.pdf")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
