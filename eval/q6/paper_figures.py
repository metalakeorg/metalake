"""Q6's figure as the paper prints it: the median time to find and delete 1,000 orphan files in each system at each
table size, as grouped bars on a log scale, from a session's analysis (results/q6.json), nothing recomputed. The
analyzer's own figure (analyze.py) is the session's record.

    python paper_figures.py results/<session>/results/q6.json <paper>/figures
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
# Each system: its key in the analysis, its name, its colour and its bar's place in the group.
SYSTEMS = (("D", "Delta Lake", "C0", -1), ("I", "Iceberg", "C2", 0), ("M", "MetaLake", "C1", 1))
FILES = (1_000, 10_000, 100_000, 1_000_000)


def main(analysis: Path, out: Path) -> None:
    stats = json.loads(analysis.read_text(encoding="utf-8"))["stats"]
    out.mkdir(parents=True, exist_ok=True)

    fig, ax = plt.subplots(figsize=SIZE)
    for system, label, color, place in SYSTEMS:
        ax.bar([i + place * 0.25 for i in range(len(FILES))], [stats[f"{system}/flat/{n}"]["clean_ms"] for n in FILES],
               0.22, color=color, label=label, linewidth=0, zorder=2)
    ax.set(yscale="log", ylim=(1, 2e5), xlabel="Number of files in the table", ylabel="Cleanup latency (ms, log scale)")
    ax.set_xticks(range(len(FILES)), [f"{n:,}" for n in FILES])
    ax.tick_params(axis="x", length=0)
    ax.set_yticks([1, 10, 100, 1e3, 1e4, 1e5])
    ax.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{v:,.0f}"))
    ax.yaxis.set_minor_locator(ticker.NullLocator())
    ax.grid(axis="y", color="0.88", linewidth=0.4, zorder=0)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.legend(frameon=False, loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=3, fontsize=5.5, handlelength=0.9,
              handletextpad=0.4)
    fig.tight_layout(pad=0.2)
    fig.savefig(out / "q6-cleanup-latency.pdf")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
