"""Q5's figures as the paper prints them: half a column each, from a session's analysis (results/q5.json), nothing
recomputed. The analyzer's own figures (analyze.py) are the session's record; these are their layout for print.

    python paper_figures.py results/<session>/results/q5.json <paper>/figures
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib
import matplotlib.ticker

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

SIZE = (1.62, 1.35)  # inches: half of PVLDB's 3.33-inch column, less the gap
plt.rcParams.update({
    "font.size": 6, "axes.labelsize": 6, "xtick.labelsize": 5.5, "ytick.labelsize": 5.5, "legend.fontsize": 5,
    "axes.linewidth": 0.5, "xtick.major.width": 0.5, "ytick.major.width": 0.5, "lines.linewidth": 0.8,
    "lines.markersize": 2.5, "pdf.fonttype": 42,
})
SYSTEMS = (("P", "Iceberg on Polaris", "^", "C0"), ("M", "MetaLake", "o", "C1"))


def axes(ax, ylabel: str, ks: list[int]) -> None:
    ax.set(xscale="log", yscale="log", xlabel="Tables per commit", ylabel=ylabel)
    ax.set_xticks(ks, [f"{k:,}" for k in ks])
    ax.xaxis.set_minor_locator(matplotlib.ticker.NullLocator())
    # Five decades in 1.35 inches pack the minor ticks into a solid band.
    ax.yaxis.set_minor_locator(matplotlib.ticker.NullLocator())


def main(analysis: Path, out: Path) -> None:
    result = json.loads(analysis.read_text(encoding="utf-8"))
    stats, ks = result["stats"], result["levels"]
    out.mkdir(parents=True, exist_ok=True)

    fig, ax = plt.subplots(figsize=SIZE)
    for s, label, marker, color in SYSTEMS:
        cells = [stats[f"{s}/{k}"] for k in ks]
        ys = [c["median_ms"] for c in cells]
        err = [[c["median_ms"] - c["median_ci"][0] for c in cells], [c["median_ci"][1] - c["median_ms"] for c in cells]]
        ax.errorbar(ks, ys, yerr=err, marker=marker, color=color, capsize=1.5, elinewidth=0.5, label=label)
        ax.plot(ks, [c["p99_ms"] for c in cells], "--", marker=marker, mfc="none", color=color, linewidth=0.6)
    axes(ax, "Commit latency (ms)", ks)
    ax.set_ylim(1, 1e6)
    ax.legend(frameon=False, loc="upper left")
    fig.tight_layout(pad=0.2)
    fig.savefig(out / "q5-latency.pdf")

    # The analyzer's F2: each median split in two stacked parts, M beside P at each level.
    fig, ax = plt.subplots(figsize=SIZE)
    x = np.arange(len(ks))
    systems = (
        (-0.2, "M", "C1", (("MetaLake, PostgreSQL", lambda c: c["pg_exec_ms"]),
                           ("MetaLake, client", lambda c: c["median_ms"] - c["pg_exec_ms"]))),
        (0.2, "P", "C0", (("Polaris, client staging", lambda c: c["stage_ms"]),
                          ("Polaris, request", lambda c: c["request_ms"]))),
    )
    for offset, s, color, parts in systems:
        bottom = np.zeros(len(ks))
        for i, (label, value) in enumerate(parts):
            values = np.array([value(stats[f"{s}/{k}"]) for k in ks])
            ax.bar(x + offset, values, 0.38, bottom=bottom, color=color, alpha=1.0 - 0.5 * i, linewidth=0,
                   label=label)
            bottom += values
    ax.set(yscale="log", xlabel="Tables per commit", ylabel="Median latency (ms)")
    ax.set_xticks(x, [f"{k:,}" for k in ks])
    ax.yaxis.set_minor_locator(matplotlib.ticker.NullLocator())
    ax.set_ylim(1, 1e8)
    ax.legend(frameon=False, loc="upper left", handlelength=1.2, handletextpad=0.4, labelspacing=0.3)
    fig.tight_layout(pad=0.2)
    fig.savefig(out / "q5-breakdown.pdf")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
