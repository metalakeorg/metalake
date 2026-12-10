"""Q4's figures as the paper prints them: half a column each, from a session's analysis (results/q4.json), nothing
recomputed. The analyzer's own figures (analyze.py) are the session's record; these are their layout for print.

    python paper_figures.py results/<session>/results/q4.json <paper>/figures
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib
import matplotlib.ticker

matplotlib.use("Agg")
import matplotlib.pyplot as plt

SIZE = (1.62, 1.35)  # inches: half of PVLDB's 3.33-inch column, less the gap
plt.rcParams.update({
    "font.size": 6, "axes.labelsize": 6, "xtick.labelsize": 5.5, "ytick.labelsize": 5.5, "legend.fontsize": 5,
    "axes.linewidth": 0.5, "xtick.major.width": 0.5, "ytick.major.width": 0.5, "lines.linewidth": 0.8,
    "lines.markersize": 2.5, "pdf.fonttype": 42,
})


def gb_ticks(ax) -> None:
    """The levels as the text names them: 1 GB to 1 TB."""
    ax.set_xticks([1, 10, 100, 1000], ["1", "10", "100", "1,000"])
    ax.xaxis.set_minor_locator(matplotlib.ticker.NullLocator())


def main(analysis: Path, out: Path) -> None:
    result = json.loads(analysis.read_text(encoding="utf-8"))
    stats, levels = result["statistics"], result["levels"]
    gb = [stats[f"B/{lv}"]["data_bytes"] / 1e9 for lv in levels]
    out.mkdir(parents=True, exist_ok=True)

    fig, ax = plt.subplots(figsize=SIZE)
    ax.plot(gb, [stats[f"B/{lv}"]["s3_bytes"]["median"] / 1e6 for lv in levels], marker="s", label="S3")
    ax.plot(gb, [stats[f"B/{lv}"]["pg_bytes"]["median"] / 1e6 for lv in levels], marker="o", label="PostgreSQL")
    ax.set(xscale="log", yscale="log", xlabel="Data scanned (GB)", ylabel="Network traffic\nper query (MB)")
    gb_ticks(ax)
    # Six decades in 1.35 inches pack the minor ticks into a solid band.
    ax.yaxis.set_minor_locator(matplotlib.ticker.NullLocator())
    ax.legend(frameon=False, loc="center right")
    fig.tight_layout(pad=0.2)
    fig.savefig(out / "q4-bytes.pdf")

    fig, ax = plt.subplots(figsize=SIZE)
    for case, label, marker in (("A", "DataFusion, Parquet", "^"), ("B", "DataFusion, MetaLake", "o")):
        cells = [stats[f"{case}/{lv}"]["t_total_ms"] for lv in levels]
        ys = [c["median"] / 1e3 for c in cells]
        err = [[(c["median"] - c["low"]) / 1e3 for c in cells], [(c["high"] - c["median"]) / 1e3 for c in cells]]
        ax.errorbar(gb, ys, yerr=err, marker=marker, capsize=1.5, elinewidth=0.5, label=label)
    ax.set(xscale="log", yscale="log", xlabel="Data scanned (GB)", ylabel="Query time (s)")
    gb_ticks(ax)
    # The curves climb to the top right corner at 1 TB: headroom keeps the legend above them.
    ax.set_ylim(top=4 * max(c["high"] for case in "AB" for c in (stats[f"{case}/{lv}"]["t_total_ms"] for lv in levels)) / 1e3)
    ax.legend(frameon=False, loc="upper left")
    fig.tight_layout(pad=0.2)
    fig.savefig(out / "q4-time.pdf")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
