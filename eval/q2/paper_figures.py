"""Q2's figures as the paper prints them: half a column each, from a session's analysis (results/q2.json), nothing
recomputed. The analyzer's own figures (analyze.py) are the session's record; these are their layout for print.

    python paper_figures.py results/<session>/results/q2.json <paper>/figures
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
CASES = (("D", "Delta Lake", "^", "C0"), ("M", "MetaLake", "o", "C1"))


def file_ticks(ax, sizes: list[int]) -> None:
    """The sizes as the text names them: 10^3 to 10^7."""
    ax.set_xticks(sizes, [f"$10^{len(str(s)) - 1}$" for s in sizes])
    ax.xaxis.set_minor_locator(matplotlib.ticker.NullLocator())


def main(analysis: Path, out: Path) -> None:
    result = json.loads(analysis.read_text(encoding="utf-8"))
    stats, sizes = result["statistics"], result["sizes"]
    out.mkdir(parents=True, exist_ok=True)

    def cells(case: str, measure: str) -> list[dict]:
        return [stats[f"{case}/{size}/pruned"][measure] for size in sizes]

    fig, ax = plt.subplots(figsize=SIZE)
    for case, label, marker, color in CASES:
        cs = cells(case, "t_plan_ms")
        ys = [c["median"] / 1e3 for c in cs]
        err = [[(c["median"] - c["low"]) / 1e3 for c in cs], [(c["high"] - c["median"]) / 1e3 for c in cs]]
        ax.errorbar(sizes, ys, yerr=err, marker=marker, color=color, capsize=1.5, elinewidth=0.5, label=label)
    ax.set(xscale="log", yscale="log", xlabel="Files in the table", ylabel="Time to plan (s)")
    file_ticks(ax, sizes)
    ax.legend(frameon=False, loc="upper left")
    fig.tight_layout(pad=0.2)
    fig.savefig(out / "q2-time.pdf")

    fig, ax = plt.subplots(figsize=SIZE)
    for (case, label, marker, color), measure, source in zip(CASES, ("store_bytes", "pg_bytes"),
                                                             ("S3", "PostgreSQL")):
        ax.plot(sizes, [c["median"] / 1e6 for c in cells(case, measure)], marker=marker, color=color,
                label=f"{label}, {source}")
    ax.set(xscale="log", yscale="log", xlabel="Files in the table", ylabel="Metadata read (MB)")
    file_ticks(ax, sizes)
    ax.legend(frameon=False, loc="upper left")
    fig.tight_layout(pad=0.2)
    fig.savefig(out / "q2-bytes.pdf")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
