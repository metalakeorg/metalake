"""Q3's figure as the paper prints it, from a session's counted sweeps and its analysis (results/q3.json), nothing
recomputed: p99 latency against the load offered, a panel per operation, between the fleet's demand and the ceiling.
Every sweep is drawn as it ran, since percentiles do not average. The analyzer's own figures are the session's record.

    python paper_figures.py results/<session> <paper>/figures
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib
import matplotlib.ticker as ticker

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from analyze import load

SIZE = (3.33, 1.6)  # inches: PVLDB's column
plt.rcParams.update({
    "font.size": 6, "axes.labelsize": 6, "xtick.labelsize": 5.5, "ytick.labelsize": 5.5, "axes.linewidth": 0.5,
    "xtick.major.width": 0.5, "ytick.major.width": 0.5, "pdf.fonttype": 42,
})
BLUE, INK, MUTED = "#257de0", "#191919", "#666666"
# Each curve: its title, its demand's and its headroom's keys in the analysis.
PANELS = (("A", "Scan plans", "plans_per_s", "plans"),
          ("B", "Commits, 1,000 tables", "commits_per_s", "commits"),
          ("C", "Commits, one table", "per_table_commits_per_s", "one_table"))


def main(session: Path, out: Path) -> None:
    result = json.loads((session / "results" / "q3.json").read_text(encoding="utf-8"))
    sweeps = load(session / "q3.jsonl", session / "steps")
    out.mkdir(parents=True, exist_ok=True)

    fig, axes = plt.subplots(1, len(PANELS), figsize=SIZE, sharey=True)
    for ax, (curve, title, demand_key, headroom_key) in zip(axes, PANELS):
        demand, ceiling = result["demand"][demand_key], result["curves"][curve]["median"]
        ax.axvspan(demand, ceiling, color=BLUE, alpha=0.12, linewidth=0)
        ax.axhline(result["slo_ms"], color=MUTED, linestyle="--", linewidth=0.5)
        ax.axvline(demand, color=MUTED, linewidth=0.7)
        ax.axvline(ceiling, color=BLUE, linewidth=0.7)
        for run in (v for (c, _), v in sorted(sweeps.items()) if c == curve):
            ax.plot([s["rate"] for s in run], [s["latency_us"]["p99"] / 1e3 for s in run], color=BLUE, linewidth=0.7,
                    marker="o", markersize=1.8, markeredgewidth=0)
        ax.text(0.5, 1.15, title, transform=ax.transAxes, ha="center", va="bottom", fontsize=6, color=INK)
        ax.text(0.5, 1.03, f"{ceiling:.0f} vs. {demand:.0f}/s: {result['headroom'][headroom_key]:.1f}×",
                transform=ax.transAxes, ha="center", va="bottom", fontsize=5.5, color=MUTED)
        ax.set(xscale="log", yscale="log", xlim=(18, 4200), ylim=(5, 60000))
        ax.xaxis.set_major_locator(ticker.FixedLocator([100, 1000]))
        ax.xaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{v:,.0f}"))
        ax.xaxis.set_minor_locator(ticker.NullLocator())
        ax.yaxis.set_minor_locator(ticker.NullLocator())
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
    axes[0].yaxis.set_major_locator(ticker.FixedLocator([10, 100, 1000, 10000]))
    axes[0].yaxis.set_major_formatter(ticker.FixedFormatter(["10 ms", "100 ms", "1 s", "10 s"]))
    axes[0].set_ylabel("p99 latency")
    axes[1].set_xlabel("Offered load (operations/s)")
    handles = [plt.Line2D([], [], color=BLUE, linewidth=0.7, marker="o", markersize=1.8),
               plt.Line2D([], [], color=MUTED, linewidth=0.7), plt.Line2D([], [], color=BLUE, linewidth=0.7),
               plt.Line2D([], [], color=MUTED, linewidth=0.5, linestyle="--")]
    labels = ["Run", "Fleet's peak demand", "Max. sustainable throughput", f"p99 limit, {result['slo_ms']} ms"]
    fig.legend(handles, labels, loc="lower center", ncol=4, frameon=False, fontsize=5, handlelength=1.2,
               columnspacing=0.8, handletextpad=0.3, bbox_to_anchor=(0.5, -0.02))
    fig.tight_layout(pad=0.2, w_pad=0.5, rect=(0, 0.085, 1, 1))
    fig.savefig(out / "q3-capacity.pdf")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
