from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib
import matplotlib.ticker as ticker

matplotlib.use("Agg")
import matplotlib.pyplot as plt

SIZE = (3.33, 1.6)
plt.rcParams.update({
    "font.size": 6, "axes.labelsize": 6, "xtick.labelsize": 5.5, "ytick.labelsize": 5.5, "axes.linewidth": 0.5,
    "xtick.major.width": 0.5, "ytick.major.width": 0.5, "xtick.major.size": 2, "ytick.major.size": 2, "xtick.direction": "in",
    "ytick.direction": "in", "xtick.major.pad": 2, "ytick.major.pad": 2, "axes.labelpad": 1.5, "pdf.fonttype": 42,
})
CASES = (("A", "DataFusion, Parquet", "#c8643c", 0), ("B", "DataFusion, MetaLake", "#26456e", 0.54))
LIMITS = (0.04, 400)
NAMED = {"61": (3, -1, "left"), "21": (3, -3, "left"), "78": (-4, 2, "right")}


def main(analysis: Path, out: Path) -> None:
    result = json.loads(analysis.read_text(encoding="utf-8"))
    cases, queries = result["cases"], result["queries"]

    fig, (whole, each) = plt.subplots(1, 2, figsize=SIZE, gridspec_kw={"width_ratios": (1, 1.75)})
    for case, label, color, place in CASES:
        total, low, high = (v / 1e3 for v in (cases[case]["total_ms"], *cases[case]["total_ci"]))
        whole.bar(place, total, 0.46, yerr=[[total - low], [high - total]], color=color, label=label, zorder=2,
                  error_kw={"elinewidth": 0.6, "capsize": 1.8, "capthick": 0.6})
        whole.text(place, high + 15, f"{total:,.0f}", ha="center", va="bottom", fontsize=5.5)
    whole.set(ylim=(0, 1500), xlim=(-0.5, 1.04), ylabel="Seconds")
    whole.set_xticks([])
    whole.set_yticks([0, 500, 1000, 1500])
    whole.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{v:,.0f}"))

    points = {n: tuple(q[case]["query_ms"] / 1e3 for case in "AB") for n, q in queries.items()}
    each.plot(LIMITS, LIMITS, color="0.45", linewidth=0.6, zorder=1)
    each.scatter(*zip(*points.values()), s=6, facecolor="none", edgecolor=CASES[1][2], linewidth=0.6, zorder=2)
    for n, (dx, dy, side) in NAMED.items():
        each.annotate(f"Q{n}", points[n], xytext=(dx, dy), textcoords="offset points", fontsize=5, ha=side, va="center")
    each.set(xscale="log", yscale="log", xlim=LIMITS, ylim=LIMITS, xlabel="Parquet (s, log scale)",
             ylabel="MetaLake (s, log scale)")
    for axis in (each.xaxis, each.yaxis):
        axis.set_major_locator(ticker.FixedLocator([0.1, 1, 10, 100]))
        axis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{v:g}"))
        axis.set_minor_locator(ticker.NullLocator())

    fig.subplots_adjust(left=0.115, right=0.985, top=0.87, bottom=0.235, wspace=0.36)
    for ax, title in ((whole, "(a) Total time"), (each, "(b) Time of each query")):
        box = ax.get_position()
        fig.text((box.x0 + box.x1) / 2, 0.015, title, ha="center", va="bottom", fontsize=6, fontweight="bold")
    legend = fig.legend(*whole.get_legend_handles_labels(), loc="upper center", ncol=2, fontsize=5.5, handlelength=1.2,
                        handleheight=0.7, handletextpad=0.4, columnspacing=1.2, borderpad=0.35, borderaxespad=0.15, edgecolor="0.8")
    legend.get_frame().set_linewidth(0.5)
    out.mkdir(parents=True, exist_ok=True)
    for suffix in (".pdf", ".png"):
        fig.savefig(out / f"q7-tpcds{suffix}", dpi=400)


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
