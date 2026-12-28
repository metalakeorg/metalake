from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib
import matplotlib.ticker as ticker

matplotlib.use("Agg")
import matplotlib.pyplot as plt

SIZE = (1.62, 1.35)
plt.rcParams.update({
    "font.size": 6, "axes.labelsize": 6, "xtick.labelsize": 5.5, "ytick.labelsize": 5.5, "axes.linewidth": 0.5,
    "ytick.major.width": 0.5, "pdf.fonttype": 42,
})


def bars(out: Path, groups: list[str], series: list[tuple[str, list[float]]], decades: tuple[int, int], top: float,
         xlabel: str, ylabel: str) -> None:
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
    ax.legend(frameon=False, loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=2, fontsize=5.5, handlelength=0.9,
              handletextpad=0.4, columnspacing=1.0, borderaxespad=0.2)
    fig.tight_layout(pad=0.2)
    fig.savefig(out)


def main(analysis: Path, out: Path) -> None:
    result = json.loads(analysis.read_text(encoding="utf-8"))
    stats, sizes = result["statistics"], result["sizes"]
    groups = [f"$10^{len(str(size)) - 1}$" for size in sizes]
    out.mkdir(parents=True, exist_ok=True)

    def medians(case: str, measure: str, unit: float) -> list[float]:
        return [stats[f"{case}/{size}/pruned"][measure]["median"] / unit for size in sizes]

    bars(out / "q2-time.pdf", groups, [("Delta Lake", medians("D", "t_plan_ms", 1e3)), ("MetaLake", medians("M", "t_plan_ms", 1e3))],
         (-2, 2), 200, "Number of files", "Time to plan (s, log scale)")
    bars(out / "q2-bytes.pdf", groups,
         [("Delta Lake", medians("D", "store_bytes", 1e6)), ("MetaLake", medians("M", "pg_bytes", 1e6))],
         (-2, 4), 2e4, "Number of files", "Bytes read (MB, log scale)")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
