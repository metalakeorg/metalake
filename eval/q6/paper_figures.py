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
    "ytick.major.width": 0.5, "pdf.fonttype": 42,
})
SYSTEMS = (("D", "Delta Lake", "#c8643c", -1), ("I", "Iceberg", "#4a9a8c", 0), ("M", "MetaLake", "#26456e", 1))
FILES = (1_000, 10_000, 100_000, 1_000_000)


def main(analysis: Path, out: Path) -> None:
    stats = json.loads(analysis.read_text(encoding="utf-8"))["stats"]
    out.mkdir(parents=True, exist_ok=True)

    fig, ax = plt.subplots(figsize=SIZE)
    for system, label, color, place in SYSTEMS:
        ax.bar([i + place * 0.25 for i in range(len(FILES))], [stats[f"{system}/flat/{n}"]["clean_ms"] / 1e3 for n in FILES],
               0.22, color=color, label=label, linewidth=0, zorder=2)
    ax.set(yscale="log", ylim=(0.1, 200), xlabel="Number of files in the table", ylabel="Cleanup latency (s, log scale)")
    ax.set_xticks(range(len(FILES)), [f"{n:,}" for n in FILES])
    ax.tick_params(axis="x", length=0)
    ax.set_yticks([0.1, 1, 10, 100])
    ax.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{v:g}"))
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
