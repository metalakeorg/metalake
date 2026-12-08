"""Q3's figures as the paper prints them: half a column each, from a session's counted sweeps and its analysis
(results/q3.json), nothing recomputed but medians and sums. The analyzer's own figures are the session's record.

    python paper_figures.py results/<session> <paper>/figures
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib
import numpy as np

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from analyze import CURVES, load, types

SIZE = (1.62, 1.35)  # inches: half of PVLDB's 3.33-inch column, less the gap
plt.rcParams.update({
    "font.size": 6, "axes.labelsize": 6, "xtick.labelsize": 5.5, "ytick.labelsize": 5.5, "legend.fontsize": 4.5,
    "axes.linewidth": 0.5, "xtick.major.width": 0.5, "ytick.major.width": 0.5, "lines.linewidth": 0.8,
    "lines.markersize": 2.5, "pdf.fonttype": 42,
})
SHORT = {"A": "Plans", "B": "1,000 tables", "C": "One table"}  # commits to each, as the text names them
MARKERS = {"A": "o", "B": "s", "C": "^"}
COLORS = {"A": "C0", "B": "C1", "C": "C2"}
DEMAND = {"A": "plans_per_s", "B": "commits_per_s", "C": "per_table_commits_per_s"}
KINDS = (("CPU", "CPU", "C0"), ("Lock", "Lock", "C2"), ("LWLock", "LWLock", "C1"), ("IO", "IO", "C3"),
         (None, "Other", "0.75"))


def main(session: Path, out: Path) -> None:
    result = json.loads((session / "results" / "q3.json").read_text(encoding="utf-8"))
    sweeps = load(session / "q3.jsonl", session / "steps")
    out.mkdir(parents=True, exist_ok=True)
    ceilings = {c: int(np.median([s["ceiling_k"] for s in result["sweeps"] if s["curve"] == c])) for c in CURVES}

    def steps(curve: str) -> list[list[dict]]:
        # The curve's sweeps, step by step: the ladder is the same in each, so step k lines up across them.
        mine = [v for (c, _), v in sorted(sweeps.items()) if c == curve]
        return [list(k) for k in zip(*mine)]

    fig, ax = plt.subplots(figsize=SIZE)
    for curve in CURVES:
        by_k = steps(curve)
        x = [np.median([s["served_rate"] for s in k]) for k in by_k]
        y = [np.median([s["latency_us"]["p99"] for s in k]) / 1e3 for k in by_k]
        ax.plot(x, y, marker=MARKERS[curve], color=COLORS[curve], label=SHORT[curve])
        top = ceilings[curve]
        ax.plot(x[top], y[top], marker=MARKERS[curve], markersize=6, markerfacecolor="none",
                markeredgewidth=0.6, color=COLORS[curve])
        ax.axvline(result["demand"][DEMAND[curve]], color=COLORS[curve], linestyle=":", linewidth=0.6)
    ax.axhline(result["slo_ms"], color="0.5", linestyle="--", linewidth=0.5)
    ax.set(xscale="log", yscale="log", xlabel="Served (operations/s)", ylabel="p99 latency (ms)")
    ax.plot([], [], color="0.4", linestyle=":", linewidth=0.6, label="Redset's peak")
    ax.legend(frameon=False, loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=2, handlelength=1.3,
              columnspacing=0.5, handletextpad=0.4, borderaxespad=0.2)
    fig.tight_layout(pad=0.2)
    fig.savefig(out / "q3-latency.pdf")

    fig, ax = plt.subplots(figsize=SIZE)
    bars, ticks = [], []
    for curve in CURVES:
        by_k = steps(curve)
        for k in (ceilings[curve], ceilings[curve] + 1):
            pooled: dict[str, int] = {}
            for s in by_k[k]:
                for kind, n in types(s.get("waits")).items():
                    pooled[kind] = pooled.get(kind, 0) + n
            bars.append(pooled)
            rate = by_k[k][0]["rate"]
            ticks.append(f"{rate / 1e3:.1f}k" if rate >= 1e3 else f"{rate:.0f}")
    xs = np.arange(len(bars)) + np.repeat(np.arange(len(CURVES)) * 0.6, 2)
    bottom = np.zeros(len(bars))
    named = {k for k, _, _ in KINDS if k}
    for kind, label, color in KINDS:
        share = np.array([(b.get(kind, 0) if kind else sum(v for k, v in b.items() if k not in named))
                          / max(sum(b.values()), 1) for b in bars])
        ax.bar(xs, share, bottom=bottom, width=0.8, color=color, label=label, linewidth=0)
        bottom += share
    ax.set_xticks(xs, ticks, fontsize=4.5)
    ax.tick_params(axis="x", length=0, pad=1.5)
    for i, curve in enumerate(CURVES):
        ax.text(xs[2 * i:2 * i + 2].mean(), -0.11, SHORT[curve], transform=ax.get_xaxis_transform(),
                ha="center", va="top", fontsize=5)
    ax.set(ylim=(0, 1), ylabel="Share of sampled waits")
    ax.set_xlabel("Ceiling, next step (offered/s)", labelpad=7)
    ax.legend(frameon=False, loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=5, handlelength=0.8,
              columnspacing=0.6, handletextpad=0.3)
    fig.tight_layout(pad=0.2)
    fig.savefig(out / "q3-waits.pdf")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
