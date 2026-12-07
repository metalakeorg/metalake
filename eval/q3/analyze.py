"""Q3's analysis: the log and the sweeps' steps in, the pre-registration's ceilings, verdicts and figures out.

    python analyze.py --prereg preregistration.toml --log q3.jsonl --steps steps/ --results results/ \
        [--rds-cpu rds-cpu.jsonl]

writes `results/q3.json` (every sweep's ceiling, each curve's median, the headroom over the demand and the five
verdicts), `results/q3.md` (the same as tables) and the figures F1 and F2 as PDF and PNG. Only sweeps that counted
are read, the last one of each curve and repetition. The ceiling's rule is applied again here, from each step's
numbers: the generator applied it only to know when to stop. --rds-cpu, the instance's CPU as Enhanced Monitoring
reported it (one JSON line per second: {"at": ISO time, "cpu": percent}), says whether a ceiling was the server's.
"""

from __future__ import annotations

import argparse
import json
import tomllib
from datetime import datetime
from pathlib import Path

import numpy as np

CURVES = ("A", "B", "C")
LABELS = {"A": "A: plans", "B": "B: commits, distinct tables", "C": "C: commits, one table"}
COLORS = {"A": "C0", "B": "C1", "C": "C2"}
WAITS = ("CPU", "Lock", "LWLock", "IO", "IPC", "Client", "Timeout", "Activity", "BufferPin", "Extension")


def passes(step: dict, slo_ms: float) -> bool:
    """The pre-registration's rule: served at least 99 % of what was offered, p99 within the budget, nothing failed."""
    return (step["scheduled"] > 0 and step["served"] >= 0.99 * step["scheduled"]
            and step["latency_us"]["p99"] <= slo_ms * 1000 and step["error_count"] == 0)


def ceiling(steps: list[dict], slo_ms: float) -> int | None:
    """The index of the last passing step before the first failing one; None if the first fails."""
    last = None
    for i, step in enumerate(steps):
        if not passes(step, slo_ms):
            break
        last = i
    return last


def bootstrap_ratio(a: list[float], b: list[float], seed: int, resamples: int = 10_000) -> tuple[float, float]:
    """The 95 % percentile bootstrap CI of median(a) / median(b), each side's sweeps resampled on its own."""
    rng = np.random.default_rng(seed)
    a_, b_ = np.asarray(a, dtype=float), np.asarray(b, dtype=float)
    ratios = np.median(rng.choice(a_, (resamples, len(a_))), axis=1) / np.median(
        rng.choice(b_, (resamples, len(b_))), axis=1)
    low, high = np.percentile(ratios, [2.5, 97.5])
    return float(low), float(high)


def load(log: Path, steps_dir: Path) -> dict[tuple[str, int], list[dict]]:
    """Each curve and repetition's steps, from its last sweep that counted."""
    chosen: dict[tuple[str, int], str] = {}
    for line in log.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        if row.get("kind") == "sweep" and row.get("valid"):
            chosen[(row["curve"], row["sweep"])] = row["steps_file"]
    sweeps = {}
    for key, name in chosen.items():
        lines = [json.loads(l) for l in (steps_dir / name).read_text(encoding="utf-8").splitlines()]
        sweeps[key] = [l for l in lines if l.get("event") == "step"]
    return sweeps


def types(waits: dict) -> dict[str, int]:
    """The waits by wait_event_type alone: the keys without an event."""
    return {k: v for k, v in (waits or {}).items() if ":" not in k}


def read_rds_cpu(path: Path | None) -> list[tuple[datetime, float]]:
    if not path:
        return []
    rows = [json.loads(l) for l in path.read_text(encoding="utf-8").splitlines() if l.strip()]
    return sorted((datetime.fromisoformat(r["at"].replace("Z", "+00:00")), float(r["cpu"])) for r in rows)


def server_cpu(cpu: list[tuple[datetime, float]], step: dict) -> float | None:
    """The instance's mean CPU over a step's measured window, in percent."""
    window = step.get("window") or {}
    if not cpu or not window.get("start"):
        return None
    start = datetime.fromisoformat(window["start"].replace("Z", "+00:00"))
    end = datetime.fromisoformat(window["end"].replace("Z", "+00:00"))
    inside = [c for at, c in cpu if start <= at <= end]
    return sum(inside) / len(inside) if inside else None


def analyze(prereg: dict, sweeps: dict[tuple[str, int], list[dict]], cpu: list[tuple[datetime, float]]) -> dict:
    design, demand = prereg["design"], prereg["demand"]
    slo = design["ceiling"]["slo_ms"]
    wanted = design["load"]["sweeps"]
    per_sweep, curves = [], {}
    for (curve, i), steps in sorted(sweeps.items()):
        top = ceiling(steps, slo)
        step = steps[top] if top is not None else None
        waits = types(step["waits"]) if step else {}
        total = sum(waits.values())
        busiest = max(waits, key=waits.get) if waits else None
        pg_cpu = server_cpu(cpu, step) if step else None
        # A ceiling with the server's CPU to spare and no wait holding most samples is the client's, not the server's.
        # CPU is a backend waiting on nothing: only the waits proper can say the server held the load back.
        held = max((v for k, v in waits.items() if k != "CPU"), default=0)
        client_bound = None
        if pg_cpu is not None:
            client_bound = pg_cpu < 80 and not (total and held / total > 0.5)
        per_sweep.append({
            "curve": curve, "sweep": i, "steps": len(steps), "ceiling_k": steps[top]["k"] if step else None,
            "ceiling_rate": step["rate"] if step else 0.0, "served_rate": step["served_rate"] if step else 0.0,
            "p99_ms": step["latency_us"]["p99"] / 1000 if step else None,
            "next_rate": steps[top + 1]["rate"] if step and top + 1 < len(steps) else None,
            "waits": waits, "most_waited": busiest, "server_cpu": pg_cpu, "client_bound": client_bound,
            "pg_calls_per_op": step["pg"]["calls"] / max(step["served"], 1) if step and step.get("pg") else None,
            "pg_exec_ms_per_op": step["pg"]["exec_ms"] / max(step["served"], 1) if step and step.get("pg") else None,
        })
    for curve in CURVES:
        mine = [s for s in per_sweep if s["curve"] == curve]
        rates = [s["ceiling_rate"] for s in mine]
        curves[curve] = {
            "sweeps": len(mine), "complete": len(mine) >= wanted, "ceilings": rates,
            "median": float(np.median(rates)) if rates else None,
            "range": [min(rates), max(rates)] if rates else None,
        }
    med = {c: curves[c]["median"] for c in CURVES}
    headroom = {
        "plans": med["A"] / demand["plans_per_s"] if med["A"] else None,
        "commits": med["B"] / demand["commits_per_s"] if med["B"] else None,
        "one_table": med["C"] / demand["per_table_commits_per_s"] if med["C"] else None,
        "clusters_served": med["A"] / demand["per_cluster"] if med["A"] else None,
    }
    b, c = curves["B"]["ceilings"], curves["C"]["ceilings"]
    ratio = med["B"] / med["C"] if med["B"] and med["C"] else None
    ci = bootstrap_ratio(b, c, design["seed"]) if b and c else (None, None)
    c_sweeps = [s for s in per_sweep if s["curve"] == "C"]
    verdicts = {
        "H1": bool(med["A"] and med["A"] >= 2 * demand["plans_per_s"]),
        "H2": bool(med["B"] and med["B"] >= 2 * demand["commits_per_s"]),
        "H3": bool(ratio and ratio > 1 and ci[0] is not None and ci[0] > 1),
        "H4": bool(c_sweeps and all(s["most_waited"] == "Lock" for s in c_sweeps)),
        "H5": bool(med["C"] and med["C"] >= 2 * demand["per_table_commits_per_s"]),
    }
    return {"slo_ms": slo, "demand": {k: demand[k] for k in ("plans_per_s", "commits_per_s", "per_cluster",
                                                             "per_table_commits_per_s")},
            "sweeps": per_sweep, "curves": curves, "headroom": headroom,
            "b_over_c": {"ratio": ratio, "ci95": list(ci)}, "verdicts": verdicts}


def table(result: dict) -> str:
    rows = ["| Curve | Sweeps | Ceilings (op/s) | Median | Range |", "|---|---|---|---|---|"]
    for c in CURVES:
        x = result["curves"][c]
        rows.append(f"| {LABELS[c]} | {x['sweeps']} | {', '.join(f'{r:.0f}' for r in x['ceilings'])} | "
                    f"{x['median'] or 0:.0f} | {x['range']} |")
    h, d = result["headroom"], result["demand"]
    fmt = lambda v: "n/a" if v is None else f"{v:.1f}x"
    served = "n/a" if h["clusters_served"] is None else f"{h['clusters_served']:.0f} clusters"
    rows += ["", "| Against | Demand | Headroom |", "|---|---|---|",
             f"| Plans, the whole trace's busiest minute | {d['plans_per_s']:.1f}/s | {fmt(h['plans'])} |",
             f"| Commits, the whole trace's busiest minute | {d['commits_per_s']:.1f}/s | {fmt(h['commits'])} |",
             f"| Commits, the busiest table's minute | {d['per_table_commits_per_s']:.1f}/s | {fmt(h['one_table'])} |",
             f"| Plans of the p99 cluster | {d['per_cluster']:.1f}/s | {served} |",
             "", f"B / C: {result['b_over_c']['ratio']}, 95 % CI {result['b_over_c']['ci95']}", "",
             "| Hypothesis | Verdict |", "|---|---|"]
    rows += [f"| {h} | {'passes' if v else 'fails'} |" for h, v in result["verdicts"].items()]
    return "\n".join(rows) + "\n"


def median_sweep(result: dict, sweeps: dict, curve: str) -> list[dict] | None:
    """The sweep whose ceiling is its curve's median, to draw."""
    mine = sorted((s for s in result["sweeps"] if s["curve"] == curve), key=lambda s: s["ceiling_rate"])
    return sweeps[(curve, mine[len(mine) // 2]["sweep"])] if mine else None


def figures(result: dict, sweeps: dict, out: Path) -> list[Path]:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    written = []
    fig, ax = plt.subplots(figsize=(6.4, 4.2))
    slo = result["slo_ms"]
    for curve in CURVES:
        steps = median_sweep(result, sweeps, curve)
        if not steps:
            continue
        x = [s["served_rate"] for s in steps]
        y = [s["latency_us"]["p99"] / 1000 for s in steps]
        ax.plot(x, y, marker="o", color=COLORS[curve], label=LABELS[curve])
        top = ceiling(steps, slo)
        if top is not None:
            ax.plot(x[top], y[top], marker="*", markersize=14, color=COLORS[curve])
    d = result["demand"]
    for value, curve, what in ((d["plans_per_s"], "A", "plans"), (d["commits_per_s"], "B", "commits"),
                               (d["per_table_commits_per_s"], "C", "one table")):
        ax.axvline(value, color=COLORS[curve], linestyle=":", linewidth=1)
        ax.text(value, ax.get_ylim()[1] if ax.lines else slo, f" Redset {what}", rotation=90, va="top",
                fontsize=7, color=COLORS[curve])
    ax.axhline(slo, color="grey", linestyle="--", linewidth=0.8)
    ax.set(xscale="log", yscale="log", xlabel="Served (operations per second)", ylabel="p99 latency (ms)",
           title="F1: latency against throughput, one db.r7g.2xlarge")
    ax.legend(frameon=False, fontsize=8)
    fig.tight_layout()
    written += save(fig, out / "f1-latency-throughput")

    fig, axes = plt.subplots(1, 3, figsize=(10, 3.4), sharey=True)
    for ax, curve in zip(axes, CURVES):
        steps = median_sweep(result, sweeps, curve) or []
        bottoms = np.zeros(len(steps))
        for kind in WAITS:
            shares = np.array([types(s.get("waits")).get(kind, 0) / max(sum(types(s.get("waits")).values()), 1)
                               for s in steps])
            if shares.any():
                ax.bar(range(len(steps)), shares, bottom=bottoms, label=kind)
                bottoms += shares
        ax.set_xticks(range(len(steps)), [f"{s['rate']:.0f}" for s in steps], rotation=90, fontsize=7)
        ax.set(title=LABELS[curve], xlabel="Offered (op/s)")
    axes[0].set_ylabel("Share of sampled waits")
    axes[-1].legend(frameon=False, fontsize=7, loc="upper left", bbox_to_anchor=(1, 1))
    fig.suptitle("F2: where each curve waits, step by step")
    fig.tight_layout()
    written += save(fig, out / "f2-waits")
    return written


def save(fig, stem: Path) -> list[Path]:
    paths = []
    for ext in ("pdf", "png"):
        path = stem.with_suffix(f".{ext}")
        fig.savefig(path, dpi=200)
        paths.append(path)
    import matplotlib.pyplot as plt

    plt.close(fig)
    return paths


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--prereg", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True)
    parser.add_argument("--steps", type=Path, required=True)
    parser.add_argument("--results", type=Path, required=True)
    parser.add_argument("--rds-cpu", type=Path)
    args = parser.parse_args(argv)
    prereg = tomllib.loads(args.prereg.read_text(encoding="utf-8"))
    sweeps = load(args.log, args.steps)
    result = analyze(prereg, sweeps, read_rds_cpu(args.rds_cpu))
    args.results.mkdir(parents=True, exist_ok=True)
    (args.results / "q3.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    (args.results / "q3.md").write_text(table(result), encoding="utf-8")
    figures(result, sweeps, args.results)
    print(table(result))
    return result


if __name__ == "__main__":
    main()
