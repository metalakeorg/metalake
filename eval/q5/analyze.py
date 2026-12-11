"""Q5's analysis: the log and the blocks' commit lines in, the pre-registration's statistics, verdicts and figures out.

    python analyze.py --prereg preregistration.toml --log q5.jsonl --commits commits/ --results results/

writes `results/q5.json` (every statistic, every ratio, the slopes and the three verdicts), `results/q5.md` (the same as
tables) and the figures F1 and F2 as PDF and PNG. Only blocks that counted are read, the last one of each system and
level; only measured commits that answered count toward latency. A level with a missing block is reported incomplete.
The median's interval is Q2's, cloned; Q2's analyzer stays as it analyzed Q2.
"""

from __future__ import annotations

import argparse
import json
import math
import tomllib
from pathlib import Path

import numpy as np

SYSTEMS = ("M", "P")
LABELS = {"M": "MetaLake", "P": "Iceberg on Polaris"}
COLORS = {"M": "C1", "P": "C0"}


def quantile_interval(values: list[float], q: float, level: float = 0.95) -> tuple[float, float, float]:
    """The distribution-free CI of the q-quantile from order statistics: the narrowest [x(l), x(u)] around rank n*q
    whose binomial coverage reaches `level`, and that coverage; [min, max] when none does."""
    x, n = sorted(values), len(values)
    cdf = [0.0] * (n + 1)
    for i in range(n + 1):
        cdf[i] = (cdf[i - 1] if i else 0.0) + math.comb(n, i) * q**i * (1 - q) ** (n - i)
    centre = min(max(int(math.floor(n * q)), 1), n)
    best = (x[0], x[-1], 1.0 - q**n - (1 - q) ** n)
    for width in range(1, n):
        for lo in range(max(1, centre - width), centre + 1):
            hi = lo + width
            if hi > n:
                continue
            coverage = cdf[hi - 1] - cdf[lo - 1]  # P(lo <= B < hi), B ~ Binomial(n, q)
            if coverage >= level:
                return x[lo - 1], x[hi - 1], coverage
    return best


def bootstrap(a: list[float], b: list[float], rng: np.random.Generator, resamples: int) -> np.ndarray:
    """Resampled median(b) / median(a), each side resampled on its own."""
    a_, b_ = np.asarray(a), np.asarray(b)
    return np.median(rng.choice(b_, (resamples, len(b_))), axis=1) / np.median(rng.choice(a_, (resamples, len(a_))),
                                                                                axis=1)


def load(log: Path, commits_dir: Path) -> tuple[dict[tuple[str, int], list[dict]], dict[tuple[str, int], dict]]:
    """The last block that counted for each system and level: its commit lines, and its log row."""
    rows, blocks = {}, {}
    for line in log.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        if row.get("kind") == "block" and row.get("valid"):
            rows[(row["system"], row["k"])] = row
    for key, row in rows.items():
        path = commits_dir / row["commits_file"]
        blocks[key] = [json.loads(l) for l in path.read_text(encoding="utf-8").splitlines()]
    return blocks, rows


def measured(lines: list[dict]) -> list[dict]:
    return [l for l in lines if l.get("event") == "commit" and not l.get("warmup")]


def median_of(rows: list[dict], field: str) -> float | None:
    values = [r[field] for r in rows if r.get(field) is not None]
    return float(np.median(values)) if values else None


def net_median(rows: list[dict], side: str, port: str) -> float | None:
    """Median bytes per commit on one port, both directions, as one side's counters saw them."""
    values = [r[side][f"{port}_in"] + r[side][f"{port}_out"] for r in rows if r.get(side)]
    return float(np.median(values)) if values else None


def s3_median(rows: list[dict]) -> float | None:
    values = [sum(r["s3"].values()) for r in rows if r.get("s3")]
    return float(np.median(values)) if values else None


def summarize(lines: list[dict]) -> dict:
    rows = measured(lines)
    ok = [r for r in rows if r.get("ok")]
    t = [r["t_commit_ms"] for r in ok]
    lo, hi, coverage = quantile_interval(t, 0.5)
    p99_lo, p99_hi, p99_coverage = quantile_interval(t, 0.99)
    index = np.asarray([r["index"] for r in ok], dtype=float)
    drift = float(np.polyfit(index, t, 1)[0]) if len(ok) > 2 else None
    return {
        "commits": len(rows), "failed": len(rows) - len(ok),
        "median_ms": float(np.median(t)), "median_ci": [lo, hi], "median_ci_coverage": coverage,
        "p95_ms": float(np.percentile(t, 95)), "p99_ms": float(np.percentile(t, 99)), "p99_ci": [p99_lo, p99_hi],
        "p99_ci_coverage": p99_coverage, "max_ms": max(t),
        "stage_ms": median_of(ok, "t_stage_ms"), "request_ms": median_of(ok, "t_request_ms"),
        "pg_calls": median_of(ok, "pg_calls"), "pg_exec_ms": median_of(ok, "pg_exec_ms"),
        "client_pg_bytes": net_median(ok, "client_net", "pg"), "client_s3_bytes": net_median(ok, "client_net", "s3"),
        "server_pg_bytes": net_median(ok, "server_net", "pg"), "server_s3_bytes": net_median(ok, "server_net", "s3"),
        "client_s3_requests": s3_median(ok), "drift_ms_per_commit": drift,
    }


def analyze(prereg: dict, blocks: dict, rows: dict) -> dict:
    design, analysis = prereg["design"], prereg["analysis"]
    levels = design["levels"]
    seed = design["seed"]
    stats = {f"{s}/{k}": summarize(blocks[(s, k)]) for s in SYSTEMS for k in levels if (s, k) in blocks}
    complete = all((s, k) in blocks for s in SYSTEMS for k in levels)
    times = {key: [r["t_commit_ms"] for r in measured(lines) if r.get("ok")] for key, lines in blocks.items()}

    rng = np.random.default_rng(seed)
    ratios, draws = {}, {}
    for k in levels:
        if ("M", k) in times and ("P", k) in times:
            draws[k] = bootstrap(times[("M", k)], times[("P", k)], rng, 10_000)
            low, high = np.percentile(draws[k], [2.5, 97.5])
            ratios[str(k)] = {"ratio": float(np.median(times[("P", k)]) / np.median(times[("M", k)])),
                              "ci": [float(low), float(high)]}
    quotient = None
    top, bottom = max(levels), min(levels)
    if top in draws and bottom in draws:
        q = draws[top] / draws[bottom]
        low, high = np.percentile(q, [2.5, 97.5])
        quotient = {"quotient": ratios[str(top)]["ratio"] / ratios[str(bottom)]["ratio"], "ci": [float(low), float(high)]}

    slopes = {}
    for s in SYSTEMS:
        ks = [k for k in levels if f"{s}/{k}" in stats]
        if len(ks) >= 2:
            slopes[s] = float(np.polyfit(ks, [stats[f"{s}/{k}"]["median_ms"] for k in ks], 1)[0])

    # H1: every block that counted holds one file per acknowledged commit in every table.
    checks = [row.get("visible", {}) for row in rows.values()]
    h1 = {"pass": complete and all(c.get("same") is True for c in checks),
          "blocks": len(checks), "wrong": [f"{r['system']}/{r['k']}" for r in rows.values()
                                           if r.get("visible", {}).get("same") is not True]}
    h2 = {"pass": complete and len(ratios) == len(levels) and all(r["ratio"] > 1 and r["ci"][0] > 1
                                                                  for r in ratios.values()),
          "ratios": ratios}
    h3 = {"pass": quotient is not None and quotient["quotient"] > 1 and quotient["ci"][0] > 1, "quotient": quotient}
    return {"levels": levels, "complete": complete, "stats": stats, "ratios": ratios, "quotient": quotient,
            "slopes_ms_per_table": slopes, "verdicts": {"H1": h1, "H2": h2, "H3": h3},
            "statistic": analysis["statistic"]}


def fmt(v: float | None, digits: int = 1) -> str:
    return "–" if v is None else f"{v:,.{digits}f}"


def table(result: dict) -> str:
    lines = ["| System | k | commits (failed) | median ms [CI] | p99 ms [CI] | stage ms | request ms | PG calls | "
             "PG exec ms | PG bytes | client S3 requests | P/M [95 % CI] |",
             "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for s in SYSTEMS:
        for k in result["levels"]:
            c = result["stats"].get(f"{s}/{k}")
            if c is None:
                lines.append(f"| {s} | {k:,} | incomplete | | | | | | | | | |")
                continue
            pg_bytes = c["client_pg_bytes"] if s == "M" else c["server_pg_bytes"]
            r = result["ratios"].get(str(k)) if s == "P" else None
            ratio = f"{r['ratio']:.2f} [{r['ci'][0]:.2f}, {r['ci'][1]:.2f}]" if r else ""
            lines.append(
                f"| {s} | {k:,} | {c['commits']} ({c['failed']}) | {fmt(c['median_ms'])} [{fmt(c['median_ci'][0])}, "
                f"{fmt(c['median_ci'][1])}] | {fmt(c['p99_ms'])} [{fmt(c['p99_ci'][0])}, {fmt(c['p99_ci'][1])}] | "
                f"{fmt(c['stage_ms'])} | {fmt(c['request_ms'])} | {fmt(c['pg_calls'], 0)} | {fmt(c['pg_exec_ms'], 2)} | "
                f"{fmt(pg_bytes, 0)} | {fmt(c['client_s3_requests'], 0)} | {ratio} |")
    lines.append("")
    for h, v in result["verdicts"].items():
        lines.append(f"- **{h}**: {'pass' if v['pass'] else 'fail'} — "
                     + ", ".join(f"{key} = {val}" for key, val in v.items() if key != "pass"))
    lines.append(f"- slopes (ms per table): {result['slopes_ms_per_table']}")
    return "\n".join(lines) + "\n"


def save(fig, stem: Path) -> list[Path]:
    fig.tight_layout()
    paths = [stem.with_suffix(".pdf"), stem.with_suffix(".png")]
    for path in paths:
        fig.savefig(path, dpi=200)
    import matplotlib.pyplot as plt

    plt.close(fig)
    return paths


def figures(result: dict, out: Path) -> list[Path]:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    paths = []
    fig, ax = plt.subplots(figsize=(4.2, 3.0))
    for s in SYSTEMS:
        ks = [k for k in result["levels"] if f"{s}/{k}" in result["stats"]]
        for field, style, name in (("median_ms", "-", "p50"), ("p99_ms", "--", "p99")):
            ax.plot(ks, [result["stats"][f"{s}/{k}"][field] for k in ks], style, marker="o", color=COLORS[s],
                    label=f"{LABELS[s]}, {name}")
    ax.set(xscale="log", yscale="log", xlabel="Tables per commit", ylabel="Commit latency (ms)")
    ax.legend(fontsize=7)
    paths += save(fig, out / "q5-f1-latency")

    fig, ax = plt.subplots(figsize=(4.2, 3.0))
    ks = result["levels"]
    x = np.arange(len(ks))
    for offset, s in ((-0.2, "M"), (0.2, "P")):
        cells = [result["stats"].get(f"{s}/{k}") for k in ks]
        if s == "P":
            parts = (("stage_ms", "staging (client)"), ("request_ms", "request (Polaris)"))
        else:
            parts = (("pg_exec_ms", "PostgreSQL"), (None, "client and network"))
        bottom = np.zeros(len(ks))
        for i, (field, name) in enumerate(parts):
            if field is None:
                values = [(c["median_ms"] - (c["pg_exec_ms"] or 0)) if c else 0 for c in cells]
            else:
                values = [(c[field] or 0) if c else 0 for c in cells]
            ax.bar(x + offset, values, 0.38, bottom=bottom, color=COLORS[s], alpha=1.0 - 0.45 * i,
                   label=f"{LABELS[s]}: {name}")
            bottom += np.asarray(values)
    ax.set(yscale="log", xticks=x, xticklabels=[f"{k:,}" for k in ks], xlabel="Tables per commit",
           ylabel="Median commit latency (ms)")
    ax.legend(fontsize=6)
    paths += save(fig, out / "q5-f2-breakdown")
    return paths


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--prereg", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True)
    parser.add_argument("--commits", type=Path, required=True)
    parser.add_argument("--results", type=Path, required=True)
    args = parser.parse_args(argv)
    prereg = tomllib.loads(args.prereg.read_text(encoding="utf-8"))
    blocks, rows = load(args.log, args.commits)
    result = analyze(prereg, blocks, rows)
    args.results.mkdir(parents=True, exist_ok=True)
    (args.results / "q5.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    (args.results / "q5.md").write_text(table(result), encoding="utf-8")
    figures(result, args.results)
    return result


if __name__ == "__main__":
    main()
