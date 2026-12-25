"""Q7's analysis: the session's log in, the pre-registration's statistics, verdict, tables and figures out.

    python analyze.py --prereg preregistration.toml --log q7.jsonl --results results/

writes `results/q7.json` (every statistic, every ratio and the verdict), `results/q7.md` (the same as tables) and the
figures F1 and F2 as PDF and PNG. Only valid measured passes count. A case without all its passes is reported incomplete,
and H1 does not pass. The median's interval and the bootstrap are Q6's, cloned; Q6's analyzer stays as it analyzed Q6.
"""

from __future__ import annotations

import argparse
import json
import math
import tomllib
from pathlib import Path

import numpy as np

CASES = ("A", "B")
LABELS = {"A": "DataFusion, Parquet", "B": "DataFusion, MetaLake"}
COLORS = {"A": "C0", "B": "C1"}
RESAMPLES = 10_000
MARGIN = 1.05


def median_interval(values: list[float], level: float = 0.95) -> tuple[float, float, float]:
    """The distribution-free CI of the median from order statistics: the narrowest symmetric [x(k), x(n+1-k)] whose
    coverage reaches `level`, and that coverage; [min, max] when none does."""
    x, n = sorted(values), len(values)
    best = (x[0], x[-1], 1 - 2 * 0.5**n)
    for k in range(2, n // 2 + 1):
        coverage = 1 - 2 * sum(math.comb(n, i) for i in range(k)) / 2**n
        if coverage < level:
            break
        best = (x[k - 1], x[n - k], coverage)
    return best


def ratio(a: list[float], b: list[float], rng: np.random.Generator) -> dict:
    """median(b) / median(a) and its 95 % bootstrap CI, each side resampled on its own."""
    a_, b_ = np.asarray(a), np.asarray(b)
    draws = np.median(rng.choice(b_, (RESAMPLES, len(b_))), axis=1) / np.median(rng.choice(a_, (RESAMPLES, len(a_))), axis=1)
    low, high = np.percentile(draws, [2.5, 97.5])
    return {"ratio": float(np.median(b_) / np.median(a_)), "ci": [float(low), float(high)]}


def median(values) -> float:
    return float(np.median(list(values)))


def port(counters: dict, name: str) -> int:
    return counters[f"{name}_in"] + counters[f"{name}_out"]


def read(row: dict) -> dict:
    """A pass's measures. The counters of the network and the disk run on from the pass's start: a query's are the
    difference with the one before."""
    before, queries = row["opened"], {}
    for answer in row["answers"]:
        queries[answer["query"]] = {
            "query_ms": answer["t_query_ns"] / 1e6, "plan_ms": answer["t_plan_ns"] / 1e6, "exec_ms": answer["t_exec_ns"] / 1e6,
            "s3_bytes": port(answer["network"], "s3") - port(before["network"], "s3"),
            "pg_bytes": port(answer["network"], "pg") - port(before["network"], "pg"),
            "disk_bytes": answer["disk_bytes"] - before["disk_bytes"]}
        before = answer
    return {"pair": row["pair"], "total_ms": row["pass"]["t_total_ns"] / 1e6, "open_ms": row["opened"]["t_open_ns"] / 1e6,
            "open_s3_bytes": port(row["opened"]["network"], "s3"), "pg_calls": row["postgres"]["calls"],
            "pg_exec_ms": row["postgres"]["exec_ms"], "peak_memory": row["pass"]["peak_memory"],
            **{k: sum(q[k] for q in queries.values()) for k in ("plan_ms", "exec_ms", "s3_bytes", "pg_bytes", "disk_bytes")},
            "queries": queries}


def load(log: Path) -> dict:
    rows = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
    one = {row["kind"]: row for row in rows if row["kind"] in ("session", "settled", "plans_compared", "end")}
    passes = [row for row in rows if row["kind"] == "pass" and row["role"] == "measured"]
    return {**one, "passes": passes}


def analyze(prereg: dict, log: dict) -> dict:
    needed, valid = prereg["procedure"]["passes"], [r for r in log["passes"] if r["valid"]]
    passes = {case: [read(r) for r in valid if r["case"] == case] for case in CASES}
    rng = np.random.default_rng(prereg["design"]["seed"])
    cases = {}
    for case, mine in passes.items():
        low, high, coverage = median_interval([p["total_ms"] for p in mine])
        cases[case] = {"passes": len(mine), "total_ms": median(p["total_ms"] for p in mine), "total_ci": [low, high],
                       "ci_coverage": coverage, "every_total_ms": [p["total_ms"] for p in mine],
                       **{k: median(p[k] for p in mine) for k in ("plan_ms", "exec_ms", "open_ms", "open_s3_bytes", "s3_bytes",
                                                                 "pg_bytes", "pg_calls", "pg_exec_ms", "disk_bytes", "peak_memory")}}
    total = ratio([p["total_ms"] for p in passes["A"]], [p["total_ms"] for p in passes["B"]], rng)
    queries = {}
    for number in sorted(passes["A"][0]["queries"]):
        times = {c: [p["queries"][number]["query_ms"] for p in passes[c]] for c in CASES}
        queries[number] = ratio(times["A"], times["B"], rng) | {
            c: {"query_ms": median(times[c]), "query_ci": [min(times[c]), max(times[c])],
                **{k: median(p["queries"][number][k] for p in passes[c]) for k in ("plan_ms", "s3_bytes", "pg_bytes", "disk_bytes")}}
            for c in CASES}
    complete = all(len(passes[c]) == needed for c in CASES)
    ratios = [q["ratio"] for q in queries.values()]
    return {
        "complete": complete, "invalid_passes": [r["results"] for r in log["passes"] if not r["valid"]],
        "queries_measured": len(queries), "left_out": prereg["design"]["workload"]["left_out"]["queries"],
        "excluded": log["settled"]["excluded"], "ties": log["settled"]["ties"],
        "plans": {"compared": log["plans_compared"]["compared"], "differ": list(log["plans_compared"]["differ"])},
        "cases": cases, "total": total,
        "per_query": {"median_ratio": median(ratios), "min": min(ratios), "max": max(ratios),
                      "slower_in_B": [n for n, q in queries.items() if q["ci"][0] > 1],
                      "faster_in_B": [n for n, q in queries.items() if q["ci"][1] < 1]},
        "queries": queries,
        "verdicts": {"H1": {"ratio": total["ratio"], "ci": total["ci"], "pass": bool(complete and total["ratio"] <= MARGIN)}},
    }


def table(result: dict) -> str:
    a, b = result["cases"]["A"], result["cases"]["B"]
    h1, per = result["verdicts"]["H1"], result["per_query"]
    rows = [("passes", lambda c: f"{c['passes']}"),
            ("total, s [CI]", lambda c: f"{c['total_ms'] / 1e3:,.1f} [{c['total_ci'][0] / 1e3:,.1f}, {c['total_ci'][1] / 1e3:,.1f}]"),
            ("planning, s", lambda c: f"{c['plan_ms'] / 1e3:,.2f}"), ("execution, s", lambda c: f"{c['exec_ms'] / 1e3:,.1f}"),
            ("opening, before the clock, s", lambda c: f"{c['open_ms'] / 1e3:,.2f}"),
            ("S3, GB", lambda c: f"{c['s3_bytes'] / 1e9:,.2f}"), ("PostgreSQL, MB", lambda c: f"{c['pg_bytes'] / 1e6:,.1f}"),
            ("inside PostgreSQL, s", lambda c: f"{c['pg_exec_ms'] / 1e3:,.2f}"),
            ("written to disk, GB", lambda c: f"{c['disk_bytes'] / 1e9:,.2f}"),
            ("peak memory, GB", lambda c: f"{c['peak_memory'] / 1e9:,.1f}")]
    names = lambda numbers: ", ".join(f"q{n}" for n in numbers) or "none"
    lines = [f"| Median of the passes | {LABELS['A']} | {LABELS['B']} |", "|---|---|---|",
             *(f"| {name} | {show(a)} | {show(b)} |" for name, show in rows), "",
             f"- **H1**: {'pass' if h1['pass'] else 'fail'}. ratio = {h1['ratio']:.4f}, 95 % CI [{h1['ci'][0]:.4f}, {h1['ci'][1]:.4f}]",
             f"- Queries: {result['queries_measured']}; left out by design: {names(result['left_out'])}; "
             f"excluded in the session: {names(result['excluded'])}; ties: {names(result['ties'])}.",
             f"- Invalid passes: {', '.join(result['invalid_passes']) or 'none'}.",
             f"- Plans that differ: {len(result['plans']['differ'])} of {result['plans']['compared']}: {', '.join(result['plans']['differ']) or 'none'}.",
             f"- Ratio per query: median {per['median_ratio']:.3f}, from {per['min']:.3f} to {per['max']:.3f}. Interval above 1: "
             f"{len(per['slower_in_B'])} ({names(per['slower_in_B'])}); below 1: {len(per['faster_in_B'])} ({names(per['faster_in_B'])}).", "",
             "| Query | A, s [CI] | B, s [CI] | B / A [95 % CI] | plan A, ms | plan B, ms | S3 A, GB | S3 B, GB |", "|---" * 8 + "|"]
    for n, q in result["queries"].items():
        cell = lambda c: f"{q[c]['query_ms'] / 1e3:,.2f} [{q[c]['query_ci'][0] / 1e3:,.2f}, {q[c]['query_ci'][1] / 1e3:,.2f}]"
        lines.append(f"| q{n} | {cell('A')} | {cell('B')} | {q['ratio']:.3f} [{q['ci'][0]:.3f}, {q['ci'][1]:.3f}] | "
                     f"{q['A']['plan_ms']:.1f} | {q['B']['plan_ms']:.1f} | {q['A']['s3_bytes'] / 1e9:.2f} | {q['B']['s3_bytes'] / 1e9:.2f} |")
    return "\n".join(lines) + "\n"


def figures(result: dict, out: Path) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    def save(fig, name: str) -> None:
        fig.tight_layout()
        for suffix in (".pdf", ".png"):
            fig.savefig(out / f"{name}{suffix}", dpi=200)
        plt.close(fig)

    fig, ax = plt.subplots(figsize=(3.2, 3.0))
    for i, case in enumerate(CASES):
        c = result["cases"][case]
        spread = [[(c["total_ms"] - c["total_ci"][0]) / 1e3], [(c["total_ci"][1] - c["total_ms"]) / 1e3]]
        ax.bar(i, c["total_ms"] / 1e3, 0.55, yerr=spread, capsize=3, color=COLORS[case])
    ax.set_xticks(range(len(CASES)), [LABELS[c] for c in CASES], fontsize=7)
    ax.set(ylabel=f"Total time of the {result['queries_measured']} queries (s)")
    save(fig, "q7-f1-total")

    numbers = list(result["queries"])
    fig, ax = plt.subplots(figsize=(14, 3.2))
    for place, case in ((-0.21, "A"), (0.21, "B")):
        ax.bar([i + place for i in range(len(numbers))], [result["queries"][n][case]["query_ms"] / 1e3 for n in numbers], 0.42,
               color=COLORS[case], label=LABELS[case])
    ax.set_xticks(range(len(numbers)), numbers, fontsize=6, rotation=90)
    ax.set(yscale="log", xlabel="TPC-DS query", ylabel="Query time (s, log scale)", xlim=(-0.8, len(numbers) - 0.2))
    ax.legend(fontsize=7)
    save(fig, "q7-f2-queries")


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--prereg", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True)
    parser.add_argument("--results", type=Path, required=True)
    args = parser.parse_args(argv)
    result = analyze(tomllib.loads(args.prereg.read_text(encoding="utf-8")), load(args.log))
    args.results.mkdir(parents=True, exist_ok=True)
    (args.results / "q7.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    (args.results / "q7.md").write_text(table(result), encoding="utf-8")
    figures(result, args.results)
    return result


if __name__ == "__main__":
    main()
