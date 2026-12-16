"""Q2's analysis: the log in, the pre-registration's statistics, verdicts and figures out. Nothing else is read.

    python analyze.py --prereg preregistration.toml --log q2.jsonl --results results/

writes `results/q2.json` (every statistic, every ratio and the three verdicts), `results/q2.md` (the same as tables)
and the figures F1 and F2 as PDF and PNG. Only measured, valid runs count; when a cell was measured again by a resumed
session, its last valid run counts. A cell with fewer valid runs than the pre-registration's is reported incomplete.
The statistics are Q1's, cloned: Q1's analyzer stays as it analyzed Q1.

`network_ratios` was added after the run and is in no hypothesis: the pre-registration's ratio, over a run's bytes on
the network (S3's and PostgreSQL's, both directions) in place of its time.
"""

from __future__ import annotations

import argparse
import json
import math
import tomllib
from pathlib import Path

import numpy as np

CASES = ("D", "M")
LABELS = {"D": "Delta Lake", "M": "MetaLake"}
COLORS = {"D": "C0", "M": "C1"}  # one colour per format; the line tells the query
# Each measure of a run: its key in the log and the scale that turns it into the unit it is reported in.
MEASURES = {
    "t_plan_ms": ("t_plan_ns", 1e6), "t_open_ms": ("t_open_ns", 1e6), "wall_ms": ("wall_ms", 1.0),
    "store_requests": ("store_requests", 1.0), "store_bytes": ("store_bytes", 1.0),
    "pg_calls": ("pg_calls", 1.0), "pg_rows": ("pg_rows", 1.0), "pg_exec_ms": ("pg_exec_ms", 1.0),
    "pg_bytes": ("pg_bytes", 1.0), "planned_files": ("planned_files", 1.0),
}


def order_statistic_interval(values: list[float], level: float = 0.95) -> tuple[float, float, float]:
    """The CI of the median from order statistics: [x(j), x(n-j+1)] for the largest j whose coverage reaches
    `level`, and that coverage; with 6 values, [min, max] at 96.9 %. Below 6 values no j reaches 95 %: [min, max]
    and its coverage, which the results say."""
    x, n = sorted(values), len(values)
    best = (x[0], x[-1], 1 - 2 * 0.5**n)
    for j in range(1, n // 2 + 1):
        below = sum(math.comb(n, i) for i in range(j)) / 2**n
        coverage = 1 - 2 * below
        if coverage >= level:
            best = (x[j - 1], x[n - j], coverage)
    return best


def bootstrap_ratio(a: list[float], b: list[float], seed: int, resamples: int = 10_000) -> tuple[float, float]:
    """The 95 % percentile bootstrap CI of median(b) / median(a), each side resampled on its own."""
    rng = np.random.default_rng(seed)
    a_, b_ = np.asarray(a), np.asarray(b)
    ratios = np.median(rng.choice(b_, (resamples, len(b_))), axis=1) / np.median(
        rng.choice(a_, (resamples, len(a_))), axis=1)
    low, high = np.percentile(ratios, [2.5, 97.5])
    return float(low), float(high)


def load(path: Path) -> tuple[dict, dict[tuple[str, int, str], list[dict]]]:
    """The first session's header, and each cell's valid measured runs: the last valid line of each repetition."""
    header, by_rep = None, {}
    for line in path.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        if row["kind"] == "session" and header is None:
            header = row
        elif row["kind"] == "run" and not row["warmup"] and row["valid"]:
            by_rep[(row["case"], row["size"], row["query"], row["rep"])] = row
    if header is None:
        raise SystemExit(f"{path} holds no session")
    cells: dict[tuple[str, int, str], list[dict]] = {}
    for (case, size, query, _), row in sorted(by_rep.items()):
        cells.setdefault((case, size, query), []).append(row)
    return header, cells


def key(case: str, size: int, query: str) -> str:
    return f"{case}/{size}/{query}"


def summarize(runs: list[dict], field: str, scale: float) -> dict | None:
    """Median, its CI and coverage; none when a run lacks the measure (a session run without byte counters)."""
    if not runs or any(r.get(field) is None for r in runs):
        return None
    values = [r[field] / scale for r in runs]
    low, high, coverage = order_statistic_interval(values)
    return {"median": float(np.median(values)), "low": low, "high": high, "coverage": coverage, "n": len(values)}


def growth(stats: dict, case: str, sizes: list[int], query: str, measure: str) -> float:
    """The median at the largest size over the median at the smallest."""
    first, last = stats.get(key(case, sizes[0], query)), stats.get(key(case, sizes[-1], query))
    if not first or not last or not first.get(measure) or not last.get(measure):
        return math.nan
    return last[measure]["median"] / first[measure]["median"]


def analyze(prereg: dict, header: dict, cells: dict) -> dict:
    sizes, queries, runs = sorted(header["sizes"]), header["queries"], header["runs"]
    seed = prereg["design"]["seed"]
    stats = {key(*cell): {name: summarize(rows, field, scale) for name, (field, scale) in MEASURES.items()}
             for cell, rows in cells.items()}
    incomplete = sorted(key(c, s, q) for c in CASES for s in sizes for q in queries
                        if len(cells.get((c, s, q), [])) < runs)

    ratios, network_ratios = {}, {}
    for query in queries:
        for size in sizes:
            d, m = cells.get(("D", size, query), []), cells.get(("M", size, query), [])
            if d and m:
                d_ms = [r["t_plan_ns"] / 1e6 for r in d]
                m_ms = [r["t_plan_ns"] / 1e6 for r in m]
                low, high = bootstrap_ratio(m_ms, d_ms, seed)
                ratios[f"{size}/{query}"] = {"ratio": float(np.median(d_ms) / np.median(m_ms)), "low": low,
                                             "high": high}
                if all(r.get("s3_bytes") is not None and r.get("pg_bytes") is not None for r in d + m):
                    d_net = [r["s3_bytes"] + r["pg_bytes"] for r in d]
                    m_net = [r["s3_bytes"] + r["pg_bytes"] for r in m]
                    low, high = bootstrap_ratio(m_net, d_net, seed)
                    network_ratios[f"{size}/{query}"] = {"ratio": float(np.median(d_net) / np.median(m_net)),
                                                         "low": low, "high": high}

    m_growth = growth(stats, "M", sizes, "pruned", "t_plan_ms")
    m_rows = sorted({r["pg_rows"] for s in sizes for r in cells.get(("M", s, "pruned"), [])})
    h1 = {"pass": m_growth <= 1.5 and len(m_rows) == 1, "t_plan_growth": m_growth, "bound": 1.5,
          "pg_rows_values": m_rows, "from": sizes[0], "to": sizes[-1]}

    d_growth = growth(stats, "D", sizes, "pruned", "t_plan_ms")
    d_bytes = [(stats.get(key("D", s, "pruned")) or {}).get("store_bytes") for s in sizes]
    medians = [b["median"] if b else math.nan for b in d_bytes]
    rising = all(later > earlier for earlier, later in zip(medians, medians[1:]))
    h2 = {"pass": d_growth >= 10 and rising, "t_plan_growth": d_growth, "bound": 10,
          "store_bytes_by_size": dict(zip(map(str, sizes), medians)), "store_bytes_rising": rising,
          "from": sizes[0], "to": sizes[-1]}

    at = ratios.get(f"{sizes[-1]}/pruned", {})
    h3 = {"pass": at.get("ratio", 0) > 1 and at.get("low", 0) > 1, "size": sizes[-1], **at}

    control = [{"size": r["size"], "query": r["query"], "rep": r["rep"], "store_requests": r["store_requests"]}
               for (c, s, q), rows in cells.items() if c == "M" for r in rows
               if r.get("store_requests", 0) > 0]

    return {"session": header["session"], "preregistration_sha256": header["preregistration_sha256"],
            "environment": header["environment"], "counted": header.get("counted"), "sizes": sizes,
            "queries": queries, "runs": runs, "incomplete": incomplete, "control": control,
            "statistics": stats, "ratios": ratios, "network_ratios": network_ratios,
            "verdicts": {"H1": h1, "H2": h2, "H3": h3}}


def fmt(cell: dict | None, digits: int = 1) -> str:
    if not cell:
        return "–"
    return f"{cell['median']:,.{digits}f} [{cell['low']:,.{digits}f}, {cell['high']:,.{digits}f}]"


def fmt_ratio(r: dict | None) -> str:
    return f"{r['ratio']:,.2f} [{r['low']:,.2f}, {r['high']:,.2f}]" if r else ""


def table(result: dict) -> str:
    lines = []
    for query in result["queries"]:
        lines += [f"### Query {query}", "",
                  "| Case | Files | t_plan ms (median [CI]) | t_open ms | S3 requests | S3 bytes | PG calls | PG rows "
                  "| PG bytes | D/M (95 % CI) | Network D/M (95 % CI) |",
                  "|---|---|---|---|---|---|---|---|---|---|---|"]
        for case in CASES:
            for size in result["sizes"]:
                s = result["statistics"].get(key(case, size, query))
                if not s:
                    continue
                ratio, network = (fmt_ratio(result[name].get(f"{size}/{query}")) if case == "D" else ""
                                  for name in ("ratios", "network_ratios"))
                lines.append(f"| {case} | {size:,} | {fmt(s['t_plan_ms'])} | {fmt(s['t_open_ms'])} | "
                             f"{fmt(s['store_requests'], 0)} | {fmt(s['store_bytes'], 0)} | {fmt(s['pg_calls'], 0)} | "
                             f"{fmt(s['pg_rows'], 0)} | {fmt(s['pg_bytes'], 0)} | {ratio} | {network} |")
        lines.append("")
    for name, v in result["verdicts"].items():
        lines.append(f"- **{name}**: {'pass' if v['pass'] else 'fail'} — "
                     + ", ".join(f"{k} = {v[k]}" for k in v if k != "pass"))
    if result["incomplete"]:
        lines.append(f"- Incomplete cells: {', '.join(result['incomplete'])}")
    if result["control"]:
        lines.append(f"- Control: case M made requests to the store in {len(result['control'])} runs")
    return "\n".join(lines) + "\n"


def figures(result: dict, out: Path) -> list[Path]:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    stats, sizes = result["statistics"], result["sizes"]
    written = []

    def series(case: str, query: str, measure: str):
        cells = [(s, (stats.get(key(case, s, query)) or {}).get(measure)) for s in sizes]
        return [(s, c) for s, c in cells if c]

    fig, ax = plt.subplots(figsize=(3.4, 2.4))
    for case, marker in (("D", "^"), ("M", "o")):
        for query, style in (("pruned", "-"), ("full", ":")):
            points = series(case, query, "t_plan_ms")
            if not points:
                continue
            xs, cs = [s for s, _ in points], [c for _, c in points]
            err = [[c["median"] - c["low"] for c in cs], [c["high"] - c["median"] for c in cs]]
            ax.errorbar(xs, [c["median"] for c in cs], yerr=err, marker=marker, linestyle=style, capsize=2,
                        color=COLORS[case],
                        label=f"{LABELS[case]}, {query}")
    ax.set(xscale="log", yscale="log", xlabel="Files in the table", ylabel="Time to plan (ms)")
    ax.legend(fontsize=6)
    written += save(fig, out / "q2-f1-plan")

    fig, (left, right) = plt.subplots(1, 2, figsize=(6.8, 2.4))
    for case, measure, label, marker in (("D", "store_bytes", "Delta Lake, S3 bytes", "^"),
                                         ("M", "pg_bytes", "MetaLake, PostgreSQL bytes", "o")):
        points = series(case, "pruned", measure)
        if points:
            left.plot([s for s, _ in points], [c["median"] for _, c in points], marker=marker, label=label,
                      color=COLORS[case])
    left.set(xscale="log", yscale="log", xlabel="Files in the table", ylabel="Metadata bytes per plan")
    left.legend(fontsize=6)
    for case, measure, label, marker in (("D", "store_requests", "Delta Lake, S3 requests", "^"),
                                         ("M", "pg_rows", "MetaLake, PostgreSQL rows", "o")):
        points = series(case, "pruned", measure)
        if points:
            right.plot([s for s, _ in points], [c["median"] for _, c in points], marker=marker, label=label,
                       color=COLORS[case])
    right.set(xscale="log", yscale="log", xlabel="Files in the table", ylabel="Requests or rows per plan")
    right.legend(fontsize=6)
    written += save(fig, out / "q2-f2-metadata")
    return written


def save(fig, stem: Path) -> list[Path]:
    fig.tight_layout()
    paths = [stem.with_suffix(".pdf"), stem.with_suffix(".png")]
    for path in paths:
        fig.savefig(path, dpi=200)
    import matplotlib.pyplot as plt

    plt.close(fig)
    return paths


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--prereg", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True)
    parser.add_argument("--results", type=Path, required=True)
    args = parser.parse_args(argv)

    prereg = tomllib.loads(args.prereg.read_text(encoding="utf-8"))
    header, cells = load(args.log)
    result = analyze(prereg, header, cells)
    args.results.mkdir(parents=True, exist_ok=True)
    (args.results / "q2.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    (args.results / "q2.md").write_text(table(result), encoding="utf-8")
    figures(result, args.results)
    print(json.dumps({k: v["pass"] for k, v in result["verdicts"].items()}))
    return result


if __name__ == "__main__":
    main()
