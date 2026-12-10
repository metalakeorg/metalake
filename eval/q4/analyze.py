"""Q4's analysis (Q1's, at 1,000 files and up to 1 TB): the log in, the pre-registration's statistics, verdicts and figures out. Nothing else is read.

    python analyze.py --prereg preregistration.toml --log q4.jsonl --results results/

writes `results/q4.json` (every statistic and the three verdicts), `results/q4.md` (the same as a table) and the
figures F1 and F2 as PDF and PNG. Only measured, valid runs count; when a cell was measured again by a resumed
session, its last valid run counts. A cell with fewer valid runs than the pre-registration's is reported incomplete.
"""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path

import numpy as np

import generate

MiB = 1 << 20
# The pre-registration's thresholds: a footer's varints grow 8.5 % across the levels (the pilot), so the
# catalog's bytes may grow up to 10 %; 1,000 footers of about 2.2 kB fit in 4 MiB.
H1_SPREAD, H2_BOUND, H3_RATIO = 1.10, 4 * MiB, 1.05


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


def load(path: Path) -> tuple[dict, dict[tuple[str, str], list[dict]]]:
    """The first session's header, and each cell's valid measured runs: the last valid line of each repetition."""
    header, by_rep = None, {}
    for line in path.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        if row["kind"] == "session" and header is None:
            header = row
        elif row["kind"] == "run" and not row["warmup"] and row["valid"]:
            by_rep[(row["case"], row["level"], row["rep"])] = row
    if header is None:
        raise SystemExit(f"{path} holds no session")
    cells: dict[tuple[str, str], list[dict]] = {}
    for (case, level, _), row in sorted(by_rep.items()):
        cells.setdefault((case, level), []).append(row)
    return header, cells


def summarize(runs: list[dict], key: str, scale: float = 1.0) -> dict:
    values = [r[key] / scale for r in runs]
    low, high, coverage = order_statistic_interval(values)
    return {"median": float(np.median(values)), "low": low, "high": high, "coverage": coverage, "n": len(values)}


def analyze(prereg: dict, header: dict, cells: dict) -> dict:
    levels = header["levels"]
    expected_runs = header["runs"]
    seed = prereg["design"]["seed"]
    stats = {}
    for (case, level), runs in cells.items():
        stats[f"{case}/{level}"] = {
            "t_total_ms": summarize(runs, "t_total_ns", 1e6),
            "pg_calls": summarize(runs, "pg_calls"),
            "pg_rows": summarize(runs, "pg_rows"),
            "pg_exec_ms": summarize(runs, "pg_exec_ms"),
            "pg_bytes": summarize(runs, "pg_bytes"),
            "s3_bytes": summarize(runs, "s3_bytes"),
            "data_bytes": header["manifests"][level]["bytes"],
        }
    incomplete = sorted(f"{c}/{lv}" for c in ("A", "B") for lv in levels
                        if len(cells.get((c, lv), [])) < expected_runs)

    b = {level: cells.get(("B", level), []) for level in levels}
    calls = [stats[f"B/{lv}"]["pg_calls"]["median"] for lv in levels if b[lv]]
    pg_bytes = [stats[f"B/{lv}"]["pg_bytes"]["median"] for lv in levels if b[lv]]
    spread = max(pg_bytes) / min(pg_bytes) if pg_bytes else math.inf
    h1 = {"pass": len(set(calls)) == 1 and spread <= H1_SPREAD, "pg_calls_by_level": calls,
          "pg_bytes_max_over_min": spread}

    largest = max(levels, key=lambda lv: header["manifests"][lv]["bytes"])
    worst = max((r["pg_bytes"] for runs in b.values() for r in runs), default=math.inf)
    inline = sum(header["seeding"][lv]["inline_files"] for lv in levels)
    h2 = {"pass": worst <= H2_BOUND and inline == 0, "pg_bytes_max": worst, "bound": H2_BOUND, "inline_files": inline}

    ratios = {}
    for level in levels:
        a_runs, b_runs = cells.get(("A", level), []), cells.get(("B", level), [])
        if a_runs and b_runs:
            a_ms = [r["t_total_ns"] / 1e6 for r in a_runs]
            b_ms = [r["t_total_ns"] / 1e6 for r in b_runs]
            low, high = bootstrap_ratio(a_ms, b_ms, seed)
            ratios[level] = {"ratio": float(np.median(b_ms) / np.median(a_ms)), "low": low, "high": high}
    h3_ratio = ratios.get(largest, {}).get("ratio", math.inf)
    h3 = {"pass": h3_ratio <= H3_RATIO, "level": largest, **ratios.get(largest, {})}

    return {"session": header["session"], "preregistration_sha256": header["preregistration_sha256"],
            "environment": header["environment"], "levels": levels, "incomplete": incomplete,
            "statistics": stats, "ratios": ratios, "verdicts": {"H1": h1, "H2": h2, "H3": h3}}


def table(result: dict) -> str:
    lines = ["| Case | Level | Data | t_total ms (median [CI]) | PG calls | PG bytes | S3 bytes |",
             "|---|---|---|---|---|---|---|"]
    for key, s in sorted(result["statistics"].items(), key=lambda kv: (kv[0][0], kv[1]["data_bytes"])):
        case, level = key.split("/")
        t = s["t_total_ms"]
        lines.append(f"| {case} | {level} | {s['data_bytes'] / 1e9:.3g} GB | {t['median']:.1f} [{t['low']:.1f}, "
                     f"{t['high']:.1f}] | {s['pg_calls']['median']:.0f} | {s['pg_bytes']['median']:,.0f} | "
                     f"{s['s3_bytes']['median']:,.0f} |")
    lines.append("")
    for name, v in result["verdicts"].items():
        lines.append(f"- **{name}**: {'pass' if v['pass'] else 'fail'} — "
                     + ", ".join(f"{k} = {v[k]}" for k in v if k != "pass"))
    if result["incomplete"]:
        lines.append(f"- Incomplete cells: {', '.join(result['incomplete'])}")
    return "\n".join(lines) + "\n"


def figures(result: dict, out: Path) -> list[Path]:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    stats, levels = result["statistics"], result["levels"]
    data = {lv: stats[f"B/{lv}"]["data_bytes"] for lv in levels if f"B/{lv}" in stats}
    written = []

    fig, ax = plt.subplots(figsize=(3.4, 2.4))
    for case, key, label, marker in (("B", "pg_bytes", "PostgreSQL (5432), MetaLake", "o"),
                                     ("B", "s3_bytes", "S3 (443), MetaLake", "s"),
                                     ("A", "s3_bytes", "S3 (443), baseline", "^")):
        xs = [data[lv] for lv in levels if f"{case}/{lv}" in stats]
        ys = [stats[f"{case}/{lv}"][key]["median"] for lv in levels if f"{case}/{lv}" in stats]
        ax.plot(xs, ys, marker=marker, label=label)
    ax.set(xscale="log", yscale="log", xlabel="Data scanned (bytes)", ylabel="Network traffic per query (bytes)")
    ax.legend(fontsize=6)
    written += save(fig, out / "q4-f1-bytes")

    fig, ax = plt.subplots(figsize=(3.4, 2.4))
    for case, label, marker in (("A", "Baseline", "^"), ("B", "MetaLake", "o")):
        cells = [stats[f"{case}/{lv}"]["t_total_ms"] for lv in levels if f"{case}/{lv}" in stats]
        xs = [data[lv] for lv in levels if f"{case}/{lv}" in stats]
        ys = [c["median"] for c in cells]
        err = [[c["median"] - c["low"] for c in cells], [c["high"] - c["median"] for c in cells]]
        ax.errorbar(xs, ys, yerr=err, marker=marker, capsize=2, label=label)
    ax.set(xscale="log", yscale="log", xlabel="Data scanned (bytes)", ylabel="Query time (ms)")
    ax.legend(fontsize=6)
    written += save(fig, out / "q4-f2-time")
    return written


def save(fig, stem: Path) -> list[Path]:
    fig.tight_layout()
    paths = [stem.with_suffix(".pdf"), stem.with_suffix(".png")]
    for path in paths:
        fig.savefig(path, dpi=200)
    return paths


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--prereg", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True)
    parser.add_argument("--results", type=Path, required=True)
    args = parser.parse_args(argv)

    prereg = generate.tomllib.loads(args.prereg.read_text(encoding="utf-8"))
    header, cells = load(args.log)
    result = analyze(prereg, header, cells)
    args.results.mkdir(parents=True, exist_ok=True)
    (args.results / "q4.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    (args.results / "q4.md").write_text(table(result), encoding="utf-8")
    figures(result, args.results)
    print(json.dumps({k: v["pass"] for k, v in result["verdicts"].items()}))
    return result


if __name__ == "__main__":
    main()
