"""Q6's analysis: the session's log in, the pre-registration's statistics, verdicts, table and figure out.

    python analyze.py --prereg preregistration.toml --log q6.jsonl --results results/

writes `results/q6.json` (every statistic, every ratio and the four verdicts), `results/q6.md` (the same as tables) and the
figure F1 as PDF and PNG. Only measured runs that succeeded count toward the times; every run, warm-ups included, counts
toward H4. A block without all its runs is reported incomplete, and no hypothesis that needs it passes. The median's interval
and the bootstrap are Q5's, cloned; Q5's analyzer stays as it analyzed Q5.
"""

from __future__ import annotations

import argparse
import json
import math
import tomllib
from pathlib import Path

import numpy as np

SYSTEMS = ("M", "D", "I")
LABELS = {"M": "MetaLake", "D": "Delta Lake", "I": "Iceberg"}
COLORS = {"M": "C1", "D": "C0", "I": "C2"}
RESAMPLES = 10_000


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


def key(system: str, layout: str, files: int) -> str:
    return f"{system}/{layout}/{files}"


def load(log: Path) -> tuple[dict[str, list[dict]], dict | None]:
    """The runs by block, and the register cost."""
    runs, cost = {}, None
    for line in log.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        if row["kind"] == "run":
            runs.setdefault(key(row["system"], row["layout"], row["files"]), []).append(row)
        elif row["kind"] == "register_cost" and row["answer"].get("ok"):
            cost = row["answer"]
    return runs, cost


def measured(rows: list[dict]) -> list[dict]:
    return [r for r in rows if r["valid"] and not r["warmup"]]


def find_requests(row: dict) -> int | None:
    """Every request before the first delete; every request of the run when it deleted nothing."""
    counts = row["answer"].get("s3_find") or row["answer"].get("s3")
    return sum(v for k, v in counts.items() if k != "delete") if counts else None


def lists(row: dict) -> int:
    """LIST requests before the first delete: S3A sends more of its own as it deletes."""
    return (row["answer"].get("s3_find") or row["answer"]["s3"])["list"]


def median_of(values) -> float | None:
    values = [v for v in values if v is not None]
    return float(np.median(values)) if values else None


def summarize(rows: list[dict]) -> dict:
    good = measured(rows)
    answers = [r["answer"] for r in good]
    clean = [a["t_clean_ms"] for a in answers]
    low, high, coverage = median_interval(clean)
    find = [a["t_find_ms"] for a in answers if a["t_find_ms"] is not None]
    return {
        "runs": len(good), "failed": sum(1 for r in rows if not r["valid"]),
        "clean_ms": float(np.median(clean)), "clean_ci": [low, high], "ci_coverage": coverage,
        "find_ms": median_of(find),
        "delete_ms": median_of(a["t_clean_ms"] - a["t_find_ms"] for a in answers if a["t_find_ms"] is not None),
        "list_requests": median_of(map(lists, good)), "list_requests_min": min(map(lists, good)),
        "find_requests": median_of(map(find_requests, good)), "find_requests_max": max(map(find_requests, good)),
        "delete_requests": median_of(a["s3"]["delete"] for a in answers), "read_bytes": median_of(r["read_bytes"] for r in good),
        "pg_exec_ms": median_of((a.get("pg") or {}).get("exec_ms") for a in answers),
    }


def analyze(prereg: dict, runs: dict[str, list[dict]], cost: dict | None) -> dict:
    design, needed = prereg["design"], prereg["procedure"]["runs"]
    blocks = [(s, l["id"], n) for l in design["layout"] for n in l["sizes"] for s in SYSTEMS]
    stats = {key(*b): summarize(runs[key(*b)]) for b in blocks if measured(runs.get(key(*b), []))}
    complete = {k for k, s in stats.items() if s["runs"] >= needed}
    missing = [key(*b) for b in blocks if key(*b) not in complete]
    rng = np.random.default_rng(design["seed"])
    ratios = {}
    for layout in design["layout"]:
        for n in layout["sizes"]:
            mine = [r["answer"]["t_clean_ms"] for r in measured(runs.get(key("M", layout["id"], n), []))]
            for s in ("D", "I"):
                theirs = [r["answer"]["t_clean_ms"] for r in measured(runs.get(key(s, layout["id"], n), []))]
                if mine and theirs:
                    ratios[key(s, layout["id"], n)] = ratio(mine, theirs, rng)

    flat = next(l["sizes"] for l in design["layout"] if l["id"] == "flat")
    low, high = min(flat), max(flat)

    def growth(system: str, field: str) -> float | None:
        a, b = (stats.get(key(system, "flat", n), {}).get(field) for n in (low, high))
        return b / a if a and b else None

    def whole(system: str) -> bool:
        return all(key(system, "flat", n) in complete for n in flat)

    mine = [s for k, s in stats.items() if k.startswith("M/")]
    h1 = {"find_requests_max": max((s["find_requests_max"] for s in mine), default=None), "clean_growth": growth("M", "clean_ms")}
    h1["pass"] = bool(whole("M") and h1["find_requests_max"] == 0 and h1["clean_growth"] <= 1.5)
    h2 = {"find_growth": {s: growth(s, "find_ms") for s in ("D", "I")},
          "list_requests_short": [key(s, "flat", n) for s in ("D", "I") for n in flat
                                  if stats.get(key(s, "flat", n), {}).get("list_requests_min", 0) < n / 1000]}
    h2["pass"] = bool(whole("D") and whole("I") and not h2["list_requests_short"]
                      and all(g is not None and g >= 10 for g in h2["find_growth"].values()))
    top = [key(s, l["id"], high) for l in design["layout"] if high in l["sizes"] for s in ("D", "I")]
    h3 = {"ratios": {k: ratios.get(k) for k in top}}
    h3["pass"] = bool(all(k in complete and k.replace(k[0], "M", 1) in complete for k in top)
                      and all(r and r["ratio"] > 1 and r["ci"][0] > 1 for r in h3["ratios"].values()))
    audited = [r for rows in runs.values() for r in rows if r["valid"]]
    wrong = [f"{key(r['system'], r['layout'], r['files'])} run {r['run']}" for r in audited if not r["audit"].get("ok")]
    h4 = {"runs": len(audited), "wrong": wrong, "pass": bool(not missing and not wrong)}

    register = None
    if cost:
        register = {name: {"median_ms": float(np.median(cost[name])), "p99_ms": float(np.percentile(cost[name], 99)), "n": len(cost[name])}
                    for name in ("register_ms", "commit_with_intent_ms", "commit_without_ms")}
    return {"missing": missing, "stats": stats, "ratios": ratios, "register_cost": register,
            "verdicts": {"H1": h1, "H2": h2, "H3": h3, "H4": h4}}


def fmt(v: float | None, digits: int = 0) -> str:
    return "–" if v is None else f"{v:,.{digits}f}"


def table(result: dict) -> str:
    lines = ["| Block | runs (failed) | clean ms [CI] | find ms | delete ms | LIST | requests to find | delete requests | "
             "MB read | PG exec ms | ratio to M [95 % CI] |", "|---" * 11 + "|"]
    for k, s in result["stats"].items():
        r = result["ratios"].get(k)
        mb = None if s["read_bytes"] is None else s["read_bytes"] / 1e6
        lines.append(
            f"| {k} | {s['runs']} ({s['failed']}) | {fmt(s['clean_ms'], 1)} [{fmt(s['clean_ci'][0], 1)}, {fmt(s['clean_ci'][1], 1)}] | "
            f"{fmt(s['find_ms'], 1)} | {fmt(s['delete_ms'], 1)} | {fmt(s['list_requests'])} | {fmt(s['find_requests'])} | "
            f"{fmt(s['delete_requests'])} | {fmt(mb, 2)} | {fmt(s['pg_exec_ms'], 1)} | "
            + (f"{r['ratio']:,.1f} [{r['ci'][0]:,.1f}, {r['ci'][1]:,.1f}] |" if r else "|"))
    lines += ["", f"Incomplete blocks: {', '.join(result['missing']) or 'none'}.", ""]
    lines += [f"- **{h}**: {'pass' if v['pass'] else 'fail'}. " + "; ".join(f"{k} = {x}" for k, x in v.items() if k != "pass")
              for h, v in result["verdicts"].items()]
    if result["register_cost"]:
        lines += [f"- {name}: median {c['median_ms']:.2f} ms, p99 {c['p99_ms']:.2f} ms, n = {c['n']}"
                  for name, c in result["register_cost"].items()]
    return "\n".join(lines) + "\n"


def figure(result: dict, out: Path) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(4.2, 3.0))
    for s in SYSTEMS:
        points = sorted((int(k.split("/")[2]), v) for k, v in result["stats"].items() if k.startswith(f"{s}/flat/"))
        if points:
            x, y = [n for n, _ in points], np.array([v["clean_ms"] for _, v in points]) / 1e3
            spread = np.array([[v["clean_ms"] - v["clean_ci"][0], v["clean_ci"][1] - v["clean_ms"]] for _, v in points]).T / 1e3
            ax.errorbar(x, y, yerr=spread, marker="o", color=COLORS[s], label=LABELS[s], capsize=2)
    ax.set(xscale="log", yscale="log", xlabel="Files in the table", ylabel="Time to clean 1,000 orphans (s)")
    ax.legend(fontsize=7)
    fig.tight_layout()
    for suffix in (".pdf", ".png"):
        fig.savefig(out / f"q6-f1-cleanup{suffix}", dpi=200)
    plt.close(fig)


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--prereg", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True)
    parser.add_argument("--results", type=Path, required=True)
    args = parser.parse_args(argv)
    result = analyze(tomllib.loads(args.prereg.read_text(encoding="utf-8")), *load(args.log))
    args.results.mkdir(parents=True, exist_ok=True)
    (args.results / "q6.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    (args.results / "q6.md").write_text(table(result), encoding="utf-8")
    figure(result, args.results)
    return result


if __name__ == "__main__":
    main()
