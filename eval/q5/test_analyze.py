"""Q5's analyzer and validator on synthetic blocks: the statistics, the verdicts and the rules they follow."""

from __future__ import annotations

import json
import tomllib
from pathlib import Path

import numpy as np

import analyze
import validate

PREREG = tomllib.loads((Path(__file__).parent / "preregistration.toml").read_text(encoding="utf-8"))


def lines(system: str, k: int, ms: list[float], warmup: int = 2, fail: set[int] = frozenset()) -> list[dict]:
    rows = [{"event": "commit", "system": system, "k": k, "index": i, "warmup": True, "ok": True,
             "t_commit_ms": 99.0} for i in range(warmup)]
    for j, t in enumerate(ms):
        i = warmup + j
        row = {"event": "commit", "system": system, "k": k, "index": i, "warmup": False, "ok": j not in fail,
               "t_commit_ms": t, "t_stage_ms": t / 2 if system == "P" else None,
               "t_request_ms": t / 2 if system == "P" else None, "pg_calls": 3, "pg_exec_ms": 1.0,
               "s3": {"put": 2 * k, "get": 0, "head": 0, "list": 0, "delete": 0} if system == "P" else None,
               "client_net": {"pg_in": 100, "pg_out": 50, "s3_in": 0, "s3_out": 0} if system == "M" else None,
               "server_net": {"pg_in": 10, "pg_out": 5, "s3_in": 7, "s3_out": 3} if system == "P" else None}
        rows.append(row)
    return rows + [{"event": "end", "system": system, "k": k}]


def session(tmp: Path, factor: dict[int, float]) -> tuple[dict, dict]:
    rng = np.random.default_rng(1)
    blocks, rows = {}, {}
    for k in PREREG["design"]["levels"]:
        m = list(rng.normal(5 + 0.01 * k, 0.2, 200))
        p = list(np.asarray(m) * factor[k])
        for s, ms in (("M", m), ("P", p)):
            blocks[(s, k)] = lines(s, k, ms)
            rows[(s, k)] = {"system": s, "k": k, "visible": {"same": True}, "commits_file": f"{s}{k}-1.jsonl"}
    return blocks, rows


def test_validity():
    good = lines("M", 1, [1.0] * 10)
    assert validate.block(good, 2, 10) == (True, None)
    assert validate.acknowledged(good) == 12
    assert not validate.block(good[:-1], 2, 10)[0]
    assert not validate.block(good, 2, 11)[0]
    two_failed = lines("M", 1, [1.0] * 100, fail={3, 7})
    assert not validate.block(two_failed, 2, 100)[0]
    assert validate.block(lines("M", 1, [1.0] * 100, fail={3}), 2, 100)[0]


def test_median_interval_covers():
    lo, hi, coverage = analyze.quantile_interval(list(range(1, 201)), 0.5)
    assert lo < 100.5 < hi and coverage >= 0.95
    lo, hi, coverage = analyze.quantile_interval([float(x) for x in range(1, 201)], 0.99)
    assert hi == 200 and coverage < 0.95  # 200 commits do not bound p99 at 95 %: the coverage is reported


def test_verdicts_pass_when_polaris_slower_and_growing(tmp_path):
    blocks, rows = session(tmp_path, {1: 2.0, 10: 3.0, 100: 5.0, 1000: 10.0})
    result = analyze.analyze(PREREG, blocks, rows)
    assert result["complete"]
    assert all(v["pass"] for v in result["verdicts"].values())
    assert result["ratios"]["1000"]["ci"][0] > result["ratios"]["1"]["ci"][1]


def test_verdicts_fail_when_equal(tmp_path):
    blocks, rows = session(tmp_path, {1: 1.0, 10: 1.0, 100: 1.0, 1000: 1.0})
    result = analyze.analyze(PREREG, blocks, rows)
    assert not result["verdicts"]["H2"]["pass"] and not result["verdicts"]["H3"]["pass"]


def test_h1_fails_on_a_wrong_check(tmp_path):
    blocks, rows = session(tmp_path, {1: 2.0, 10: 3.0, 100: 5.0, 1000: 10.0})
    rows[("P", 10)]["visible"] = {"same": False}
    assert not analyze.analyze(PREREG, blocks, rows)["verdicts"]["H1"]["pass"]


def test_main_writes_results(tmp_path):
    blocks, rows = session(tmp_path, {1: 2.0, 10: 3.0, 100: 5.0, 1000: 10.0})
    commits = tmp_path / "commits"
    commits.mkdir()
    log = []
    for (s, k), block in blocks.items():
        (commits / f"{s}{k}-1.jsonl").write_text("\n".join(json.dumps(l) for l in block), encoding="utf-8")
        log.append(json.dumps({"kind": "block", "valid": True, **rows[(s, k)]}))
    (tmp_path / "q5.jsonl").write_text("\n".join(log), encoding="utf-8")
    prereg = Path(__file__).parent / "preregistration.toml"
    result = analyze.main(["--prereg", str(prereg), "--log", str(tmp_path / "q5.jsonl"), "--commits", str(commits),
                           "--results", str(tmp_path / "results")])
    assert result["verdicts"]["H2"]["pass"]
    for name in ("q5.json", "q5.md", "q5-f1-latency.pdf", "q5-f2-breakdown.png"):
        assert (tmp_path / "results" / name).exists()
