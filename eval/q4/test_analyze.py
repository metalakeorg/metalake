"""The analysis on logs built here: its intervals, its verdicts and its figures, with no stand-in needed."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

import analyze

PREREG = Path(__file__).with_name("preregistration.toml")
LEVELS = {"1gb": 10**9, "10gb": 10**10, "100gb": 10**11, "1000gb": 10**12}


def log(tmp_path: Path, *, b_bytes=lambda level: 2_400_000, b_ms=lambda level: 1.02, runs=6, inline=0) -> Path:
    """A log as the runner writes it: A scans in `level` seconds per 100 GB, B in b_ms times that."""
    rows = [{"kind": "session", "session": "s1", "preregistration_sha256": "x", "levels": list(LEVELS), "runs": runs,
             "seed": 1, "environment": {},
             "manifests": {lv: {"bytes": size, "rows": 1, "expected": {}} for lv, size in LEVELS.items()},
             "seeding": {lv: {"inline_files": inline} for lv in LEVELS}}]
    for level, size in LEVELS.items():
        for rep in range(1, runs + 1):
            base = size / 1e11 * 60_000 + rep  # ms
            rows.append({"kind": "run", "warmup": False, "valid": True, "case": "A", "level": level, "rep": rep,
                         "t_total_ns": base * 1e6, "pg_calls": 0, "pg_rows": 0, "pg_exec_ms": 0.0, "pg_bytes": 0,
                         "s3_bytes": size})
            rows.append({"kind": "run", "warmup": False, "valid": True, "case": "B", "level": level, "rep": rep,
                         "t_total_ns": base * b_ms(level) * 1e6, "pg_calls": 19, "pg_rows": 209,
                         "pg_exec_ms": 20.0, "pg_bytes": b_bytes(level), "s3_bytes": size})
    path = tmp_path / "q4.jsonl"
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n")
    return path


def run(tmp_path: Path, path: Path) -> dict:
    return analyze.main(["--prereg", str(PREREG), "--log", str(path), "--results", str(tmp_path / "results")])


def test_six_runs_give_min_and_max_at_96_9_percent():
    low, high, coverage = analyze.order_statistic_interval([5, 1, 4, 2, 6, 3])
    assert (low, high) == (1, 6) and coverage == pytest.approx(0.96875)


def test_eleven_runs_narrow_the_interval():
    low, high, coverage = analyze.order_statistic_interval(list(range(1, 12)))
    assert (low, high) == (2, 10) and coverage >= 0.95


def test_all_three_pass_when_metalake_matches_the_baseline(tmp_path):
    result = run(tmp_path, log(tmp_path))
    assert {k: v["pass"] for k, v in result["verdicts"].items()} == {"H1": True, "H2": True, "H3": True}
    assert result["incomplete"] == []
    for name in ("q4.json", "q4.md", "q4-f1-bytes.pdf", "q4-f1-bytes.png", "q4-f2-time.pdf", "q4-f2-time.png"):
        assert (tmp_path / "results" / name).exists(), name


def test_h1_fails_when_postgres_bytes_grow_with_the_data(tmp_path):
    result = run(tmp_path, log(tmp_path, b_bytes=lambda level: 2_400_000 * LEVELS[level] // 10**9))
    assert not result["verdicts"]["H1"]["pass"]


def test_h2_fails_above_four_mebibytes_or_with_inline_files(tmp_path):
    assert not run(tmp_path, log(tmp_path, b_bytes=lambda level: 5 << 20))["verdicts"]["H2"]["pass"]
    assert not run(tmp_path, log(tmp_path, inline=1))["verdicts"]["H2"]["pass"]


def test_h3_fails_when_metalake_is_slower_at_the_largest_level(tmp_path):
    result = run(tmp_path, log(tmp_path, b_ms=lambda level: 1.15 if level == "1000gb" else 1.0))
    assert not result["verdicts"]["H3"]["pass"] and result["verdicts"]["H3"]["level"] == "1000gb"
    assert result["ratios"]["1000gb"]["low"] <= result["ratios"]["1000gb"]["ratio"] <= result["ratios"]["1000gb"]["high"]


def test_missing_runs_are_reported_incomplete(tmp_path):
    path = log(tmp_path)
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    rows = [r for r in rows if not (r.get("case") == "B" and r.get("level") == "10gb" and r.get("rep") == 6)]
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n")
    assert run(tmp_path, path)["incomplete"] == ["B/10gb"]
