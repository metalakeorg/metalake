"""The analysis on logs built here: its intervals, each verdict passing and failing by its own rule, an incomplete
cell, a resumed session, and the figures. No catalog or store needed."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

import analyze

PREREG = Path(__file__).with_name("preregistration.toml")
SIZES = [1000, 10000, 100000, 1000000, 10000000]


def log(tmp_path: Path, *, m_ms=lambda n: 100.0, d_ms=lambda n: 20 + n / 10_000, m_rows=lambda n: 113,
        d_bytes=lambda n: 250 * n, runs=6, skip=()) -> Path:
    """A log as the runner writes it: each case's plan time and metadata as functions of the table's files."""
    rows = [{"kind": "session", "session": "s1", "preregistration_sha256": "x", "sizes": SIZES,
             "queries": ["pruned", "full"], "runs": runs, "seed": 1, "counted": True, "environment": {}}]
    for size in SIZES:
        for query in ("pruned", "full"):
            files = 100 if query == "pruned" else size
            for rep in range(1, runs + 1):
                if (size, query, rep) in skip:
                    continue
                jitter = 1 + rep / 1000
                common = {"kind": "run", "warmup": False, "valid": True, "size": size, "query": query, "rep": rep,
                          "planned_files": files, "wall_ms": 1.0}
                rows.append(common | {"case": "D", "t_plan_ns": d_ms(size) * jitter * 1e6,
                                      "t_open_ns": d_ms(size) / 2 * 1e6, "store_requests": 13,
                                      "store_bytes": d_bytes(size), "pg_calls": 0, "pg_rows": 0, "pg_exec_ms": 0.0,
                                      "pg_bytes": 0, "s3_bytes": d_bytes(size)})
                rows.append(common | {"case": "M", "t_plan_ns": m_ms(size) * jitter * 1e6, "t_open_ns": 50e6,
                                      "store_requests": 0, "store_bytes": 0, "pg_calls": 11,
                                      "pg_rows": m_rows(size), "pg_exec_ms": 2.0, "pg_bytes": 30_000,
                                      "s3_bytes": 0})
    # A warm-up and an invalid run, which never count.
    rows.append({"kind": "run", "warmup": True, "valid": True, "case": "M", "size": 1000, "query": "pruned", "rep": 0,
                 "t_plan_ns": 9e12})
    rows.append({"kind": "run", "warmup": False, "valid": False, "case": "M", "size": 1000, "query": "pruned",
                 "rep": 1, "t_plan_ns": 9e12})
    path = tmp_path / "q2.jsonl"
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n")
    return path


def run(tmp_path: Path, path: Path) -> dict:
    return analyze.main(["--prereg", str(PREREG), "--log", str(path), "--results", str(tmp_path / "results")])


def test_six_runs_give_min_and_max_at_96_9_percent():
    low, high, coverage = analyze.order_statistic_interval([5, 1, 4, 2, 6, 3])
    assert (low, high) == (1, 6) and coverage == pytest.approx(0.96875)


def test_all_three_pass_when_metalake_stays_flat_and_delta_grows(tmp_path):
    result = run(tmp_path, log(tmp_path))
    assert {k: v["pass"] for k, v in result["verdicts"].items()} == {"H1": True, "H2": True, "H3": True}
    assert result["statistics"]["M/1000/pruned"]["t_plan_ms"]["n"] == 6  # the warm-up and the invalid run left out
    assert result["incomplete"] == [] and result["control"] == []


def test_h1_fails_when_metalake_grows_past_one_and_a_half(tmp_path):
    result = run(tmp_path, log(tmp_path, m_ms=lambda n: 100.0 if n < 10**7 else 160.0))
    assert not result["verdicts"]["H1"]["pass"]
    assert result["verdicts"]["H1"]["t_plan_growth"] == pytest.approx(1.6)


def test_h1_fails_when_metalake_reads_more_rows_from_a_larger_table(tmp_path):
    result = run(tmp_path, log(tmp_path, m_rows=lambda n: 113 if n < 10**6 else 114))
    assert not result["verdicts"]["H1"]["pass"] and result["verdicts"]["H1"]["pg_rows_values"] == [113, 114]


def test_h2_fails_when_delta_reads_no_more_metadata(tmp_path):
    result = run(tmp_path, log(tmp_path, d_bytes=lambda n: 1_000_000))
    assert not result["verdicts"]["H2"]["pass"] and not result["verdicts"]["H2"]["store_bytes_rising"]


def test_h2_fails_when_delta_grows_less_than_tenfold(tmp_path):
    result = run(tmp_path, log(tmp_path, d_ms=lambda n: 100 + n / 10**6))
    assert not result["verdicts"]["H2"]["pass"] and result["verdicts"]["H2"]["t_plan_growth"] < 10


def test_h3_fails_when_delta_plans_faster_at_the_largest_size(tmp_path):
    result = run(tmp_path, log(tmp_path, m_ms=lambda n: 2000.0))
    assert not result["verdicts"]["H3"]["pass"] and result["verdicts"]["H3"]["ratio"] < 1


def test_network_ratio_is_delta_s_bytes_over_metalake_s(tmp_path):
    result = run(tmp_path, log(tmp_path))
    assert result["network_ratios"]["10000000/pruned"] == pytest.approx(
        {"ratio": 250 * 10**7 / 30_000, "low": 250 * 10**7 / 30_000, "high": 250 * 10**7 / 30_000})


def test_a_cell_short_of_runs_is_incomplete(tmp_path):
    result = run(tmp_path, log(tmp_path, skip={(10**7, "full", 6)}))
    assert result["incomplete"] == ["D/10000000/full", "M/10000000/full"]


def test_metalake_asking_the_store_is_reported(tmp_path):
    path = log(tmp_path)
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    for r in rows:
        if r.get("case") == "M" and r.get("size") == 1000 and r.get("rep") == 2:
            r["store_requests"] = 1
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n")
    assert len(run(tmp_path, path)["control"]) == 2  # both queries


def test_results_and_figures_are_written(tmp_path):
    run(tmp_path, log(tmp_path))
    out = tmp_path / "results"
    for name in ("q2.json", "q2.md", "q2-f1-plan.pdf", "q2-f1-plan.png", "q2-f2-metadata.pdf"):
        assert (out / name).stat().st_size > 0
