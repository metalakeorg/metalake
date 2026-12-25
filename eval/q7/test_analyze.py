from __future__ import annotations

import pytest

import analyze

PREREG = {"design": {"seed": 1, "workload": {"left_out": {"queries": [67]}}}, "procedure": {"passes": 6}}


def passed(case: str, pair: int, seconds: float, valid: bool = True) -> dict:
    """A pass of two queries, whose counters run on from the opening."""
    def counters(s3: int, pg: int) -> dict:
        return {"s3_in": s3, "s3_out": 1, "pg_in": pg, "pg_out": 0}

    def answer(query: int, s3: int, pg: int, disk: int) -> dict:
        return {"query": query, "t_query_ns": seconds * 5e8, "t_plan_ns": 1e6, "t_exec_ns": seconds * 5e8 - 1e6,
                "network": counters(s3, pg), "disk_bytes": disk}

    return {"kind": "pass", "role": "measured", "case": case, "pair": pair, "valid": valid, "results": f"{case}-{pair}",
            "opened": {"t_open_ns": 2e6, "network": counters(10, 3), "disk_bytes": 0},
            "answers": [answer(1, 110, 5, 0), answer(2, 310, 9, 7)], "pass": {"t_total_ns": seconds * 1e9, "peak_memory": 1},
            "postgres": {"calls": 0, "exec_ms": 0.0}}


def log(a: list[float], b: list[float]) -> dict:
    return {"passes": [passed(c, i, s) for c, times in (("A", a), ("B", b)) for i, s in enumerate(times, 1)],
            "settled": {"excluded": [], "ties": []}, "plans_compared": {"compared": 2, "differ": {}}}


@pytest.mark.parametrize(("b", "passes"), [(105.0, True), (105.1, False)])
def test_h1_holds_up_to_five_per_cent(b, passes):
    result = analyze.analyze(PREREG, log([100.0] * 6, [b] * 6))
    assert result["verdicts"]["H1"]["pass"] is passes


def test_h1_does_not_pass_without_every_pass():
    result = analyze.analyze(PREREG, log([100.0] * 6, [100.0] * 5))
    assert not result["complete"] and not result["verdicts"]["H1"]["pass"]


def test_an_invalid_pass_does_not_count():
    session = log([100.0] * 6, [100.0] * 6)
    session["passes"].append(passed("B", 6, 900.0, valid=False))
    result = analyze.analyze(PREREG, session)
    assert result["cases"]["B"]["total_ci"] == [100_000.0, 100_000.0] and result["invalid_passes"] == ["B-6"]


def test_a_querys_bytes_are_the_difference_with_the_one_before():
    result = analyze.read(passed("B", 1, 10.0))
    assert [q["s3_bytes"] for q in result["queries"].values()] == [100, 200]
    assert (result["s3_bytes"], result["pg_bytes"], result["disk_bytes"], result["open_s3_bytes"]) == (300, 6, 7, 11)


def test_the_interval_of_six_passes_is_the_whole_range():
    assert analyze.median_interval([3, 1, 2, 6, 5, 4]) == (1, 6, 0.96875)
