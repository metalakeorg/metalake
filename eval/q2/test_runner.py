"""The runner's pieces that need no catalog: the order it keeps, what it reads of a run's output, what it counts as
valid. The session end to end runs against the local stand-in (test_local.py)."""

from __future__ import annotations

import json
from pathlib import Path

import probes
import runner
import validate

PREREG = Path(__file__).with_name("preregistration.toml")


def test_the_order_is_the_seeds_and_covers_every_cell():
    first = runner.matrix([1000, 10000], ["pruned", "full"], 6, 20261204)
    again = runner.matrix([1000, 10000], ["pruned", "full"], 6, 20261204)
    assert first == again
    assert len(first) == len(set(first)) == 2 * 2 * 2 * 6
    assert first != sorted(first)


def test_a_run_prints_its_answer_then_its_counters():
    answer = {"case": "M", "planned_files": 100}
    counted = {"pg_in": 10, "pg_out": 20, "s3_in": 0, "s3_out": 0}
    stdout = json.dumps(answer) + "\n" + json.dumps({"counters": counted}) + "\n"
    assert runner.parse(stdout) == (answer, counted)
    assert runner.parse("") == ({"error": "q2-plan printed no answer"}, None)
    assert probes.counters(counted)["pg_bytes"] == 30


def test_a_run_is_valid_when_it_plans_what_it_selects():
    good = {"t_plan_ns": 1, "t_open_ns": 1, "planned_files": 100, "expected_files": 100, "planned_as_expected": True}
    assert validate.check(good) == (True, None)
    assert not validate.check(good | {"planned_as_expected": False, "planned_files": 99})[0]
    assert not validate.check({"error": "boom"})[0]
    assert validate.control(good | {"case": "M", "store_requests": 2})
    assert validate.control(good | {"case": "D", "store_requests": 2}) is None


def test_a_session_resumes_from_its_valid_runs(tmp_path):
    path = tmp_path / "q2.jsonl"
    log = runner.Log(path, "s1")
    log.write("run", warmup=False, case="M", size=1000, query="pruned", rep=1, valid=True)
    log.write("run", warmup=False, case="D", size=1000, query="pruned", rep=1, valid=False)
    log.write("run", warmup=True, case="D", size=1000, query="full", rep=0, valid=True)
    assert runner.Log(path, "s2").done == {("M", 1000, "pruned", 1)}


def test_the_preregistration_names_what_the_runner_reads():
    import tomllib

    prereg = tomllib.loads(PREREG.read_text(encoding="utf-8"))
    assert [q["id"] for q in prereg["design"]["query"]] == ["pruned", "full"]
    assert prereg["procedure"]["runs"] == 6 and prereg["procedure"]["warmup_runs"] == 1
