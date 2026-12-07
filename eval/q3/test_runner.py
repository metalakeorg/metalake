"""The runner's pieces that need no catalog: the order it keeps, what counts as a valid sweep, how a session resumes.
The session end to end runs against a local PostgreSQL (see the module's docstring for the command)."""

from __future__ import annotations

import tomllib
from pathlib import Path

import runner
import validate

PREREG = Path(__file__).with_name("preregistration.toml")


def test_the_order_is_the_seeds_and_covers_every_sweep():
    first = runner.order(3, 20261207)
    assert first == runner.order(3, 20261207)
    assert sorted(first) == [(c, i) for c in "ABC" for i in (1, 2, 3)]
    assert first != sorted(first)


def step(k, passes, late=0.0, client=0.1):
    return {"event": "step", "k": k, "rate": 25 * 1.5**k, "passes": passes, "late_issues": late,
            "cpu": {"client": client}}


def sweep(*steps, connections=64):
    return [{"event": "sweep", "connections_open": connections}, *steps, {"event": "end"}]


def test_the_ceiling_is_the_last_pass_before_the_first_failure():
    steps = [step(0, True), step(1, True), step(2, False), step(3, True), step(4, False)]
    assert validate.ceiling(steps) == 1
    assert validate.ceiling([step(0, False)]) is None


def test_a_sweep_counts_when_no_step_to_its_ceiling_measured_the_client():
    assert validate.sweep(sweep(step(0, True), step(1, True), step(2, False), step(3, False)), 64) == (True, None)
    # Past the ceiling the generator may lag: the server is saturated, and the step fails anyway.
    assert validate.sweep(sweep(step(0, True), step(1, False, late=0.5), step(2, False)), 64)[0]
    assert not validate.sweep(sweep(step(0, True, late=0.02), step(1, False), step(2, False)), 64)[0]
    assert not validate.sweep(sweep(step(0, True, client=0.9), step(1, False), step(2, False)), 64)[0]
    assert not validate.sweep(sweep(step(0, True), connections=10), 64)[0]
    assert not validate.sweep([{"event": "sweep", "connections_open": 64}, step(0, True)], 64)[0]


def test_a_session_resumes_from_its_counted_sweeps(tmp_path):
    path = tmp_path / "q3.jsonl"
    log = runner.Log(path, "s1")
    log.write("seed", curve="A", schema="q3_a_s1", ok=True)
    log.write("sweep", curve="B", sweep=1, valid=True)
    log.write("sweep", curve="C", sweep=2, valid=False)
    again = runner.Log(path, "s2")
    assert again.done == {("B", 1)} and again.seeded_a


def test_the_preregistration_names_what_the_runner_reads():
    prereg = tomllib.loads(PREREG.read_text(encoding="utf-8"))
    assert prereg["design"]["connections"] == 64
    assert prereg["design"]["load"]["sweeps"] == 3
    assert [c["id"] for c in prereg["design"]["curve"]] == ["A", "B", "C"]
    assert prereg["procedure"]["run_timeout_minutes"] > 0
