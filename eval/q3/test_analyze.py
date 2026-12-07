"""The analyzer on sweeps whose ceilings are known: the rule applied again, the medians, the headroom over the demand,
the five verdicts and the figures."""

from __future__ import annotations

import json
import tomllib
from pathlib import Path

import analyze

PREREG = tomllib.loads(Path(__file__).with_name("preregistration.toml").read_text(encoding="utf-8"))


def step(k, ok=True, p99_ms=10.0, waits=None, served_share=1.0, errors=0):
    rate = 25 * 1.5**k
    scheduled = int(rate * 120)
    return {"event": "step", "k": k, "rate": rate, "scheduled": scheduled, "served": int(scheduled * served_share),
            "served_rate": rate * served_share, "error_count": errors,
            "latency_us": {"p50": 1000, "p95": 5000, "p99": int((p99_ms if ok else 500) * 1000)},
            "waits": waits or {"CPU": 10}, "pg": {"calls": scheduled * 3, "exec_ms": scheduled * 0.5},
            "window": {"start": "2026-12-08T10:00:00Z", "end": "2026-12-08T10:02:00Z"}}


def sweep_to(top, waits=None):
    """A sweep whose last passing step is k = top."""
    return [step(k, waits=waits) for k in range(top + 1)] + [step(top + 1, ok=False), step(top + 2, ok=False)]


def test_the_rule_is_applied_again_from_the_numbers():
    slo = 100
    assert analyze.passes(step(3), slo)
    assert not analyze.passes(step(3, p99_ms=101), slo)
    assert not analyze.passes(step(3, served_share=0.98), slo)
    assert not analyze.passes(step(3, errors=1), slo)
    steps = [step(0), step(1), step(2, ok=False), step(3)]
    assert analyze.ceiling(steps, slo) == 1


def known_sweeps():
    lock = {"Lock": 90, "CPU": 10}
    return {("A", i): sweep_to(14 + i) for i in (1, 2, 3)} | {("B", i): sweep_to(11) for i in (1, 2, 3)} | {
        ("C", i): sweep_to(6, waits=lock) for i in (1, 2, 3)}


def test_ceilings_medians_headroom_and_verdicts():
    result = analyze.analyze(PREREG, known_sweeps(), [])
    a, b, c = (result["curves"][k]["median"] for k in "ABC")
    assert a == 25 * 1.5**16 and b == 25 * 1.5**11 and c == 25 * 1.5**6
    d = PREREG["demand"]
    assert abs(result["headroom"]["plans"] - a / d["plans_per_s"]) < 1e-9
    assert result["verdicts"]["H1"] == (a >= 2 * d["plans_per_s"])
    assert result["verdicts"]["H2"] == (b >= 2 * d["commits_per_s"])
    assert result["verdicts"]["H5"] == (c >= 2 * d["per_table_commits_per_s"])
    # Every B sweep tops out above every C sweep: B / C > 1 in every resample.
    assert result["verdicts"]["H3"] and result["b_over_c"]["ci95"][0] > 1
    assert result["verdicts"]["H4"]


def test_h4_fails_when_one_sweep_waits_elsewhere():
    sweeps = known_sweeps()
    sweeps[("C", 2)] = sweep_to(6, waits={"Lock": 10, "IO": 90})
    assert not analyze.analyze(PREREG, sweeps, [])["verdicts"]["H4"]


def test_a_ceiling_with_the_server_idle_is_the_clients():
    sweeps = known_sweeps()
    from datetime import datetime

    at = datetime.fromisoformat("2026-12-08T10:01:00+00:00")
    idle = analyze.analyze(PREREG, sweeps, [(at, 30.0)])
    assert all(s["client_bound"] for s in idle["sweeps"] if s["curve"] == "A")
    busy = analyze.analyze(PREREG, sweeps, [(at, 95.0)])
    assert not any(s["client_bound"] for s in busy["sweeps"])


def test_the_session_in_files_out(tmp_path):
    steps_dir = tmp_path / "steps"
    steps_dir.mkdir()
    log = tmp_path / "q3.jsonl"
    with log.open("w", encoding="utf-8") as f:
        for (curve, i), steps in known_sweeps().items():
            name = f"{curve}{i}-1.jsonl"
            lines = [{"event": "sweep"}, *steps, {"event": "end"}]
            (steps_dir / name).write_text("".join(json.dumps(l) + "\n" for l in lines), encoding="utf-8")
            f.write(json.dumps({"kind": "sweep", "curve": curve, "sweep": i, "valid": True, "steps_file": name}) + "\n")
        # A sweep that did not count is never read.
        f.write(json.dumps({"kind": "sweep", "curve": "A", "sweep": 9, "valid": False, "steps_file": "none"}) + "\n")
    out = tmp_path / "results"
    result = analyze.main(["--prereg", str(Path(__file__).with_name("preregistration.toml")), "--log", str(log),
                           "--steps", str(steps_dir), "--results", str(out)])
    assert result["curves"]["A"]["sweeps"] == 3
    for name in ("q3.json", "q3.md", "f1-latency-throughput.pdf", "f2-waits.png"):
        assert (out / name).exists()
