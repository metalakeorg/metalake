"""Q6's runner and analysis without a cloud: the order, the retries, and a verdict for each way a hypothesis can fail."""

from __future__ import annotations

import json
import tomllib
from pathlib import Path
from types import SimpleNamespace

import pytest

import analyze
import runner

PREREG = tomllib.loads((Path(__file__).parent / "preregistration.toml").read_text(encoding="utf-8"))
DESIGN = PREREG["design"]


# ---- the runner ----

def test_blocks_are_the_design_s_in_a_seeded_order():
    cells = runner.cells(DESIGN)
    assert len(cells) == len(set(cells)) == 15
    assert runner.order(cells, 1) == runner.order(cells, 1) != cells
    assert set(runner.order(cells, 1)) == set(cells)
    assert [c.files for c in runner.cells(DESIGN, ("M",), ["partitioned"])] == [1_000_000]


class FakeClient:
    """A client that answers what the script says, one entry per run."""

    script: list = []
    started = 0

    def __init__(self, *_):
        FakeClient.started += 1

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def answer(self, _):
        return {"event": "ready"}

    def received(self):
        return 0

    def clean(self, run, _):
        return FakeClient.script.pop(0)


@pytest.fixture
def block(tmp_path, monkeypatch):
    def run(script, audits=None, warmup=1, measured=2):
        FakeClient.script, FakeClient.started = list(script), 0
        audits = iter(audits or [])
        monkeypatch.setattr(runner, "Client", FakeClient)
        monkeypatch.setattr(runner, "ask", lambda *c, **_: next(audits, {"ok": True}) if c[1] == "audit" else {"ok": True})
        args = SimpleNamespace(out="s3://b/q6", catalog="postgresql://c", wait=0)
        path = tmp_path / "q6.jsonl"
        ok = runner.block(args, runner.Log(path, "s"), runner.Cell("D", "flat", 1000), 1, warmup, measured, 1)
        return ok, [json.loads(l) for l in path.read_text().splitlines()]

    return run


def test_failed_run_is_repeated_once_on_orphans_of_its_own(block):
    good, bad = {"ok": True}, {"ok": False, "error": "x"}
    ok, rows = block([good, bad, good, good])
    assert ok and [(r["run"], r["attempt"], r["valid"]) for r in rows if r["kind"] == "run"] == [
        (0, 1, True), (1, 1, False), (2, 2, True), (3, 1, True)]
    ok, rows = block([good, bad, bad, good])
    assert not ok and rows[-1]["valid_runs"] == 1


def test_lost_client_is_started_again(block):
    ok, _ = block([{"ok": True}, {"ok": False, "lost": True}, {"ok": True}, {"ok": True}])
    assert ok and FakeClient.started == 2


def test_live_file_deleted_stops_the_session(block):
    with pytest.raises(runner.LiveFileDeleted):
        block([{"ok": True}] * 3, audits=[{"ok": True}, {"ok": False, "live_deleted": 1, "examples": ["a"]}])


def test_a_log_resumes(tmp_path):
    log = runner.Log(tmp_path / "q6.jsonl", "a")
    cell = runner.Cell("M", "flat", 1000)
    log.write("seed", **cell.fields(), ok=True)
    log.write("block", **cell.fields(), ok=True)
    log.write("block", **runner.Cell("D", "flat", 1000).fields(), ok=False)
    again = runner.Log(tmp_path / "q6.jsonl", "b")
    assert again.seeded == again.done == {cell}


# ---- the analysis ----

def session(**change) -> dict[str, list[dict]]:
    """A session in which every hypothesis holds; `change` alters a run of a block before it is added."""
    runs = {}
    for layout in DESIGN["layout"]:
        for files in layout["sizes"]:
            for system in analyze.SYSTEMS:
                rows = []
                for i in range(PREREG["procedure"]["warmup_runs"] + PREREG["procedure"]["runs"]):
                    find = (10 if system == "M" else 100 + files / 10) * (1 + i / 1000)
                    lists = 0 if system == "M" else files // 1000 + 1
                    row = {"system": system, "layout": layout["id"], "files": files, "run": i, "warmup": i < PREREG["procedure"]["warmup_runs"], "valid": True,
                           "read_bytes": 1000, "audit": {"ok": True},
                           "answer": {"ok": True, "t_clean_ms": find + 100, "t_find_ms": find,
                                      "s3_find": {"list": lists, "get": 0, "head": 0, "put": 0, "delete": 0},
                                      "s3": {"list": lists, "get": 0, "head": 0, "put": 0, "delete": 1}}}
                    if "alter" in change:
                        change["alter"](row)
                    rows.append(row)
                runs[analyze.key(system, layout["id"], files)] = rows
    return runs


def verdicts(runs) -> dict[str, bool]:
    return {h: v["pass"] for h, v in analyze.analyze(PREREG, runs, None)["verdicts"].items()}


def test_every_hypothesis_holds():
    assert verdicts(session()) == {"H1": True, "H2": True, "H3": True, "H4": True}


def only(system, files=None, run=None):
    return lambda r: r["system"] == system and files in (None, r["files"]) and run in (None, r["run"])


@pytest.mark.parametrize(("hypothesis", "where", "what"), [
    ("H1", only("M", run=5), lambda r: r["answer"]["s3_find"].update(get=1)),
    ("H1", only("M", 1_000_000), lambda r: r["answer"].update(t_clean_ms=200)),
    ("H2", only("I", 1_000_000), lambda r: r["answer"].update(t_find_ms=1500)),
    ("H2", only("D", 100_000, 7), lambda r: r["answer"]["s3_find"].update(list=99)),
    ("H3", only("D", 1_000_000), lambda r: r["answer"].update(t_clean_ms=50)),
    ("H4", only("D", 1000, 0), lambda r: r["audit"].update(ok=False, orphans_left=1)),
])
def test_each_rule_refutes(hypothesis, where, what):
    def alter(row):
        if where(row):
            what(row)

    assert verdicts(session(alter=alter))[hypothesis] is False


def test_incomplete_block_passes_nothing_that_needs_it():
    runs = session()
    runs["I/flat/1000000"] = runs["I/flat/1000000"][:-1]
    got = verdicts(runs)
    assert got == {"H1": True, "H2": False, "H3": False, "H4": False}


def test_median_interval_of_ten():
    low, high, coverage = analyze.median_interval(list(range(1, 11)))
    assert (low, high) == (2, 9) and round(coverage, 3) == 0.979


def test_outputs(tmp_path):
    log = tmp_path / "q6.jsonl"
    rows = [{"kind": "run"} | r for rows in session().values() for r in rows]
    cost = {"kind": "register_cost", "answer": {"ok": True, "register_ms": [1, 2], "commit_with_intent_ms": [3], "commit_without_ms": [2]}}
    log.write_text("\n".join(json.dumps(r) for r in [*rows, cost]))
    result = analyze.main(["--prereg", str(Path(__file__).parent / "preregistration.toml"), "--log", str(log),
                           "--results", str(tmp_path / "results")])
    assert result["register_cost"]["register_ms"]["median_ms"] == 1.5 and not result["missing"]
    assert {p.name for p in (tmp_path / "results").iterdir()} == {"q6.json", "q6.md", "q6-f1-cleanup.pdf", "q6-f1-cleanup.png"}
