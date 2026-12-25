"""The director's decisions, with a stand-in for q7-pass that fails, dies, hangs or answers something else on demand."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

import director

PASS = """
import json, re, sys, time
import pyarrow as pa, pyarrow.ipc as ipc
verb, label, queries, results, texts, rules = sys.argv[1], sys.argv[2], json.loads(sys.argv[3]), sys.argv[4], sys.argv[5], json.loads(sys.argv[6])
def rule(query):
    return next((r for r in rules if r["query"] == query and re.search(r["pass"], label)), {"do": None})
say = lambda **line: print(json.dumps(line), flush=True)
if rule(0)["do"] == "die":
    sys.exit(1)
say(event="open")
if verb == "plans":
    for q in queries:
        open(f"{results}/q{q}.txt", "w").write("DataSourceExec: metalake=t")
        say(event="plan", statement=f"q{q}", error=None)
    sys.exit(0)
failed, answers = [], {}
for q in queries:
    do = rule(q)["do"]
    if do == "die":
        sys.exit(137)
    if do == "hang":
        time.sleep(60)
    if do == "fail":
        failed.append(q)
    else:
        answers[q] = do or [1, 2]
    say(event="query", query=q, error="no memory" if do == "fail" else None)
for q, rows in answers.items():
    table = pa.table({"v": rows})
    with ipc.new_file(f"{results}/q{q}.arrow", table.schema) as w:
        w.write_table(table)
say(event="pass", t_total_ns=1, failed=failed)
sys.exit(3 if failed else 0)
"""


@pytest.fixture
def session(tmp_path, monkeypatch):
    """Runs a session of queries 1, 2 and 3 under rules; answers its log and its exception."""
    fake = tmp_path / "pass.py"
    fake.write_text(PASS)
    texts = tmp_path / "queries"
    texts.mkdir()
    for query, text in ((1, "select v from t limit 2;"), (2, "select v from t;"), (3, "select v from t limit 2;")):
        (texts / f"{query}.sql").write_text(text)
    prereg = tmp_path / "p.toml"
    prereg.write_text("""
meta = { status = "draft" }
procedure = { passes = 2, query_timeout_minutes = 1 }
[design]
seed = 1
workload = { order = [3, 1, 4, 2], left_out = { queries = [4] } }
engine = { memory_limit = "1G", target_partitions = 1 }
""")
    monkeypatch.setattr(director, "remove", lambda _: None)
    monkeypatch.setattr(director.seeding, "read_manifest", lambda _: {"tables": {"t": {}}})
    monkeypatch.setattr(director.seeding, "summary", lambda _: {})

    def run(*rules, options=()):
        def command(self, verb, case, queries, name, results, spill, texts, extra):
            return [sys.executable, str(fake), verb, results.name, json.dumps(queries), str(results), texts, json.dumps(rules)]

        monkeypatch.setattr(director.Director, "command", command)
        log, stopped = tmp_path / "q7.jsonl", None
        try:
            director.main(["--prereg", str(prereg), "--log", str(log), "--runs", str(tmp_path / "runs"), "--work", str(tmp_path / "work"),
                           "--volume", "-", "--out", "s3://b/q7", "--catalog", "-", "--queries", str(texts), *options])
        except director.Stop as e:
            stopped = str(e)
        return [json.loads(line) for line in log.read_text().splitlines()], stopped

    return run


def rule(match: str, query: int, do) -> dict:
    return {"pass": match, "query": query, "do": do}


def passes(log: list[dict], *roles: str) -> list[str]:
    return [r["results"][3:] for r in log if r["kind"] == "pass" and (not roles or r["role"] in roles)]


def test_a_session_is_a_warm_up_and_pairs_that_alternate(session):
    log, stopped = session()
    assert stopped is None and log[-1]["ok"]
    order = passes(log)
    assert order[:2] == ["warmup-A", "warmup-B"]
    assert all(r["asked"] == [3, 1, 2] for r in log if r["kind"] == "pass"), "4 is left out by the design"
    first, second = order[2:4], order[4:6]
    assert sorted(first) == ["measured-A-1", "measured-B-1"] and len(order) == 6
    assert [p[9] for p in second] == [p[9] for p in reversed(first)]
    assert all(r["valid"] for r in log if r["kind"] == "pass")


@pytest.mark.parametrize("do", ["fail", "die"])
def test_a_query_that_fails_twice_leaves_both_cases_and_is_tried_alone(session, do):
    log, stopped = session(rule("warmup-B", 1, do))
    assert stopped is None
    settled = next(r for r in log if r["kind"] == "settled")
    assert settled["excluded"] == [1]
    assert passes(log, "alone") == ["alone-A", "alone-B"]
    measured = [r for r in log if r.get("role") == "measured"]
    assert len(measured) == 4 and all(r["valid"] and r["asked"] == [3, 2] for r in measured)


def test_a_query_that_fails_once_stays(session):
    log, stopped = session(rule("warmup-A$", 1, "die"))
    assert stopped is None and log[-1]["excluded"] == []
    assert passes(log, "warmup") == ["warmup-A", "warmup-A-again1", "warmup-B"]


def test_a_query_that_takes_too_long_ends_its_pass(session):
    log, stopped = session(rule("measured-A-1$", 1, "hang"), options=("--query-timeout", "8"))
    row = next(r for r in log if r.get("results", "").endswith("measured-A-1"))
    assert not row["valid"] and row["failed"][0]["query"] == 1 and "timed out" in row["failed"][0]["error"]
    assert stopped is None and "measured-A-1-again1" in passes(log)


def test_a_measured_pass_is_repeated_once(session):
    log, stopped = session(rule("measured-B-2", 1, "fail"))
    assert [p for p in passes(log) if "B-2" in p] == ["measured-B-2", "measured-B-2-again1"]
    assert "not whole" in stopped and not log[-1]["ok"]


def test_another_answer_is_a_tie_only_if_the_queries_agree_without_their_limit(session):
    log, stopped = session(rule("(warmup|measured)-B", 1, [1, 3]))
    assert stopped is None
    assert next(r for r in log if r["kind"] == "settled")["ties"] == [1]
    assert len([r for r in log if r["kind"] == "tie"]) == 1


def test_a_tie_answers_the_same_number_of_rows(session):
    log, stopped = session(rule("measured-B-1", 1, [1]))
    assert "not whole" in stopped
    assert "another number of rows" in next(r for r in log if r.get("role") == "measured" and not r["valid"])["differ"]["q1"]


@pytest.mark.parametrize("query", [2, 3])
def test_another_answer_with_no_tie_stops_the_session_but_not_the_trial(session, query):
    # Query 2 has no LIMIT; query 3 differs without its LIMIT too.
    wrong = rule("(warmup|unlimited|measured)-B", query, [1, 3])
    log, stopped = session(wrong)
    assert "no tie explains it" in stopped and not passes(log, "measured")
    log, stopped = session(wrong, options=("--trial",))
    assert stopped is None and not log[-1]["ok"]


def test_the_trial_measures_no_pairs_and_reads_strings_as_metalake_does(session):
    log, stopped = session(options=("--trial",))
    assert stopped is None and passes(log) == ["warmup-A", "warmup-B", "utf8-A"]
    assert [r["settings"] for r in log if r.get("role") == "utf8"] == [director.UTF8]
    assert len([r for r in log if r["kind"] == "plans_compared"]) == 2


def test_a_case_that_does_not_open_stops_the_session(session):
    log, stopped = session(rule("warmup-A", 0, "die"))
    assert "does not open" in stopped and len(passes(log)) == 2


def test_a_limit_is_taken_from_the_end_of_each_statement_alone():
    text = "select * from (select 1 limit 3) order by 1\n LIMIT 100;\nselect 2 limit 5 ;\n"
    assert director.unlimited(text) == "select * from (select 1 limit 3) order by 1\n ;\nselect 2 ;\n"


def test_what_a_pass_is_given(tmp_path):
    parser = {"only": None, "query_timeout": None, "memory_limit": None, "probe": None, "role": "metalake", "tables": ["t", "u"], "volume": "/v:/work",
              "network": None, "image": "q7-harness", "out": "s3://b/q7", "catalog": "postgresql://c"}
    args = type("Args", (), parser)
    prereg = {"design": {"workload": {"order": [1]}, "engine": {"memory_limit": "48G", "target_partitions": 8}},
              "procedure": {"query_timeout_minutes": 30}}
    made = director.Director(args, prereg, director.Log(tmp_path / "l", "s"))
    command = " ".join(made.command("run", "A", [1, 2], "n", Path("/work/r"), Path("/work/s"), "/queries", {}))
    for part in ("-v /v:/work", "pass run --case A --data s3://b/q7/data --tables t,u", "--order 1,2",
                 "--set datafusion.runtime.memory_limit=48G", "--set datafusion.runtime.temp_directory="):
        assert part in command
