"""The runner end to end on the local stand-in (local-up.sh) and the harness image: the log it writes, the order it
keeps, and a session that resumes.

Skipped unless the stand-in is up and the image q1-harness is built.
"""

from __future__ import annotations

import json
import os

import pytest

import runner
from test_probes import image_built

pytestmark = pytest.mark.skipif(
    not os.environ.get("Q1_PROBE") or not image_built(), reason="no local stand-in (local-up.sh) or no q1-harness"
)
RUNS = 2


def lines(path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


@pytest.fixture(scope="module")
def session(lake, tmp_path_factory):
    work = tmp_path_factory.mktemp("runner")
    env_file = work / "scan.env"
    env_file.write_text("\n".join([
        "AWS_ENDPOINT_URL=http://q1-minio:9000", "AWS_ENDPOINT=http://q1-minio:9000", "AWS_ALLOW_HTTP=true",
        f"AWS_ACCESS_KEY_ID={os.environ['AWS_ACCESS_KEY_ID']}",
        f"AWS_SECRET_ACCESS_KEY={os.environ['AWS_SECRET_ACCESS_KEY']}", f"AWS_REGION={os.environ['AWS_REGION']}",
    ]) + "\n")
    argv = ["--prereg", str(runner.Path(__file__).with_name("preregistration.toml")), "--log", str(work / "q1.jsonl"),
            "--out", lake["out"], "--probe", os.environ["Q1_PROBE"],
            "--scan-catalog", "postgresql://postgres@q1-pg:5432/lake", "--schema", lake["schema"],
            "--network", os.environ["Q1_NETWORK"], "--container-env-file", str(env_file),
            "--pg-port", "5432", "--s3-port", "9000", "--labels", ",".join(lake["labels"]), "--runs", str(RUNS)]
    path = runner.main(argv)
    return {"argv": argv, "path": path, "labels": lake["labels"]}


def test_the_log_holds_a_session(session):
    rows = lines(session["path"])
    kinds = [r["kind"] for r in rows]
    cells = 2 * len(session["labels"])
    assert kinds[0] == "session" and kinds[-1] == "end"
    assert kinds.count("plan") == cells
    runs = [r for r in rows if r["kind"] == "run"]
    assert sum(r["warmup"] for r in runs) == cells
    measured = [r for r in runs if not r["warmup"]]
    assert len(measured) == cells * RUNS and all(r["valid"] for r in measured)
    assert rows[0]["environment"]["image_digest"]


def test_measured_runs_follow_the_seeded_order(session):
    measured = [(r["case"], r["level"], r["rep"]) for r in lines(session["path"])
                if r["kind"] == "run" and not r["warmup"]]
    seed = lines(session["path"])[0]["seed"]
    assert measured == runner.matrix(session["labels"], RUNS, seed)


def test_every_line_carries_its_measures(session):
    for r in lines(session["path"]):
        if r["kind"] == "run":
            for key in ("t_total_ns", "pg_calls", "pg_rows", "pg_exec_ms", "pg_bytes", "s3_bytes", "row"):
                assert key in r, (key, r)
            if r["case"] == "A":
                assert r["pg_bytes"] == 0 and r["pg_calls"] == 0, r


def test_a_second_session_resumes(session):
    before = len([r for r in lines(session["path"]) if r["kind"] == "run" and not r["warmup"]])
    runner.main(session["argv"])
    rows = lines(session["path"])
    after = len([r for r in rows if r["kind"] == "run" and not r["warmup"]])
    assert after == before
    assert len({r["session"] for r in rows}) == 2


def test_the_log_analyzes(session, tmp_path):
    import analyze

    result = analyze.main(["--prereg", session["argv"][1], "--log", str(session["path"]),
                           "--results", str(tmp_path / "results")])
    # The counts are the stand-in's as they will be AWS's: H1 and H2 hold on them. Times here say nothing (H3).
    assert result["verdicts"]["H1"]["pass"] and result["verdicts"]["H2"]["pass"], result["verdicts"]
    assert result["incomplete"] == []
    print("\n" + (tmp_path / "results" / "q1.md").read_text(encoding="utf-8"))
