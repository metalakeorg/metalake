"""Generation, the load phase and q1-scan end to end, on the local stand-in for AWS (local-up.sh): PostgreSQL 17 and MinIO.

Skipped unless Q1_CATALOG names the stand-in's catalog and q1-scan is built (cargo build --release in scan/).
"""

from __future__ import annotations

import json
import math
import os
import subprocess
from pathlib import Path

import pytest

import generate
import seed

HERE = Path(__file__).parent
PREREG = HERE / "preregistration.toml"
BINARY = HERE / "scan" / "target" / "release" / ("q1-scan.exe" if os.name == "nt" else "q1-scan")
QUERY = generate.tomllib.loads(PREREG.read_text(encoding="utf-8"))["design"]["query"].replace("bench.t", "{table}")

pytestmark = pytest.mark.skipif(
    not os.environ.get("Q1_CATALOG") or not BINARY.exists(), reason="no local stand-in (local-up.sh) or no q1-scan"
)


@pytest.fixture(scope="module")
def scan(lake):
    process = subprocess.Popen(
        [str(BINARY), "--catalog", lake["catalog"], "--schema", lake["schema"], "--out", lake["out"],
         "--levels", ",".join(lake["labels"]), "--query", QUERY],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1,
    )
    assert json.loads(process.stdout.readline()) == {"ready": True}

    def ask(command: dict) -> dict:
        process.stdin.write(json.dumps(command) + "\n")
        process.stdin.flush()
        return json.loads(process.stdout.readline())

    yield ask
    process.stdin.write(json.dumps({"op": "quit"}) + "\n")
    process.stdin.flush()
    process.wait(timeout=30)


def test_load_as_registered(lake):
    for report in lake["loaded"].values():
        assert report["ok"] and report["files"] == 200 and report["footers"] == 200 and report["inline_files"] == 0
    assert seed.across(lake["out"], lake["labels"])["ok"]


@pytest.mark.parametrize("case", ["A", "B"])
def test_both_cases_return_the_generated_sums(scan, lake, case):
    for (level, manifest), label in zip(lake["manifests"].items(), lake["labels"]):
        answer = scan({"op": "run", "run": f"{case}-{level}", "case": case, "level": label})
        assert "error" not in answer, answer
        sum_id, sum_x, sum_y, sum_length = answer["row"]
        expected = manifest["expected"]
        assert (sum_id, sum_y, sum_length) == (expected["sum_id"], expected["sum_y"], expected["sum_length_s"])
        assert math.isclose(sum_x, expected["sum_x"], rel_tol=1e-9)
        assert answer["t_total_ns"] > 0


def test_plans_print(scan, lake):
    for case in ("A", "B"):
        answer = scan({"op": "explain", "case": case, "level": lake["labels"][0]})
        assert "error" not in answer, answer
        print(f"\n--- {case}\n{answer['plan']}")


def test_versions_are_metalake_0_9_0s():
    tree = subprocess.run(
        ["cargo", "tree", "--locked", "-e", "normal", "--prefix", "none"],
        cwd=HERE / "scan", capture_output=True, text=True, check=True,
    ).stdout
    for crate in ("datafusion v55.2.0", "object_store v0.13.2", "parquet v59.3.2"):
        assert crate in tree, crate
