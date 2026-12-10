"""The probes on the harness image, end to end on the local stand-in (local-up.sh): q1-scan in its own container,
the probes outside it. The control the design carries is checked first: the baseline talks to no PostgreSQL, so its
runs must show 0 statements and 0 bytes on the catalog's port.

Skipped unless the stand-in is up and the image q4-harness is built (docker build -t q4-harness eval/q1).
"""

from __future__ import annotations

import json
import os
import subprocess
import uuid

import pytest

import probes
from test_local import QUERY

IMAGE = "q4-harness"


def image_built() -> bool:
    return subprocess.run(["docker", "image", "inspect", IMAGE], capture_output=True).returncode == 0


pytestmark = pytest.mark.skipif(
    not os.environ.get("Q1_PROBE") or not image_built(), reason="no local stand-in (local-up.sh) or no q4-harness"
)


@pytest.fixture(scope="module")
def harness(lake):
    """q1-scan in its container on q1net, reaching the stand-in by its names, as on AWS it reaches RDS and S3."""
    name = f"q1-scan-{uuid.uuid4().hex[:6]}"
    env = {
        "PGPASSWORD": os.environ["PGPASSWORD"],
        "AWS_ENDPOINT_URL": "http://q1-minio:9000", "AWS_ENDPOINT": "http://q1-minio:9000", "AWS_ALLOW_HTTP": "true",
        "AWS_ACCESS_KEY_ID": os.environ["AWS_ACCESS_KEY_ID"], "AWS_SECRET_ACCESS_KEY": os.environ["AWS_SECRET_ACCESS_KEY"],
        "AWS_REGION": os.environ["AWS_REGION"], "Q1_PG_PORT": "5432", "Q1_S3_PORT": "9000",
    }
    command = ["docker", "run", "-i", "--rm", "--name", name, "--network", os.environ["Q1_NETWORK"],
               "--cap-add", "NET_ADMIN"]
    for key, value in env.items():
        command += ["-e", f"{key}={value}"]
    command += [IMAGE, "scan", "--catalog", "postgresql://postgres@q1-pg:5432/lake", "--schema", lake["schema"],
                "--out", lake["out"], "--levels", ",".join(lake["labels"]), "--query", QUERY]
    process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)
    assert json.loads(process.stdout.readline()) == {"ready": True}

    def ask(command: dict) -> dict:
        process.stdin.write(json.dumps(command) + "\n")
        process.stdin.flush()
        return json.loads(process.stdout.readline())

    postgres = probes.PostgresProbe(os.environ["Q1_PROBE"])
    yield {"ask": ask, "postgres": postgres, "network": probes.NetworkProbe(name), "container": name}
    postgres.close()
    process.stdin.write(json.dumps({"op": "quit"}) + "\n")
    process.stdin.flush()
    process.wait(timeout=30)


def measured(harness, case: str, level: str) -> dict:
    """One run between two readings of each probe: the line the runner will write."""
    pg_before, net_before = harness["postgres"].read(), harness["network"].read()
    answer = harness["ask"]({"op": "run", "run": f"{case}-{level}", "case": case, "level": level})
    pg_after, net_after = harness["postgres"].read(), harness["network"].read()
    assert "error" not in answer, answer
    return answer | (pg_after - pg_before) | probes.network_delta(net_before, net_after)


def test_the_baseline_talks_to_no_postgres(harness, lake):
    for label in lake["labels"]:
        measured(harness, "A", label)  # warm-up
        run = measured(harness, "A", label)
        assert run["pg_calls"] == 0 and run["pg_bytes"] == 0, run


def test_metalake_asks_postgres_and_reads_the_store(harness, lake):
    for (level, manifest), label in zip(lake["manifests"].items(), lake["labels"]):
        measured(harness, "B", label)  # warm-up
        run = measured(harness, "B", label)
        print(f"\nB {label}: " + json.dumps({k: run[k] for k in run if k.startswith(("pg_", "s3_", "t_"))}))
        assert run["pg_calls"] > 0 and 0 < run["pg_bytes"] <= 4 << 20, run
        assert manifest["bytes"] <= run["s3_in"] <= 1.5 * manifest["bytes"], run


def test_store_bytes_follow_the_data(harness, lake):
    for (level, manifest), label in zip(lake["manifests"].items(), lake["labels"]):
        run = measured(harness, "A", label)
        print(f"\nA {label}: " + json.dumps({k: run[k] for k in run if k.startswith(("pg_", "s3_", "t_"))}))
        assert manifest["bytes"] * 0.9 <= run["s3_in"] <= 1.5 * manifest["bytes"], run


def test_environment_is_recorded(harness):
    env = probes.environment(harness["container"], IMAGE, harness["postgres"])
    assert env["image_digest"] and env["kernel"] and env["postgres"]["track_commit_timestamp"] == "on"
    print("\n" + json.dumps(env, indent=1))
