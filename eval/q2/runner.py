"""Q2's runner: the measured session, as the pre-registration's [procedure] and [design.timing] set it.

    python runner.py --prereg preregistration.toml --log q2.jsonl --out s3://bucket/q2 \
        --probe postgresql://q2probe@host/db --role metalake --catalog postgresql://metalake@host/db \
        --image q2-harness --container-env-file run.env

Every run is a new process, so the client starts cold: q2-plan in a container of its own, which counts its bytes on
the catalog's and the store's ports (plan-entry.sh), between two readings of the PostgreSQL probe. The session runs
one warm-up per case, size and query, then the measured runs in the order the design seed shuffles; a run is checked
as it ends (validate.py), and an invalid or failed one is repeated once. Every run is one line of the log, kept raw:
analysis reads the log alone.

A log that already holds a measured run's valid line keeps it: a session that stops resumes where it was.

Without --image the runs are q2-plan itself (--binary), with no byte counters: for trying the runner where Docker
cannot count, never for a measured session.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import subprocess
import time
import tomllib
import uuid
from datetime import UTC, datetime
from pathlib import Path

import probes
import validate

CASES = ("D", "M")


class Log:
    """The session's raw lines, appended and flushed one by one."""

    def __init__(self, path: Path, session: str):
        self.path, self.session = path, session
        self.done = set()
        if path.exists():
            for line in path.read_text(encoding="utf-8").splitlines():
                row = json.loads(line)
                if row.get("kind") == "run" and not row.get("warmup") and row.get("valid"):
                    self.done.add((row["case"], row["size"], row["query"], row["rep"]))

    def write(self, kind: str, **fields) -> dict:
        row = {"kind": kind, "session": self.session, "at": datetime.now(UTC).isoformat(timespec="milliseconds")}
        row |= fields
        with self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(row) + "\n")
        return row


def matrix(sizes: list[int], queries: list[str], runs: int, seed: int) -> list[tuple[str, int, str, int]]:
    """The measured runs, shuffled across case, size, query and repetition by the design seed: the same order every
    time."""
    cells = [(case, size, query, rep) for case in CASES for size in sizes for query in queries
             for rep in range(1, runs + 1)]
    random.Random(seed).shuffle(cells)
    return cells


def command(args, name: str, case: str, size: int, query: str) -> list[str]:
    """q2-plan for one run: in its container, or, without an image, the binary itself."""
    plan = ["run", "--case", case, "--size", str(size), "--query", query, "--out", args.out,
            "--catalog", args.catalog]
    if args.schema:
        plan += ["--schema", args.schema]
    if not args.image:
        return [args.binary, *plan]
    run = ["docker", "run", "--rm", "--name", name, "--cap-add", "NET_ADMIN"]
    if args.network:
        run += ["--network", args.network]
    if args.container_env_file:
        run += ["--env-file", args.container_env_file]
    run += ["-e", f"Q2_PG_PORT={args.pg_port}", "-e", f"Q2_S3_PORT={args.s3_port}"]
    if os.environ.get("PGPASSWORD"):
        run += ["-e", "PGPASSWORD"]
    return [*run, args.image, *plan]


def parse(stdout: str) -> tuple[dict, dict | None]:
    """q2-plan's answer, and the counters its container printed after it, if any."""
    answer, counted = {"error": "q2-plan printed no answer"}, None
    for line in stdout.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        value = json.loads(line)
        if "counters" in value and len(value) == 1:
            counted = value["counters"]
        else:
            answer = value
    return answer, counted


def one_run(args, postgres: probes.PostgresProbe, name: str, case: str, size: int, query: str,
            timeout: float) -> dict:
    """One run between two readings of the probe: q2-plan's answer, the probe's difference, the container's bytes."""
    before = postgres.read()
    started = time.monotonic()
    try:
        done = subprocess.run(command(args, name, case, size, query), capture_output=True, text=True,
                              timeout=timeout)
        answer, counted = parse(done.stdout)
        if done.returncode != 0 and "error" not in answer:
            answer["error"] = f"exit {done.returncode}: {done.stderr.strip()[-500:]}"
    except subprocess.TimeoutExpired:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)
        answer, counted = {"error": f"no answer in {timeout:.0f} s"}, None
    wall_ms = round((time.monotonic() - started) * 1e3, 3)
    after = postgres.read()
    row = answer | (after - before) | {"wall_ms": wall_ms}
    if counted is not None:
        row |= probes.counters(counted)
    elif args.image and "error" not in row:
        row["error"] = "the run's container printed no counters"
    return row


def main(argv: list[str] | None = None) -> Path:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--prereg", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True, help="the session's JSONL log, appended to")
    parser.add_argument("--out", required=True, help="the seeding's --out: s3://bucket/q2")
    parser.add_argument("--probe", required=True, help="the probe's PostgreSQL, as its own role, from this host")
    parser.add_argument("--role", required=True, help="MetaLake's role, whose statements the probe counts")
    parser.add_argument("--catalog", required=True, help="the lake's PostgreSQL, as a run reaches it")
    parser.add_argument("--schema", help="the catalog's PostgreSQL schema, when not metalake")
    parser.add_argument("--image", help="the harness image; without it, --binary runs uncounted")
    parser.add_argument("--binary", default="q2-plan", help="q2-plan, when there is no image")
    parser.add_argument("--network", help="the Docker network a run's container joins")
    parser.add_argument("--container-env-file", help="the store's variables for a run's container")
    parser.add_argument("--pg-port", type=int, default=5432)
    parser.add_argument("--s3-port", type=int, default=443)
    parser.add_argument("--sizes", help="tests only: these sizes instead of the design's")
    parser.add_argument("--runs", type=int, help="tests only: fewer measured runs per cell")
    args = parser.parse_args(argv)

    prereg_text = args.prereg.read_text(encoding="utf-8")
    prereg = tomllib.loads(prereg_text)
    design, procedure = prereg["design"], prereg["procedure"]
    sizes = [int(s) for s in args.sizes.split(",")] if args.sizes else design["sizes"]
    queries = [q["id"] for q in design["query"]]
    runs = args.runs or procedure["runs"]
    timeout = procedure["run_timeout_minutes"] * 60
    cells = matrix(sizes, queries, runs, design["seed"])

    session = uuid.uuid4().hex[:12]
    log = Log(args.log, session)
    postgres = probes.PostgresProbe(args.probe, args.role)
    counter = iter(range(1, 10**9))

    def run_line(warmup: bool, case: str, size: int, query: str, rep: int, attempt: int) -> bool:
        name = f"q2-run-{session}-{next(counter)}"
        row = one_run(args, postgres, name, case, size, query, timeout)
        valid, reason = validate.check(row)
        fields = {k: v for k, v in row.items() if k not in ("case", "size", "query")}
        log.write("run", warmup=warmup, case=case, size=size, query=query, rep=rep, attempt=attempt, valid=valid,
                  reason=reason, control=validate.control(row | {"case": case}), **fields)
        return valid

    try:
        log.write("session", preregistration_sha256=hashlib.sha256(prereg_text.encode()).hexdigest(),
                  sizes=sizes, queries=queries, runs=runs, seed=design["seed"], counted=bool(args.image),
                  environment=probes.environment(args.image, postgres))
        for case in CASES:
            for size in sizes:
                for query in queries:
                    for _ in range(procedure["warmup_runs"]):
                        run_line(True, case, size, query, 0, 1)
        for case, size, query, rep in cells:
            if (case, size, query, rep) in log.done:
                continue
            for attempt in (1, 2):  # an invalid or failed run is repeated once
                if run_line(False, case, size, query, rep, attempt):
                    break
        log.write("end", measured=len(cells))
    finally:
        postgres.close()
    return args.log


if __name__ == "__main__":
    started = time.monotonic()
    path = main()
    print(json.dumps({"log": str(path), "seconds": round(time.monotonic() - started, 1)}))
