"""Q4's runner (Q1's): the measured session, as the pre-registration's [procedure] sets it.

    python runner.py --prereg preregistration.toml --log q4.jsonl --out s3://bucket/q4 \
        --probe postgresql://q4probe@host/db --scan-catalog postgresql://user@host/db \
        --container-env-file scan.env

It starts q1-scan in its container (one MetaLake session, opened once), records the environment and both cases'
physical plans, runs one warm-up per case and level, then the measured runs in the order the design seed shuffles,
each between two readings of the probes. Every run is one line of the log, kept raw; a run is checked as it ends
(validate.py), and an invalid or failed one is repeated once. The log is the only output: analysis reads it alone.

A log that already holds a measured run's valid line keeps it: a session that stops resumes where it was, and
appends its own lines after the earlier session's.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import queue
import random
import subprocess
import threading
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

import generate
import probes
import validate

IMAGE = "q4-harness"


class Scan:
    """q1-scan in its container, spoken to one JSON line at a time, each answer awaited at most `timeout` seconds."""

    def __init__(self, command: list[str], timeout: float):
        self.process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)
        self.lines: queue.Queue[str | None] = queue.Queue()
        self.timeout = timeout
        threading.Thread(target=self._read, daemon=True).start()
        ready = self._next(600)
        if json.loads(ready) != {"ready": True}:
            raise RuntimeError(f"q1-scan did not start: {ready}")

    def _read(self) -> None:
        for line in self.process.stdout:
            self.lines.put(line)
        self.lines.put(None)

    def _next(self, timeout: float) -> str:
        try:
            line = self.lines.get(timeout=timeout)
        except queue.Empty as e:
            raise TimeoutError(f"q1-scan answered nothing in {timeout:.0f} s") from e
        if line is None:
            raise RuntimeError("q1-scan ended")
        return line

    def ask(self, command: dict) -> dict:
        self.process.stdin.write(json.dumps(command) + "\n")
        self.process.stdin.flush()
        return json.loads(self._next(self.timeout))

    def close(self) -> None:
        try:
            self.process.stdin.write(json.dumps({"op": "quit"}) + "\n")
            self.process.stdin.flush()
            self.process.wait(timeout=30)
        except (OSError, subprocess.TimeoutExpired):
            self.process.kill()


class Log:
    """The session's raw lines, appended and flushed one by one."""

    def __init__(self, path: Path, session: str):
        self.path, self.session = path, session
        self.done = set()
        if path.exists():
            for line in path.read_text(encoding="utf-8").splitlines():
                row = json.loads(line)
                if row.get("kind") == "run" and not row.get("warmup") and row.get("valid"):
                    self.done.add((row["case"], row["level"], row["rep"]))

    def write(self, kind: str, **fields) -> dict:
        row = {"kind": kind, "session": self.session, "at": datetime.now(UTC).isoformat(timespec="milliseconds")}
        row |= fields
        with self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(row) + "\n")
        return row


def matrix(levels: list[str], runs: int, seed: int) -> list[tuple[str, str, int]]:
    """The measured runs, shuffled across case, level and repetition by the design seed: the same order every time."""
    cells = [(case, level, rep) for case in ("A", "B") for level in levels for rep in range(1, runs + 1)]
    random.Random(seed).shuffle(cells)
    return cells


def measured_run(scan: Scan, postgres: probes.PostgresProbe, network: probes.NetworkProbe, run: dict) -> dict:
    """One run between two readings of each probe."""
    pg_before, net_before = postgres.read(), network.read()
    try:
        answer = scan.ask({"op": "run"} | run)
    except TimeoutError as e:
        answer = {"error": str(e)}
    pg_after, net_after = postgres.read(), network.read()
    return answer | (pg_after - pg_before) | probes.network_delta(net_before, net_after)


def scan_command(args, name: str, query: str, levels: list[str]) -> list[str]:
    command = ["docker", "run", "-i", "--rm", "--name", name, "--cap-add", "NET_ADMIN"]
    if args.network:
        command += ["--network", args.network]
    if args.container_env_file:
        command += ["--env-file", args.container_env_file]
    command += ["-e", f"Q1_PG_PORT={args.pg_port}", "-e", f"Q1_S3_PORT={args.s3_port}"]
    if os.environ.get("PGPASSWORD"):
        command += ["-e", "PGPASSWORD"]
    command += [args.image, "scan", "--catalog", args.scan_catalog, "--out", args.out,
                "--levels", ",".join(levels), "--query", query]
    if args.schema:
        command += ["--schema", args.schema]
    return command


def main(argv: list[str] | None = None) -> Path:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--prereg", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True, help="the session's JSONL log, appended to")
    parser.add_argument("--out", required=True, help="the generator's --out")
    parser.add_argument("--probe", required=True, help="the probe's PostgreSQL, as role q4probe, from this host")
    parser.add_argument("--scan-catalog", required=True, help="the lake's PostgreSQL, as q1-scan's container reaches it")
    parser.add_argument("--schema", help="the catalog's PostgreSQL schema, when not metalake")
    parser.add_argument("--image", default=IMAGE)
    parser.add_argument("--network", help="the Docker network q1-scan's container joins")
    parser.add_argument("--container-env-file", help="the store's variables for q1-scan's container")
    parser.add_argument("--pg-port", type=int, default=5432)
    parser.add_argument("--s3-port", type=int, default=443)
    parser.add_argument("--labels", help="tests only: the generator's labels instead of the levels")
    parser.add_argument("--runs", type=int, help="tests only: fewer measured runs per case and level")
    args = parser.parse_args(argv)

    prereg_text = args.prereg.read_text(encoding="utf-8")
    prereg = generate.tomllib.loads(prereg_text)
    design, procedure = prereg["design"], prereg["procedure"]
    levels = args.labels.split(",") if args.labels else [f"{level}gb" for level in design["levels_gb"]]
    runs = args.runs or procedure["runs"]
    query = design["query"].replace("bench.t", "{table}")
    import seed as seeding

    manifests = {level: seeding.manifest(args.out, level) for level in levels}

    session = uuid.uuid4().hex[:12]
    log = Log(args.log, session)
    name = f"q1-scan-{session}"
    scan = Scan(scan_command(args, name, query, levels), timeout=procedure["run_timeout_minutes"] * 60)
    postgres, network = probes.PostgresProbe(args.probe), probes.NetworkProbe(name)
    try:
        log.write("session", preregistration_sha256=hashlib.sha256(prereg_text.encode()).hexdigest(),
                  levels=levels, runs=runs, seed=design["seed"],
                  environment=probes.environment(name, args.image, postgres),
                  manifests={level: {k: m[k] for k in ("bytes", "rows", "expected")} for level, m in manifests.items()},
                  seeding={level: seeding.seeding_report(args.out, level) for level in levels})
        for case in ("A", "B"):
            for level in levels:
                log.write("plan", case=case, level=level, plan=scan.ask({"op": "explain", "case": case,
                                                                          "level": level}).get("plan"))
        for case in ("A", "B"):
            for level in levels:
                for _ in range(procedure["warmup_runs"]):
                    row = measured_run(scan, postgres, network, {"case": case, "level": level})
                    valid, reason = validate.check(row, manifests[level])
                    log.write("run", warmup=True, case=case, level=level, rep=0, attempt=1, valid=valid,
                              reason=reason, **{k: v for k, v in row.items() if k not in ("case", "level")})
        for case, level, rep in matrix(levels, runs, design["seed"]):
            if (case, level, rep) in log.done:
                continue
            for attempt in (1, 2):  # an invalid or failed run is repeated once
                row = measured_run(scan, postgres, network, {"run": f"{case}-{level}-{rep}", "case": case,
                                                             "level": level})
                valid, reason = validate.check(row, manifests[level])
                log.write("run", warmup=False, case=case, level=level, rep=rep, attempt=attempt, valid=valid,
                          reason=reason, **{k: v for k, v in row.items() if k not in ("case", "level", "run")})
                if valid:
                    break
        log.write("end", measured=sum(1 for _ in matrix(levels, runs, design["seed"])))
    finally:
        scan.close()
        postgres.close()
    return args.log


if __name__ == "__main__":
    started = time.monotonic()
    path = main()
    print(json.dumps({"log": str(path), "seconds": round(time.monotonic() - started, 1)}))
