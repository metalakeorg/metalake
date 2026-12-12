"""Q5's runner: the measured session, as the pre-registration's [procedure] sets it.

    python runner.py --prereg preregistration.toml --log q5.jsonl --commits commits/ --warehouse s3://bucket/q5 \
        --catalog postgresql://metalake@host/db --probe postgresql://q5probe@host/db \
        --polaris-uri http://service:8181/api/catalog --polaris-warehouse q5 --counters http://service:9100/

Each block is one system at one level: k fresh tables seeded and checked empty, the design's warm-up and measured
commits one after another, then every table read back against the acknowledged commits (H1). MetaLake's tables live in
a catalog schema of their own, dropped after the block and followed by a CHECKPOINT; Polaris's in a namespace of their
own. The blocks run in the order the design seed shuffles; a block that does not count (validate.py) is repeated once
on fresh tables. Each block's commits are the client's own lines, one file per attempt; the log says what ran.

The clients run in the harness image, each in a network namespace of its own (commit-entry.sh), unless --direct runs
them as plain processes (tests). The Polaris credential comes from Q5_POLARIS_CREDENTIAL, the passwords from PGPASSWORD
and Q5_PROBE_PASSWORD. A log that already holds a counted block keeps it: a session that stops resumes where it was.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import subprocess
import tempfile
import tomllib
import uuid
from datetime import UTC, datetime
from pathlib import Path

import psycopg

import validate

SYSTEMS = ("M", "P")
IMAGE = "q5-harness"
JAR = "/opt/q5/q5-commit-p.jar"


class Log:
    """The session's lines, appended and flushed one by one."""

    def __init__(self, path: Path, session: str):
        self.path, self.session = path, session
        self.done: set[tuple[str, int]] = set()
        if path.exists():
            for line in path.read_text(encoding="utf-8").splitlines():
                row = json.loads(line)
                if row.get("kind") == "block" and row.get("valid"):
                    self.done.add((row["system"], row["k"]))

    def write(self, kind: str, **fields) -> dict:
        row = {"kind": kind, "session": self.session, "at": datetime.now(UTC).isoformat(timespec="milliseconds")}
        row |= fields
        with self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(row) + "\n")
        return row


def order(levels: list[int], seed: int, systems: tuple[str, ...] = SYSTEMS) -> list[tuple[str, int]]:
    """The blocks, shuffled across system and level by the design seed: the same order every time."""
    cells = [(system, k) for system in systems for k in levels]
    random.Random(seed).shuffle(cells)
    return cells


class Catalog:
    """MetaLake's catalog as its role: a schema per block, made and dropped."""

    def __init__(self, url: str, warehouse: str):
        self.url, self.warehouse = url, warehouse

    def init(self, schema: str) -> None:
        import metalake

        # init writes the lake's metalake.toml where it runs, and refuses one already there: each in a folder of its own.
        here = os.getcwd()
        with tempfile.TemporaryDirectory() as scratch:
            os.chdir(scratch)
            try:
                metalake.init(self.url, self.warehouse, schema=schema).close()
            finally:
                os.chdir(here)

    def drop(self, schema: str) -> str | None:
        """The schema dropped, then a CHECKPOINT; what failed, if anything did."""
        with psycopg.connect(self.url, autocommit=True) as c:
            c.execute(f'drop schema "{schema}" cascade')
            try:
                c.execute("checkpoint")
            except psycopg.Error as e:
                return f"checkpoint: {e}".strip()
        return None


class Clients:
    """How a client's command runs: in the harness image, in a namespace of its own, or as a plain process."""

    def __init__(self, args):
        self.args = args

    def command(self, system: str, *rest: str) -> list[str]:
        a = self.args
        program = ["q5-commit-m"] if system == "M" else ["java", "-jar", a.jar]
        if a.direct:
            return [*(a.m_binary.split() if system == "M" else program), *rest]
        docker = ["docker", "run", "--rm", "--cap-add", "NET_ADMIN", "-v", f"{a.commits_host}:{a.commits_reach}",
                  "-e", f"Q5_PG_PORT={a.pg_port}", "-e", f"Q5_S3_PORT={a.s3_port}"]
        if a.network:
            docker += ["--network", a.network]
        if a.container_env_file:
            docker += ["--env-file", a.container_env_file]
        for name in ("PGPASSWORD", "Q5_PROBE_PASSWORD", "AWS_REGION", "Q5_S3_ENDPOINT", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
            if os.environ.get(name):
                docker += ["-e", name]
        return [*docker, a.image, "commit-entry.sh", *program, *rest]

    def ask(self, system: str, *rest: str, timeout: float | None = None) -> tuple[dict, str]:
        """The client's answer, its last line of stdout, and its stderr."""
        try:
            done = subprocess.run(self.command(system, *rest), capture_output=True, text=True, timeout=timeout)
        except subprocess.TimeoutExpired as e:
            return {"error": f"timed out after {e.timeout} s"}, (e.stderr or b"").decode(errors="replace")[-2000:]
        lines = [l for l in done.stdout.splitlines() if l.strip().startswith("{")]
        answer = json.loads(lines[-1]) if lines else {"error": f"exit {done.returncode}, no answer"}
        if done.returncode != 0 and "error" not in answer and answer.get("ok") is not False:
            answer["error"] = f"exit {done.returncode}"
        return answer, done.stderr


def where(args, system: str, k: int, attempt: int, session: str) -> list[str]:
    """The block's tables: a catalog schema for M, a Polaris namespace for P."""
    name = f"q5_{system.lower()}{k}_{attempt}_{session}"
    if system == "M":
        return ["--catalog", args.catalog_reach, "--schema", name]
    return ["--uri", args.polaris_uri, "--warehouse", args.polaris_warehouse,
            "--credential", os.environ.get("Q5_POLARIS_CREDENTIAL", ""), "--namespace", name]


def block(args, log: Log, clients: Clients, catalog: Catalog, system: str, k: int, attempt: int, session: str,
          warmup: int, measured: int) -> dict:
    tables = where(args, system, k, attempt, session)
    name = tables[tables.index("--schema" if system == "M" else "--namespace") + 1]
    if system == "M":
        catalog.init(name)
    seeded, _ = clients.ask(system, "seed", *tables, "--k", str(k), timeout=args.timeout)
    log.write("seed", system=system, k=k, attempt=attempt, tables=name, ok=seeded.get("ok") is True, answer=seeded)
    file = f"{system}{k}-{attempt}.jsonl"
    out_reach = f"{args.commits_reach}/{file}"
    run = ["run", *tables, "--k", str(k), "--warmup", str(warmup), "--commits", str(measured), "--out", out_reach]
    if args.probe:
        run += ["--probe", args.probe_reach if system == "M" else args.probe_jdbc,
                "--role", args.role_m if system == "M" else args.role_p]
        if system == "P":
            run += ["--probe-password-env", "Q5_PROBE_PASSWORD"]
    if system == "M" and not args.direct:
        run += ["--count-network"]
    if system == "P" and args.counters:
        run += ["--counters", args.counters]
    if system == "P":
        run += ["--stage-threads", str(args.stage_threads)]
    started = datetime.now(UTC).isoformat(timespec="milliseconds")
    answer, stderr = ({"error": "seeding failed"}, "") if not seeded.get("ok") else clients.ask(
        system, *run, timeout=args.timeout)
    path = args.commits / file
    lines = [json.loads(l) for l in path.read_text(encoding="utf-8").splitlines()] if path.exists() else []
    valid, why = validate.block(lines, warmup, measured)
    if "error" in answer:
        valid, why = False, answer["error"]
    acknowledged = validate.acknowledged(lines)
    checked, _ = clients.ask(system, "check", *tables, "--k", str(k), "--expected", str(acknowledged),
                             timeout=args.timeout) if seeded.get("ok") else ({"error": "seeding failed"}, "")
    row = log.write("block", system=system, k=k, attempt=attempt, tables=name, commits_file=file, started=started,
                    valid=valid, why=why, acknowledged=acknowledged, visible=checked, answer=answer,
                    stderr_tail=stderr[-2000:])
    if system == "M":
        log.write("dropped", schema=name, error=catalog.drop(name))
    return row


def main(argv: list[str] | None = None) -> Path:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--prereg", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True, help="the session's JSONL log, appended to")
    parser.add_argument("--commits", type=Path, required=True, help="where each block's commit lines are written")
    parser.add_argument("--commits-reach", help="the same directory, as the clients' containers see it")
    parser.add_argument("--commits-host", help="the same directory on the Docker host, when the runner runs in a container")
    parser.add_argument("--warehouse", required=True, help="MetaLake's warehouse, for metalake.init")
    parser.add_argument("--catalog", required=True, help="MetaLake's PostgreSQL as its role, from here")
    parser.add_argument("--catalog-reach", help="the same, as the clients reach it, when it differs")
    parser.add_argument("--probe", help="the probe's PostgreSQL as its role, as M's client reaches it")
    parser.add_argument("--probe-jdbc", help="the same as a JDBC URL, for P's client")
    parser.add_argument("--role-m", default="metalake", help="MetaLake's role, whose statements are probed")
    parser.add_argument("--role-p", default="polaris", help="Polaris's role, whose statements are probed")
    parser.add_argument("--polaris-uri", required=True, help="Polaris's Iceberg REST endpoint, as P's client reaches it")
    parser.add_argument("--polaris-warehouse", required=True, help="the Polaris catalog the tables live in")
    parser.add_argument("--counters", help="the counters sidecar beside Polaris, as P's client reaches it")
    parser.add_argument("--image", default=IMAGE)
    parser.add_argument("--network", help="the Docker network the clients' containers join")
    parser.add_argument("--container-env-file", help="the store's variables for the clients' containers")
    parser.add_argument("--pg-port", type=int, default=5432)
    parser.add_argument("--s3-port", type=int, default=443)
    parser.add_argument("--jar", default=JAR)
    parser.add_argument("--direct", action="store_true", help="tests only: the clients as plain processes")
    parser.add_argument("--m-binary", default="q5-commit-m", help="tests only: M's client when --direct")
    parser.add_argument("--levels", help="tests only: levels instead of the design's, comma-separated")
    parser.add_argument("--systems", help="tests only: M, P or M,P")
    parser.add_argument("--warmup", type=int, help="tests only: fewer warm-up commits")
    parser.add_argument("--measured", type=int, help="tests only: fewer measured commits")
    parser.add_argument("--timeout", type=float, help="seconds a block's command may take; the design's when not given")
    args = parser.parse_args(argv)
    args.log, args.commits = args.log.resolve(), args.commits.resolve()
    args.commits_reach = args.commits_reach or ("/commits" if not args.direct else str(args.commits))
    args.commits_host = args.commits_host or str(args.commits)
    args.catalog_reach = args.catalog_reach or args.catalog
    args.probe_reach = args.probe
    args.probe_jdbc = args.probe_jdbc or args.probe

    prereg = tomllib.loads(args.prereg.read_text(encoding="utf-8"))
    design, procedure = prereg["design"], prereg["procedure"]
    levels = [int(x) for x in args.levels.split(",")] if args.levels else design["levels"]
    systems = tuple(args.systems.split(",")) if args.systems else SYSTEMS
    warmup = procedure["warmup_commits"] if args.warmup is None else args.warmup
    measured = procedure["commits"] if args.measured is None else args.measured
    args.timeout = args.timeout or procedure["run_timeout_minutes"] * 60
    args.stage_threads = next(c["stage_threads"] for c in design["case"] if c["id"] == "P")
    args.commits.mkdir(parents=True, exist_ok=True)

    session = uuid.uuid4().hex[:8]
    log = Log(args.log, session)
    log.write("session", prereg=prereg["meta"], levels=levels, systems=list(systems), warmup=warmup,
              measured=measured, direct=args.direct)
    catalog, clients = Catalog(args.catalog, args.warehouse), Clients(args)
    for system, k in order(levels, design["seed"], systems):
        if (system, k) in log.done:
            continue
        for attempt in (1, 2):
            row = block(args, log, clients, catalog, system, k, attempt, session, warmup, measured)
            print(f"{system} k={k} attempt {attempt}: "
                  f"{'counts' if row['valid'] else 'does not count: ' + str(row['why'])}", flush=True)
            if row["valid"]:
                break
    log.write("end")
    return args.log


if __name__ == "__main__":
    main()
