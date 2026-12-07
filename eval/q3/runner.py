"""Q3's runner: the measured session, as the pre-registration's [procedure] sets it.

    python runner.py --prereg preregistration.toml --log q3.jsonl --steps steps/ --warehouse s3://bucket/q3 \
        --catalog postgresql://metalake@host/db --probe postgresql://q3probe@host/db --role metalake --probe-role q3probe

Curve A's table is seeded once, in its own catalog schema, and every A sweep reads it. Each B or C sweep gets a fresh
schema, seeded and checked, which is dropped after it, followed by a CHECKPOINT. The nine sweeps run in the order the
design seed shuffles; a sweep is checked as it ends (validate.py), and one that does not count is repeated once on a
fresh schema. Each sweep's steps are q3-load's own lines, one file per attempt; the log says what ran and where.

A log that already holds a counted sweep keeps it: a session that stops resumes where it was.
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

CURVES = ("A", "B", "C")


class Log:
    """The session's lines, appended and flushed one by one."""

    def __init__(self, path: Path, session: str):
        self.path, self.session = path, session
        self.done: set[tuple[str, int]] = set()
        self.seeded_a = False
        if path.exists():
            for line in path.read_text(encoding="utf-8").splitlines():
                row = json.loads(line)
                if row.get("kind") == "sweep" and row.get("valid"):
                    self.done.add((row["curve"], row["sweep"]))
                if row.get("kind") == "seed" and row.get("curve") == "A" and row.get("ok"):
                    self.seeded_a = True

    def write(self, kind: str, **fields) -> dict:
        row = {"kind": kind, "session": self.session, "at": datetime.now(UTC).isoformat(timespec="milliseconds")}
        row |= fields
        with self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(row) + "\n")
        return row


def order(sweeps: int, seed: int) -> list[tuple[str, int]]:
    """The sweeps, shuffled across curve and repetition by the design seed: the same order every time."""
    cells = [(curve, i) for curve in CURVES for i in range(1, sweeps + 1)]
    random.Random(seed).shuffle(cells)
    return cells


class Catalog:
    """The catalog's PostgreSQL as MetaLake's role: schemas made, granted to the probe, dropped."""

    def __init__(self, url: str, warehouse: str, probe_role: str):
        self.url, self.warehouse, self.probe_role = url, warehouse, probe_role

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
        with psycopg.connect(self.url, autocommit=True) as c:
            # The probe counts the catalog's files at a step's edges.
            c.execute(f'grant usage on schema "{schema}" to "{self.probe_role}"')
            c.execute(f'grant select on "{schema}".data_file to "{self.probe_role}"')

    def drop(self, schema: str) -> str | None:
        """The schema dropped, then a CHECKPOINT; what failed, if anything did."""
        with psycopg.connect(self.url, autocommit=True) as c:
            c.execute(f'drop schema "{schema}" cascade')
            try:
                c.execute("checkpoint")
            except psycopg.Error as e:
                return f"checkpoint: {e}".strip()
        return None


def q3_load(binary: str, *args: str, timeout: float | None = None) -> tuple[dict, str]:
    """q3-load's answer, its last line of stdout, and its stderr."""
    done = subprocess.run([binary, *args], capture_output=True, text=True, timeout=timeout)
    lines = [l for l in done.stdout.splitlines() if l.strip().startswith("{")]
    answer = json.loads(lines[-1]) if lines else {"error": f"exit {done.returncode}, no answer"}
    if done.returncode != 0 and "error" not in answer and answer.get("ok") is not False:
        answer["error"] = f"exit {done.returncode}"
    return answer, done.stderr


def seed(args, log: Log, catalog: Catalog, curve: str, schema: str) -> dict:
    catalog.init(schema)
    answer, _ = q3_load(args.binary, "seed", "--curve", curve, "--catalog", args.catalog_reach, "--schema", schema)
    row = log.write("seed", curve=curve, schema=schema, ok=answer.get("ok") is True, answer=answer)
    if not row["ok"]:
        raise SystemExit(f"seeding {curve} in {schema} failed: {json.dumps(answer)[:2000]}")
    return row


def sweep(args, log: Log, curve: str, i: int, attempt: int, schema: str, steps_dir: Path) -> dict:
    out = steps_dir / f"{curve}{i}-{attempt}.jsonl"
    command = ["sweep", "--curve", curve, "--sweep", str(i), "--catalog", args.catalog_reach, "--schema", schema,
               "--probe", args.probe, "--role", args.role, "--out", str(out),
               "--connections", str(args.connections), *args.load_args]
    started = datetime.now(UTC).isoformat(timespec="milliseconds")
    answer, stderr = q3_load(args.binary, *command, timeout=args.timeout)
    lines = [json.loads(l) for l in out.read_text(encoding="utf-8").splitlines()] if out.exists() else []
    valid, why = validate.sweep(lines, args.connections)
    if "error" in answer:
        valid, why = False, answer["error"]
    steps = [l for l in lines if l.get("event") == "step"]
    top = validate.ceiling(steps)
    return log.write("sweep", curve=curve, sweep=i, attempt=attempt, schema=schema, steps_file=out.name,
                     started=started, valid=valid, why=why, steps=len(steps),
                     ceiling_rate=steps[top]["rate"] if top is not None else None,
                     answer=answer, stderr_tail=stderr[-2000:])


def main(argv: list[str] | None = None) -> Path:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--prereg", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True, help="the session's JSONL log, appended to")
    parser.add_argument("--steps", type=Path, required=True, help="where each sweep's steps are written")
    parser.add_argument("--warehouse", required=True, help="the catalog's warehouse, for metalake.init")
    parser.add_argument("--catalog", required=True, help="the catalog's PostgreSQL as MetaLake's role, from here")
    parser.add_argument("--catalog-reach", help="the same, as q3-load reaches it, when it differs")
    parser.add_argument("--probe", required=True, help="the probe's PostgreSQL, as its own role")
    parser.add_argument("--role", required=True, help="MetaLake's role, whose backends and statements are probed")
    parser.add_argument("--probe-role", required=True, help="the probe's role, granted each schema it reads")
    parser.add_argument("--binary", default="q3-load")
    parser.add_argument("--connections", type=int, help="tests only: a smaller pool than the design's")
    parser.add_argument("--sweeps", type=int, help="tests only: fewer sweeps per curve")
    parser.add_argument("--load-arg", dest="load_args", action="append", default=[],
                        help="tests only: an argument passed to every sweep, such as --measure-s=5")
    parser.add_argument("--timeout", type=float, help="seconds a sweep may take; the design's when not given")
    args = parser.parse_args(argv)
    args.load_args = [part for a in args.load_args for part in a.split("=", 1)]
    args.catalog_reach = args.catalog_reach or args.catalog
    args.log, args.steps = args.log.resolve(), args.steps.resolve()

    prereg = tomllib.loads(args.prereg.read_text(encoding="utf-8"))
    design, procedure = prereg["design"], prereg["procedure"]
    args.connections = args.connections or design["connections"]
    args.timeout = args.timeout or procedure["run_timeout_minutes"] * 60
    sweeps = args.sweeps or design["load"]["sweeps"]
    args.steps.mkdir(parents=True, exist_ok=True)

    session = uuid.uuid4().hex[:8]
    log = Log(args.log, session)
    log.write("session", prereg=prereg["meta"], sweeps=sweeps, connections=args.connections,
              load_args=args.load_args)
    catalog = Catalog(args.catalog, args.warehouse, args.probe_role)
    schema_a = f"q3_a_{session}" if not log.seeded_a else None
    if schema_a:
        seed(args, log, catalog, "A", schema_a)
    else:
        schema_a = next(json.loads(l)["schema"] for l in args.log.read_text(encoding="utf-8").splitlines()
                        if json.loads(l).get("kind") == "seed" and json.loads(l).get("curve") == "A"
                        and json.loads(l).get("ok"))

    for curve, i in order(sweeps, design["seed"]):
        if (curve, i) in log.done:
            continue
        for attempt in (1, 2):
            if curve == "A":
                row = sweep(args, log, curve, i, attempt, schema_a, args.steps)
            else:
                schema = f"q3_{curve.lower()}{i}_{attempt}_{session}"
                seed(args, log, catalog, "BC", schema)
                row = sweep(args, log, curve, i, attempt, schema, args.steps)
                failed = catalog.drop(schema)
                log.write("dropped", schema=schema, error=failed)
            print(f"{curve}{i} attempt {attempt}: {'counts' if row['valid'] else 'does not count: ' + str(row['why'])}"
                  f", ceiling {row['ceiling_rate']}", flush=True)
            if row["valid"]:
                break
    log.write("end")
    return args.log


if __name__ == "__main__":
    main()
