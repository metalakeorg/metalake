"""Q6's runner: the measured session, as the pre-registration's [procedure] sets it.

    python runner.py --prereg preregistration.toml --log q6.jsonl --out s3://bucket/q6 \
        --catalog postgresql://metalake@host/lake --probe postgresql://q6probe@host/lake

First every table is seeded: its live objects in S3 (q6-tool objects), its metadata over them (q6-tool table, q6-spark
table), and both read back as the same set of names. Then the blocks, one system, size and layout each, in the order the
design seed shuffles. A block is one client process, its Spark or its lake open; a run uploads 1,000 orphans, waits for them
to be older than the cut-off, has the client clean, and audits S3 without asking the system. A run that fails is repeated
once. A live file deleted stops the session there.

The clients run in the harness image, each in a network namespace of its own (client-entry.sh). The passwords come from
PGPASSWORD and Q6_PROBE_PASSWORD. A log that already holds a seeded table or a finished block keeps it: a session that stops
resumes where it was.
"""

from __future__ import annotations

import argparse
import itertools
import json
import os
import queue
import random
import subprocess
import threading
import time
import tomllib
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

SYSTEMS = ("M", "D", "I")
PASSED = ("PGPASSWORD", "Q6_PROBE_PASSWORD", "Q6_ICEBERG_JDBC", "Q6_ICEBERG_USER", "Q6_S3_ENDPOINT", "Q6_S3_PORT", "Q6_HEAP",
          "Q6_SHUFFLE_PARTITIONS", "Q6_LISTING_TASKS", "AWS_REGION", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_ENDPOINT", "AWS_ALLOW_HTTP",
          "AWS_VIRTUAL_HOSTED_STYLE_REQUEST")


class LiveFileDeleted(Exception):
    """A cleanup deleted a file its table holds: the session stops, and the prefix stays as it is."""


@dataclass(frozen=True)
class Cell:
    system: str
    layout: str
    files: int

    def args(self, seed: int, out: str) -> list[str]:
        return ["--system", self.system, "--layout", self.layout, "--files", str(self.files), "--seed", str(seed), "--out", out]

    def fields(self) -> dict:
        return {"system": self.system, "layout": self.layout, "files": self.files}


def cells(design: dict, systems=SYSTEMS, layouts=None, sizes=None) -> list[Cell]:
    return [Cell(system, layout["id"], files) for layout in design["layout"] for files in layout["sizes"] for system in systems
            if (layouts is None or layout["id"] in layouts) and (sizes is None or files in sizes)]


def order(all_cells: list[Cell], seed: int) -> list[Cell]:
    """The blocks, shuffled by the design seed: the same order every time."""
    shuffled = list(all_cells)
    random.Random(seed).shuffle(shuffled)
    return shuffled


class Log:
    """The session's lines, appended and flushed one by one."""

    def __init__(self, path: Path, session: str):
        self.path, self.session = path, session
        self.seeded: set[Cell] = set()
        self.done: set[Cell] = set()
        if path.exists():
            for line in path.read_text(encoding="utf-8").splitlines():
                row = json.loads(line)
                if row.get("kind") in ("seed", "block") and row.get("ok"):
                    cell = Cell(row["system"], row["layout"], row["files"])
                    (self.seeded if row["kind"] == "seed" else self.done).add(cell)

    def write(self, kind: str, **fields) -> dict:
        row = {"kind": kind, "session": self.session, "at": datetime.now(UTC).isoformat(timespec="milliseconds")} | fields
        with self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(row) + "\n")
        return row


def ask(*command: str, timeout: float) -> dict:
    """A command's answer: its last line of JSON."""
    try:
        done = subprocess.run(command, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return {"ok": False, "error": f"timed out after {timeout} s"}
    lines = [l for l in done.stdout.splitlines() if l.startswith("{")]
    answer = json.loads(lines[-1]) if lines else {"ok": False, "error": f"exit {done.returncode}, no answer"}
    if not answer.get("ok"):
        answer["stderr"] = done.stderr[-2000:]
    return answer


class Client:
    """A block's client: `serve` in a container of its own, a line to its stdin for each run and its line back."""

    def __init__(self, args, cell: Cell, seed: int):
        self.name = f"q6-{cell.system.lower()}-{uuid.uuid4().hex[:8]}"
        self.command = self.docker(args, cell, seed)
        self.stderr = args.stderr / f"{self.name}-{cell.layout}-{cell.files}.log"

    def docker(self, args, cell: Cell, seed: int) -> list[str]:
        docker = ["docker", "run", "--rm", "-i", "--name", self.name, "--cap-add", "NET_ADMIN"]
        if args.network:
            docker += ["--network", args.network]
        for name in PASSED:
            if os.environ.get(name):
                docker += ["-e", name]
        serve = ["serve", *cell.args(seed, args.out)]
        if cell.system == "M":
            serve = ["q6-tool", *serve, "--catalog", args.catalog]
            if args.probe:
                serve += ["--probe", args.probe, "--role", args.role]
        else:
            serve = ["q6-spark", *serve, "--prefix-listing", str(cell.system == "I" and cell.layout in args.prefix_listing).lower()]
        return [*docker, args.image, "client-entry.sh", *serve]

    def __enter__(self) -> Client:
        self.err = self.stderr.open("w", encoding="utf-8")
        self.process = subprocess.Popen(self.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.err, text=True)
        self.lines: queue.Queue[str | None] = queue.Queue()
        threading.Thread(target=self.read, daemon=True).start()
        return self

    def read(self) -> None:
        for line in self.process.stdout:
            if line.startswith("{"):
                self.lines.put(line)
        self.lines.put(None)

    def answer(self, timeout: float) -> dict:
        try:
            line = self.lines.get(timeout=timeout)
        except queue.Empty:
            return {"ok": False, "error": f"timed out after {timeout} s", "lost": True}
        return json.loads(line) if line else {"ok": False, "error": "the client ended", "lost": True}

    def clean(self, run: int, timeout: float) -> dict:
        try:
            self.process.stdin.write(json.dumps({"run": run}) + "\n")
            self.process.stdin.flush()
        except OSError as e:
            return {"ok": False, "error": f"the client ended: {e}", "lost": True}
        return self.answer(timeout)

    def received(self) -> int | None:
        """Bytes the client's namespace has received from the store so far."""
        read = subprocess.run(["docker", "exec", self.name, "nft", "-j", "list", "counter", "inet", "q6", "s3_in"],
                              capture_output=True, text=True)
        if read.returncode != 0:
            return None
        return next(i["counter"]["bytes"] for i in json.loads(read.stdout)["nftables"] if "counter" in i)

    def __exit__(self, *_) -> None:
        subprocess.run(["docker", "rm", "-f", self.name], capture_output=True)
        self.process.wait()
        self.err.close()


def seed_table(args, log: Log, cell: Cell, design: dict) -> bool:
    """The table's objects and metadata made, and the names each holds compared."""
    where = cell.args(design["seed"], args.out)
    catalog = ["--catalog", args.catalog] if cell.system == "M" else []
    batch = ["--batch", str(design["commit_batch"])]
    started = time.monotonic()
    # It uploads what is missing: after a failure, a repeat goes on from there.
    for _ in range(3):
        objects = ask("q6-tool", "objects", *where, timeout=args.seed_timeout)
        if objects.get("ok"):
            break
    table = {}
    if objects.get("ok") and cell.system in "MD":
        table = ask("q6-tool", "table", *where, *catalog, *batch, timeout=args.seed_timeout)
    if objects.get("ok") and (cell.system == "I" or cell.system == "D" and table.get("ok")):
        table = ask("q6-spark", "table", *where, *batch, timeout=args.seed_timeout)
    same = bool(objects.get("ok") and table.get("ok") and objects["sha256"] == table.get("sha256"))
    log.write("seed", **cell.fields(), ok=same, objects=objects, table=table, seconds=round(time.monotonic() - started, 1))
    return same


def one_run(args, log: Log, client: Client, cell: Cell, seed: int, run: int, warmup: bool, attempt: int, timeout: float) -> dict:
    where = cell.args(seed, args.out)
    catalog = ["--catalog", args.catalog] if cell.system == "M" else []
    placed = ask("q6-tool", "orphans", *where, *catalog, "--run", str(run), timeout=timeout)
    time.sleep(args.wait)
    before = client.received()
    answer = client.clean(run, timeout) if placed.get("ok") else {"ok": False, "error": "the orphans were not placed"}
    after = client.received()
    audit = ask("q6-tool", "audit", *where, "--run", str(run), timeout=timeout)
    read = after - before if before is not None and after is not None else None
    row = log.write("run", **cell.fields(), run=run, warmup=warmup, attempt=attempt, valid=answer.get("ok") is True,
                    placed=placed, answer=answer, read_bytes=read, audit=audit)
    if audit.get("live_deleted"):
        raise LiveFileDeleted(f"{cell}: run {run} deleted {audit['live_deleted']} live files, {audit['examples']}")
    return row


def block(args, log: Log, cell: Cell, seed: int, warmup: int, measured: int, timeout: float) -> bool:
    """A block's runs. A failed run is repeated once, on orphans of its own; a client that is gone is started again."""
    numbers = itertools.count()
    plan = [(w, 1) for w in [True] * warmup + [False] * measured]
    valid = 0
    while plan:
        with Client(args, cell, seed) as client:
            ready = client.answer(timeout)
            if ready.get("event") != "ready":
                log.write("block", **cell.fields(), ok=False, valid_runs=valid, why=ready)
                return False
            while plan:
                is_warmup, attempt = plan.pop(0)
                row = one_run(args, log, client, cell, seed, next(numbers), is_warmup, attempt, timeout)
                valid += row["valid"] and not is_warmup
                if not row["valid"] and attempt == 1:
                    plan.insert(0, (is_warmup, 2))
                if row["answer"].get("lost"):
                    break
    log.write("block", **cell.fields(), ok=valid == measured, valid_runs=valid)
    return valid == measured


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--prereg", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True, help="the session's JSONL log, appended to")
    parser.add_argument("--out", required=True, help="s3://bucket/prefix of the tables")
    parser.add_argument("--catalog", required=True, help="MetaLake's PostgreSQL as its role")
    parser.add_argument("--probe", help="the same PostgreSQL as the probe's role")
    parser.add_argument("--role", default="metalake", help="MetaLake's role, whose statements are probed")
    parser.add_argument("--image", default="q6-harness")
    parser.add_argument("--network", help="the Docker network the clients' containers join")
    parser.add_argument("--prefix-listing", default="", help="the layouts Iceberg lists by prefix, comma-separated")
    parser.add_argument("--shuffle-partitions", type=int, help="a pilot's: Spark's, instead of the design's")
    parser.add_argument("--listing-tasks", type=int, help="a pilot's: instead of the design's")
    parser.add_argument("--seed-timeout", type=float, default=7200)
    parser.add_argument("--only-seed", action="store_true")
    parser.add_argument("--seeded", action="store_true", help="a pilot's: the tables are there, seeded by a run before this one")
    parser.add_argument("--sizes", help="a pilot's: sizes of the design's, comma-separated")
    parser.add_argument("--layouts", help="a pilot's: flat, partitioned")
    parser.add_argument("--systems", help="a pilot's: M, D, I")
    parser.add_argument("--warmup", type=int, help="a pilot's: fewer warm-up runs")
    parser.add_argument("--runs", type=int, help="a pilot's: fewer measured runs")
    args = parser.parse_args(argv)
    args.prefix_listing = set(filter(None, args.prefix_listing.split(",")))
    args.stderr = args.log.parent / "stderr"
    args.stderr.mkdir(parents=True, exist_ok=True)

    prereg = tomllib.loads(args.prereg.read_text(encoding="utf-8"))
    design, procedure = prereg["design"], prereg["procedure"]
    args.wait = procedure["wait_seconds"]
    args.shuffle_partitions = args.shuffle_partitions or design["spark"]["shuffle_partitions"]
    args.listing_tasks = args.listing_tasks or design["spark"]["listing_tasks"]
    os.environ["Q6_SHUFFLE_PARTITIONS"], os.environ["Q6_LISTING_TASKS"] = str(args.shuffle_partitions), str(args.listing_tasks)
    warmup = procedure["warmup_runs"] if args.warmup is None else args.warmup
    measured = procedure["runs"] if args.runs is None else args.runs
    timeout = procedure["run_timeout_minutes"] * 60
    systems = tuple(args.systems.split(",")) if args.systems else SYSTEMS
    chosen = cells(design, systems, args.layouts and args.layouts.split(","),
                   args.sizes and [int(s) for s in args.sizes.split(",")])

    log = Log(args.log, uuid.uuid4().hex[:8])
    log.write("session", prereg=prereg["meta"], cells=len(chosen), warmup=warmup, runs=measured,
              prefix_listing=sorted(args.prefix_listing), shuffle_partitions=args.shuffle_partitions,
              listing_tasks=args.listing_tasks, commit=os.environ.get("Q6_HARNESS_COMMIT"))
    for cell in chosen:
        if cell not in log.seeded and not args.seeded:
            ok = seed_table(args, log, cell, design)
            print(f"seed {cell}: {'ok' if ok else 'FAILED'}", flush=True)
            if not ok:
                raise SystemExit(f"{cell} was not seeded: its names in S3 and in its table differ, or a step failed")
    if args.only_seed:
        return
    for cell in order(chosen, design["seed"]):
        if cell not in log.done:
            ok = block(args, log, cell, design["seed"], warmup, measured, timeout)
            print(f"block {cell}: {'complete' if ok else 'INCOMPLETE'}", flush=True)
    largest = max((c for c in chosen if c.system == "M" and c.layout == "flat"), key=lambda c: c.files, default=None)
    if largest:
        cost = prereg["register_cost"]
        answer = ask("q6-tool", "register-cost", *largest.args(design["seed"], args.out), "--catalog", args.catalog,
                     "--registers", str(cost["registers"]), "--commits", str(cost["commits"]), timeout=timeout)
        log.write("register_cost", **largest.fields(), answer=answer)
    log.write("end")


if __name__ == "__main__":
    main()
