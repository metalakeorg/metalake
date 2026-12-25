"""Q7's director: the measured session, as the pre-registration's [procedure] sets it.

    python director.py --prereg preregistration.toml --log q7.jsonl --runs /work/session/runs --work /work \
        --volume /mnt/nvme/q7:/work --out s3://bucket/q7 --catalog postgresql://metalake@host/lake \
        --probe postgresql://q7probe@host/lake [--trial]

1. The warm-up: a pass of the queries in each case, without those the design leaves out. A pass with a failed query is repeated; a query that fails twice
   leaves both cases, and is tried once in each in a process of its own. A's results are the reference.
2. The plans of each case, compared.
3. The measured passes, in pairs, the case that goes first alternating. A pass is invalid if a query fails, times out or
   answers other than the reference, and is repeated once.

With --trial there is no 3: instead, one more pass of A that reads strings as MetaLake does.

A pass is one process, q7-pass, in a container of its own beside this one, which sees the same /work. The log has a line
per pass, with what q7-pass printed; its results are in <runs>/<pass>/. The passwords come from PGPASSWORD and
Q7_PROBE_PASSWORD.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import queue
import random
import re
import shutil
import subprocess
import threading
import tomllib
import uuid
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import compare
import seed as seeding

CASES = ("A", "B")
PASSED = ("PGPASSWORD", "Q7_S3_PORT", "AWS_REGION", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_ENDPOINT", "AWS_ALLOW_HTTP")
# MetaLake 0.14.1's own settings for strings (its session, and its reader's options).
UTF8 = {"datafusion.execution.parquet.schema_force_view_types": "false",
        "datafusion.sql_parser.map_string_types_to_utf8view": "false"}
LIMIT = re.compile(r"\blimit\s+\d+\s*(?=;|\Z)", re.IGNORECASE)
# To open a session, and to write a pass's results: neither is a query, which has its own limit.
ASIDE_SECONDS = 900


class Stop(SystemExit):
    """The session cannot go on as designed."""


class Log:
    """The session's lines, appended and flushed one by one."""

    def __init__(self, path: Path, session: str):
        self.path, self.session = path, session

    def write(self, kind: str, **fields) -> dict:
        row = {"kind": kind, "session": self.session, "at": datetime.now(UTC).isoformat(timespec="milliseconds")} | fields
        with self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(row) + "\n")
        return row


class Postgres:
    """What PostgreSQL did for a role, from pg_stat_statements, asked as another role."""

    def __init__(self, dsn: str | None, role: str):
        self.dsn, self.role = dsn, role

    def read(self) -> dict | None:
        if not self.dsn:
            return None
        import psycopg

        with psycopg.connect(self.dsn, password=os.environ.get("Q7_PROBE_PASSWORD"), autocommit=True) as connection:
            calls, ms = connection.execute(
                "select coalesce(sum(calls), 0), coalesce(sum(total_exec_time), 0) from pg_stat_statements "
                "where userid = (select oid from pg_roles where rolname = %s)", (self.role,)).fetchone()
        return {"calls": int(calls), "exec_ms": float(ms)}

    @staticmethod
    def between(before: dict | None, after: dict | None) -> dict | None:
        return before and after and {k: round(after[k] - before[k], 3) for k in after}


class Executor:
    """q7-pass in its container: its JSON lines, each awaited a limited time."""

    def __init__(self, command: list[str], name: str, stderr: Path):
        self.command, self.name, self.stderr = command, name, stderr
        self.lines: queue.Queue[str | None] = queue.Queue()

    def __enter__(self) -> Executor:
        self.err = self.stderr.open("w", encoding="utf-8")
        self.process = subprocess.Popen(self.command, stdout=subprocess.PIPE, stderr=self.err, text=True)
        threading.Thread(target=self.read, daemon=True).start()
        return self

    def read(self) -> None:
        for line in self.process.stdout:
            if line.startswith("{"):
                self.lines.put(line)
        self.lines.put(None)

    def next(self, timeout: float) -> tuple[dict | None, str | None]:
        """The next line, or why there is none."""
        try:
            line = self.lines.get(timeout=timeout)
        except queue.Empty:
            return None, f"timed out after {timeout:.0f} s"
        return (json.loads(line), None) if line else (None, f"the process ended, status {self.process.wait()}")

    def __exit__(self, *_) -> None:
        remove(self.name)
        self.process.kill()
        self.process.wait()
        self.err.close()


def remove(container: str) -> None:
    subprocess.run(["docker", "rm", "-f", container], capture_output=True)


class Director:
    def __init__(self, args, prereg: dict, log: Log):
        design = prereg["design"]
        self.args, self.log = args, log
        left_out = design["workload"].get("left_out", {}).get("queries", [])
        self.order: list[int] = [q for q in design["workload"]["order"] if q not in left_out and (not args.only or q in args.only)]
        self.excluded: list[int] = []
        self.ties: dict[int, bool] = {}
        self.timeout = args.query_timeout or prereg["procedure"]["query_timeout_minutes"] * 60
        self.settings = {"datafusion.runtime.memory_limit": args.memory_limit or design["engine"]["memory_limit"],
                         "datafusion.execution.target_partitions": str(design["engine"]["target_partitions"])}
        self.postgres = Postgres(args.probe, args.role)
        self.reference: Path | None = None
        self.count = 0
        self.tables = args.tables

    def queries(self) -> list[int]:
        return [q for q in self.order if q not in self.excluded]

    def command(self, verb: str, case: str, queries: list[int], name: str, results: Path, spill: Path, texts: str,
                extra: dict) -> list[str]:
        docker = ["docker", "run", "--rm", "--name", name, "--cap-add", "NET_ADMIN", "-v", self.args.volume]
        if self.args.network:
            docker += ["--network", self.args.network]
        for variable in PASSED:
            if os.environ.get(variable):
                docker += ["-e", variable]
        settings = self.settings | extra | {"datafusion.runtime.temp_directory": str(spill)}
        return [*docker, self.args.image, "pass", verb, "--case", case, "--data", f"{self.args.out}/data", "--tables",
                ",".join(self.tables), "--catalog", self.args.catalog, "--queries", texts, "--order",
                ",".join(map(str, queries)), "--results", str(results),
                *(word for k, v in settings.items() for word in ("--set", f"{k}={v}"))]

    def open(self, verb: str, case: str, queries: list[int], label: str, texts: str, extra: dict, runs: Path | None):
        """An executor and the directory its results go to."""
        self.count += 1
        label = f"{self.count:02d}-{label}"
        results, spill = (runs or self.args.runs) / label, self.args.work / "spill" / label
        for directory in (results, spill):
            shutil.rmtree(directory, ignore_errors=True)
            directory.mkdir(parents=True)
        name = f"q7-{self.log.session}-{label}"
        command = self.command(verb, case, queries, name, results, spill, texts, extra)
        return Executor(command, name, results / "stderr.log"), results, spill

    def run(self, role: str, case: str, queries: list[int], attempt: int = 1, pair: int | None = None,
            texts: str | None = None, extra: dict | None = None, runs: Path | None = None) -> dict:
        """One pass, and its line in the log. `failed` has each query that did not answer, with why."""
        label = f"{role}-{case}" + (f"-{pair}" if pair else "") + (f"-again{attempt - 1}" if attempt > 1 else "")
        executor, results, spill = self.open("run", case, queries, label, texts or self.args.queries, extra or {}, runs)
        before = self.postgres.read()
        answers, failed, whole = [], [], None
        with executor:
            opened, why = executor.next(ASIDE_SECONDS)
            for query in queries if opened else []:
                answer, why = executor.next(self.timeout)
                if answer is None:
                    # The process is gone with this query under way, and the results of those before it.
                    failed.append({"query": query, "error": why})
                    break
                answers.append(answer)
                if answer["error"]:
                    failed.append({"query": query, "error": answer["error"]})
            else:
                if opened:
                    whole, why = executor.next(ASIDE_SECONDS)
        shutil.rmtree(spill, ignore_errors=True)
        row = {"role": role, "case": case, "pair": pair, "attempt": attempt, "results": results.name, "asked": queries,
               "settings": extra or {}, "opened": opened, "answers": answers, "pass": whole, "failed": failed, "ended": why,
               "postgres": self.postgres.between(before, self.postgres.read())}
        row["differ"] = self.differences(results, queries) if whole and self.reference and role in CHECKED else {}
        row["valid"] = bool(whole) and not failed and not row["differ"]
        self.log.write("pass", **row)
        total = f"{whole['t_total_ns'] / 1e9:.1f} s" if whole else f"not whole ({why})"
        print(f"pass {results.name}: {len(answers)} of {len(queries)} queries, {total}, "
              f"{'valid' if row['valid'] else 'INVALID'}"
              + (f", failed {[f['query'] for f in failed]}" if failed else "")
              + (f", differ {sorted(row['differ'])}" if row["differ"] else ""), flush=True)
        return row | {"directory": results}

    def differences(self, results: Path, queries: list[int]) -> dict[str, str]:
        """The statements that answer other than the reference: in a query whose LIMIT cuts through ties, those with
        another number of rows."""
        report = compare.compare("results", self.reference, results)
        found = {name: "no result in the reference" for name in report["missing_in_a"]}
        for name, difference in report["differ"].items():
            if not self.tied(query_of(name)):
                found[name] = difference
            elif len(compare.rows_of(self.reference / f"{name}.arrow")) != len(compare.rows_of(results / f"{name}.arrow")):
                found[name] = f"a tie, with another number of rows: {difference}"
        return {name: why for name, why in found.items() if query_of(name) in queries}

    def tied(self, query: int) -> bool:
        """Whether the query's rows are the same in both cases once its LIMIT is taken away: then the LIMIT cuts through
        rows that tie, and which of them it keeps is not defined."""
        if query not in self.ties:
            text = (Path(self.args.queries) / f"{query}.sql").read_text(encoding="utf-8")
            whole = unlimited(text)
            limited, why = whole != text, "it has no LIMIT"
            if limited:
                texts, scratch = self.args.work / "unlimited", self.args.work / "unlimited-results"
                texts.mkdir(parents=True, exist_ok=True)
                (texts / f"{query}.sql").write_text(whole, encoding="utf-8")
                rows = {case: self.run("unlimited", case, [query], texts=str(texts), runs=scratch) for case in CASES}
                if all(row["valid"] for row in rows.values()):
                    why = compare.compare("results", rows["A"]["directory"], rows["B"]["directory"])["differ"]
                else:
                    why = "without its LIMIT it fails"
            self.ties[query] = limited and not why
            self.log.write("tie", query=query, tie=self.ties[query], why=why)
        return self.ties[query]

    def warm_up(self, case: str) -> dict:
        """Passes of a case until one is whole and fails nowhere new: a query that fails twice is left out."""
        failures: Counter[int] = Counter()
        unopened = attempt = 0
        while True:
            attempt += 1
            queries = self.queries()
            if not queries:
                raise Stop("every query failed twice")
            row = self.run("warmup", case, queries, attempt)
            if not row["opened"]:
                unopened += 1
                if unopened == 2:
                    raise Stop(f"case {case} does not open: {row['ended']}")
                continue
            failed = [f["query"] for f in row["failed"]]
            if row["pass"] and not failed:
                return row
            if not failed:
                raise Stop(f"case {case} answered every query and left no results: {row['ended']}")
            failures.update(failed)
            self.excluded += [q for q in failed if failures[q] == 2]
            if row["pass"] and all(q in self.excluded for q in failed):
                return row

    def plans(self, case: str, label: str, extra: dict | None = None) -> Path:
        executor, results, spill = self.open("plans", case, self.order, label, self.args.queries, extra or {}, None)
        errors, why = {}, None
        with executor:
            while why is None:
                line, why = executor.next(ASIDE_SECONDS)
                if line and line.get("error"):
                    errors[line["statement"]] = line["error"]
        shutil.rmtree(spill, ignore_errors=True)
        self.log.write("plans", case=case, results=results.name, settings=extra or {}, errors=errors, ended=why)
        return results

    def compare_plans(self, a: Path, b: Path) -> None:
        report = compare.compare("plans", a, b)
        self.log.write("plans_compared", a=a.name, b=b.name, **report)
        print(f"plans {a.name} and {b.name}: {len(report['differ'])} of {report['compared']} differ: "
              f"{list(report['differ'])}", flush=True)

    def session(self, pairs: int, seed: int, trial: bool) -> bool:
        ok = True
        self.reference = self.warm_up("A")["directory"]
        warm = self.warm_up("B")
        if warm["differ"]:
            ok = False
            if not trial:
                raise Stop(f"B answers other than A, and no tie explains it: {warm['differ']}")
        for query in self.excluded:
            for case in CASES:
                self.run("alone", case, [query])
        self.log.write("settled", queries=len(self.queries()), excluded=self.excluded,
                       ties=[q for q, tie in self.ties.items() if tie])

        a, b = self.plans("A", "plans-A"), self.plans("B", "plans-B")
        self.compare_plans(a, b)
        if trial:
            self.run("utf8", "A", self.queries(), extra=UTF8)
            self.compare_plans(self.plans("A", "plans-A-utf8", UTF8), b)

        first = random.Random(seed).choice(CASES)
        for pair in range(1, pairs + 1):
            leads = first if pair % 2 else other(first)
            for case in (leads, other(leads)):
                ok &= any(self.run("measured", case, self.queries(), attempt, pair)["valid"] for attempt in (1, 2))
        return ok


# The passes whose results are held to the reference.
CHECKED = ("warmup", "utf8", "measured")


def unlimited(text: str) -> str:
    """A query without the LIMIT that closes each of its statements."""
    return LIMIT.sub("", text)


def other(case: str) -> str:
    return "B" if case == "A" else "A"


def query_of(statement: str) -> int:
    return int(re.match(r"q(\d+)", statement).group(1))


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--prereg", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True, help="the session's JSONL log, appended to")
    parser.add_argument("--runs", type=Path, required=True, help="a directory under --work for each pass's results")
    parser.add_argument("--work", type=Path, required=True, help="the directory the passes' containers see too")
    parser.add_argument("--volume", required=True, help="docker's -v that puts --work in a pass's container")
    parser.add_argument("--out", required=True, help="seed.py's --out")
    parser.add_argument("--catalog", required=True, help="the lake's PostgreSQL, without its password")
    parser.add_argument("--probe", help="the same PostgreSQL as the probe's role")
    parser.add_argument("--role", default="metalake", help="MetaLake's role, whose statements are counted")
    parser.add_argument("--image", default="q7-harness")
    parser.add_argument("--network", help="the Docker network the passes' containers join")
    parser.add_argument("--queries", default="/queries", help="the queries' text, <n>.sql")
    parser.add_argument("--trial", action="store_true", help="the trial that settles the draft's [open] items")
    parser.add_argument("--pairs", type=int, help="tests only: instead of the design's")
    parser.add_argument("--only", type=lambda s: [int(q) for q in s.split(",")], help="tests only: these queries")
    parser.add_argument("--memory-limit", help="tests only: instead of the design's")
    parser.add_argument("--query-timeout", type=float, help="tests only: seconds, instead of the design's")
    args = parser.parse_args(argv)
    args.out = args.out.rstrip("/")
    args.runs.mkdir(parents=True, exist_ok=True)

    text = args.prereg.read_text(encoding="utf-8")
    prereg = tomllib.loads(text)
    manifest = seeding.read_manifest(args.out)
    if manifest is None:
        raise Stop(f"{args.out} has no manifest: seed first")
    args.tables = list(manifest["tables"])
    pairs = args.pairs if args.pairs is not None else 0 if args.trial else prereg["procedure"]["passes"]

    log = Log(args.log, uuid.uuid4().hex[:8])
    director = Director(args, prereg, log)
    log.write("session", preregistration_sha256=hashlib.sha256(text.encode()).hexdigest(), status=prereg["meta"]["status"],
              trial=args.trial, pairs=pairs, queries=len(director.order), settings=director.settings,
              data=seeding.summary(manifest), commit=os.environ.get("Q7_HARNESS_COMMIT"),
              image_sha256=os.environ.get("Q7_IMAGE_SHA256"))
    ok = director.session(pairs, prereg["design"]["seed"], args.trial)
    log.write("end", ok=ok, excluded=director.excluded)
    # A trial is there to find such passes: its log has them.
    if not ok and not args.trial:
        raise Stop("the session ended, and not whole: a pass stayed invalid after its repeat, or B answered other than A")


if __name__ == "__main__":
    main()
