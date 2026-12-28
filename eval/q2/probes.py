from __future__ import annotations

import os
import platform
import subprocess
import urllib.request
from dataclasses import dataclass
from datetime import UTC, datetime

import psycopg

COUNTERS = ("pg_in", "pg_out", "s3_in", "s3_out")
SETTINGS = ("server_version", "track_commit_timestamp", "shared_buffers", "work_mem", "jit", "ssl",
            "pg_stat_statements.track", "max_connections")


@dataclass(frozen=True)
class PostgresReading:
    calls: int
    rows: int
    exec_ms: float

    def __sub__(self, before: PostgresReading) -> dict:
        return {"pg_calls": self.calls - before.calls, "pg_rows": self.rows - before.rows,
                "pg_exec_ms": round(self.exec_ms - before.exec_ms, 3)}


class PostgresProbe:
    def __init__(self, dsn: str, role: str):
        self.connection = psycopg.connect(dsn, autocommit=True)
        self.role = role
        if self.connection.execute("select 1 from pg_roles where rolname = %s", (role,)).fetchone() is None:
            raise RuntimeError(f"the catalog has no role {role!r} to count")

    def read(self) -> PostgresReading:
        calls, rows, ms = self.connection.execute(
            "select coalesce(sum(calls), 0), coalesce(sum(rows), 0), coalesce(sum(total_exec_time), 0) "
            "from pg_stat_statements "
            "where userid = (select oid from pg_roles where rolname = %s) "
            "and dbid = (select oid from pg_database where datname = current_database())",
            (self.role,),
        ).fetchone()
        return PostgresReading(int(calls), int(rows), float(ms))

    def settings(self) -> dict:
        return {n: self.connection.execute(f"show {n}").fetchone()[0] for n in SETTINGS}

    def close(self) -> None:
        self.connection.close()


def counters(printed: dict) -> dict[str, int]:
    missing = set(COUNTERS) - printed.keys()
    if missing:
        raise RuntimeError(f"the run's container printed no counters {sorted(missing)}")
    d = {name: int(printed[name]) for name in COUNTERS}
    return d | {"pg_bytes": d["pg_in"] + d["pg_out"], "s3_bytes": d["s3_in"] + d["s3_out"]}


def instance_type() -> str | None:
    try:
        token = urllib.request.urlopen(
            urllib.request.Request("http://169.254.169.254/latest/api/token", method="PUT",
                                   headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"}), timeout=0.5
        ).read().decode()
        return urllib.request.urlopen(
            urllib.request.Request("http://169.254.169.254/latest/meta-data/instance-type",
                                   headers={"X-aws-ec2-metadata-token": token}), timeout=0.5
        ).read().decode()
    except OSError:
        return None


def _run(*command: str) -> str | None:
    try:
        return subprocess.run(command, capture_output=True, text=True, check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def environment(image: str | None, postgres: PostgresProbe) -> dict:
    return {
        "recorded_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "instance_type": instance_type(),
        "host": platform.platform(),
        "cpus": os.cpu_count(),
        "image": image,
        "image_digest": _run("docker", "image", "inspect", "--format", "{{.Id}}", image) if image else None,
        "image_archive_sha256": os.environ.get("Q2_IMAGE_SHA256"),
        "harness_commit": os.environ.get("Q2_HARNESS_COMMIT") or _run("git", "rev-parse", "HEAD"),
        "postgres": postgres.settings(),
        "counted_role": postgres.role,
    }
