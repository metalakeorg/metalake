"""Q2's probes: what a run cost the catalog, and where it ran. Cloned from Q1's, which stays as it was measured.

- `PostgresProbe`: statements, rows and execution time PostgreSQL spent for MetaLake's role alone, from
  `pg_stat_statements` (track = top), read through a role of the probe's own just before and just after a run. Q1
  summed every role but the probe's, and RDS's own roles once added statements to a run; Q2 names the role it counts.
- `counters()`: bytes on the catalog's port and on the store's port, in and out, as the run's container counted them
  in its own network namespace (plan-entry.sh) and printed when q2-plan ended. Each run is a new container, so its
  counters start at zero and hold that run alone, its connections opened included.
- `environment()`: the fingerprint each session records once.

The probe never runs during a run: a reading is a snapshot, and a run's cost is the difference of two.
"""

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
    """The catalog's own account of the work it did for one role, MetaLake's."""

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
    """A run's bytes from the counters its container printed: each port in both directions, and their sums."""
    missing = set(COUNTERS) - printed.keys()
    if missing:
        raise RuntimeError(f"the run's container printed no counters {sorted(missing)}")
    d = {name: int(printed[name]) for name in COUNTERS}
    return d | {"pg_bytes": d["pg_in"] + d["pg_out"], "s3_bytes": d["s3_in"] + d["s3_out"]}


def instance_type() -> str | None:
    """EC2's instance type, from its metadata service (IMDSv2); none off EC2."""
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
    """Where and with what the runs ran: recorded once per session, in its first line."""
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
