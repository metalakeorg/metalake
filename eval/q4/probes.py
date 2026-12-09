"""Q1's probes: what a run costs, read just before and just after it, from outside the two cases.

- `PostgresProbe`: statements, rows and execution time PostgreSQL spent, from `pg_stat_statements`, through a role of
  its own whose statements it leaves out (`q1probe`, with pg_read_all_stats).
- `NetworkProbe`: bytes on the catalog's port and on the store's port, in and out, from the nftables counters of
  q1-scan's container (scan-entry.sh). The container's network namespace holds q1-scan alone, so its counters hold
  q1-scan's traffic alone; the probes talk to PostgreSQL from outside it. A counter counts IP packets whole, headers
  included.
- `environment()`: the fingerprint each run carries.

The probes never run during a run: a reading is a snapshot, and a run's cost is the difference of two.
"""

from __future__ import annotations

import json
import os
import platform
import subprocess
import urllib.request
from dataclasses import asdict, dataclass
from datetime import UTC, datetime

import psycopg

COUNTERS = ("pg_in", "pg_out", "s3_in", "s3_out")


@dataclass(frozen=True)
class PostgresReading:
    calls: int
    rows: int
    exec_ms: float

    def __sub__(self, before: PostgresReading) -> dict:
        return {"pg_calls": self.calls - before.calls, "pg_rows": self.rows - before.rows,
                "pg_exec_ms": round(self.exec_ms - before.exec_ms, 3)}


class PostgresProbe:
    """The catalog's own account of the work it did, summed over every role but the probe's."""

    def __init__(self, dsn: str):
        self.connection = psycopg.connect(dsn, autocommit=True)

    def read(self) -> PostgresReading:
        calls, rows, ms = self.connection.execute(
            "select coalesce(sum(calls), 0), coalesce(sum(rows), 0), coalesce(sum(total_exec_time), 0) "
            "from pg_stat_statements "
            "where userid <> (select oid from pg_roles where rolname = current_user) "
            "and dbid = (select oid from pg_database where datname = current_database())"
        ).fetchone()
        return PostgresReading(int(calls), int(rows), float(ms))

    def settings(self) -> dict:
        names = ("server_version", "track_commit_timestamp", "shared_buffers", "work_mem", "ssl",
                 "pg_stat_statements.track", "max_connections")
        return {n: self.connection.execute(f"show {n}").fetchone()[0] for n in names}

    def close(self) -> None:
        self.connection.close()


class NetworkProbe:
    """The byte counters of q1-scan's network namespace, read from outside with `docker exec`."""

    def __init__(self, container: str):
        self.container = container

    def read(self) -> dict[str, int]:
        listed = subprocess.run(
            ["docker", "exec", self.container, "nft", "-j", "list", "counters", "table", "inet", "q1"],
            capture_output=True, text=True, check=True,
        ).stdout
        counters = {
            item["counter"]["name"]: item["counter"]["bytes"]
            for item in json.loads(listed)["nftables"]
            if "counter" in item
        }
        missing = set(COUNTERS) - counters.keys()
        if missing:
            raise RuntimeError(f"q1-scan's container has no counters {sorted(missing)}")
        return {name: counters[name] for name in COUNTERS}


def network_delta(before: dict[str, int], after: dict[str, int]) -> dict[str, int]:
    """A run's bytes: the catalog's and the store's, each in both directions, as the pre-registration measures them."""
    d = {name: after[name] - before[name] for name in COUNTERS}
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


def environment(container: str, image: str, postgres: PostgresProbe) -> dict:
    """Where and with what the runs ran: recorded once per session and carried by every run's line."""
    cpu = _run("docker", "exec", container, "sh", "-c", "grep -m1 'model name' /proc/cpuinfo | cut -d: -f2")
    return {
        "recorded_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "instance_type": instance_type(),
        "host": platform.platform(),
        "image": image,
        "image_digest": _run("docker", "image", "inspect", "--format", "{{.Id}}", image),
        "harness_commit": os.environ.get("Q1_HARNESS_COMMIT") or _run("git", "rev-parse", "HEAD"),
        "kernel": _run("docker", "exec", container, "uname", "-r"),
        "cpu": cpu.strip() if cpu else None,
        "cpus": _run("docker", "exec", container, "nproc"),
        "postgres": postgres.settings(),
    }


__all__ = ["NetworkProbe", "PostgresProbe", "PostgresReading", "environment", "network_delta", "asdict"]
