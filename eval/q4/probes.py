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
    d = {name: after[name] - before[name] for name in COUNTERS}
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


def environment(container: str, image: str, postgres: PostgresProbe) -> dict:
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
