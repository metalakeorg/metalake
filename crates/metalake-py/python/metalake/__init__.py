"""MetaLake, an open lakehouse table format with its metadata in PostgreSQL."""

import os
import signal
import sys
from pathlib import Path

_POSTGRES = Path(__file__).parent / "postgres" / "bin"
if _POSTGRES.is_dir():
    os.environ.setdefault("METALAKE_POSTGRES_BIN", str(_POSTGRES))

from ._metalake import (
    Batch,
    Commit,
    Engine,
    Done,
    Follower,
    Iceberg,
    IcebergTable,
    Lake,
    Merged,
    Registered,
    RegisteredSchema,
    Pipeline,
    Profile,
    Ref,
    Result,
    Snapshot,
    Step,
    Status,
    Table,
    Writer,
    Written,
    __version__,
    connect,
    init,
    migrate,
    stop,
)
from ._metalake import cli as _cli
from .errors import ConflictError, MetaLakeError, UnknownOutcomeError, UsageError

__all__ = [
    "Batch",
    "Commit",
    "Engine",
    "ConflictError",
    "Done",
    "Follower",
    "Iceberg",
    "IcebergTable",
    "Lake",
    "Merged",
    "Registered",
    "RegisteredSchema",
    "MetaLakeError",
    "Pipeline",
    "Profile",
    "Ref",
    "Result",
    "Snapshot",
    "Step",
    "Status",
    "Table",
    "UnknownOutcomeError",
    "UsageError",
    "Writer",
    "Written",
    "__version__",
    "connect",
    "init",
    "migrate",
    "stop",
]


def _main():
    """Entry point of the `metalake` command."""
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    if sys.executable:
        os.environ.setdefault("METALAKE_PYTHON", sys.executable)
    sys.exit(_cli(["metalake", *sys.argv[1:]]))
