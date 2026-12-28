"""Worker process of a local engine, for `USING duckdb`. The process of the statement, such as a notebook or the
`metalake` command, starts it with `python -m metalake._worker`.

The worker runs each statement with `_engines.run_local`, and returns the rows as Arrow data. The library of the
engine is native code. A crash, such as an illegal instruction or an invalid pointer, ends only the worker process.
The parent process then reports the error, and starts another worker for the next statement.

Each request is one line of JSON on stdin, `{"engine", "setup", "sql"}`. Each response is one line of JSON on stdout:
`{"ok": true}`, followed by the rows as an Arrow IPC stream, `{"error": "condition", "condition", "params"}` for a
MetaLake condition, or `{"error": "missing" | "failed", "message"}`. The worker ends when its stdin closes.
"""

import json
import os
import sys


def _channel():
    """Returns the original stdout, for the responses of the worker. Redirects the output of the engine, such as the
    progress bar of DuckDB, to stderr."""
    channel = os.fdopen(os.dup(sys.stdout.fileno()), "wb")
    os.dup2(sys.stderr.fileno(), sys.stdout.fileno())
    sys.stdout = sys.stderr
    return channel


def _rows(rows):
    """Reads all the rows as Arrow data before the response, to report a read error as an error response."""
    import pyarrow

    reader = pyarrow.RecordBatchReader.from_stream(rows)
    return reader.schema, list(reader)


def _answer(channel, header, rows=None):
    channel.write(json.dumps(header).encode() + b"\n")
    if rows is not None:
        import pyarrow

        schema, batches = rows
        with pyarrow.ipc.new_stream(channel, schema) as stream:
            for batch in batches:
                stream.write_batch(batch)
    channel.flush()


def main():
    channel = _channel()
    from . import _engines
    from ._base import MetaLakeError

    for line in sys.stdin.buffer:
        if not line.strip():
            continue
        request = json.loads(line)
        try:
            rows = _rows(_engines.run_local(request["engine"], request["setup"], request["sql"]))
        except MetaLakeError as raised:
            _answer(channel, {"error": "condition", "condition": raised.condition, "params": raised.params})
        except ImportError as missing:
            _answer(channel, {"error": "missing", "message": str(missing)})
        except Exception as failed:
            _answer(channel, {"error": "failed", "message": str(failed)})
        else:
            _answer(channel, {"ok": True}, rows)


if __name__ == "__main__":
    main()
