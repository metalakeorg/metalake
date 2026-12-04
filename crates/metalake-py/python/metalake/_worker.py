# USING duckdb worker (`python -m metalake._worker`): a native crash ends only this process.
# One JSON request per stdin line; answer {"ok": true} + Arrow IPC, or {"error", "message"}. Ends on stdin EOF.

import json
import os
import sys


def _channel():
    # answers alone on stdout; engine output (DuckDB progress) goes to stderr
    channel = os.fdopen(os.dup(sys.stdout.fileno()), "wb")
    os.dup2(sys.stderr.fileno(), sys.stdout.fileno())
    sys.stdout = sys.stderr
    return channel


def _rows(rows):
    # read all before sending, so a read failure is one error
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

    for line in sys.stdin.buffer:
        if not line.strip():
            continue
        request = json.loads(line)
        try:
            rows = _rows(_engines.run_local(request["engine"], request["setup"], request["sql"]))
        except ImportError as missing:
            _answer(channel, {"error": "missing", "message": str(missing)})
        except Exception as failed:
            _answer(channel, {"error": "failed", "message": str(failed)})
        else:
            _answer(channel, {"ok": True}, rows)


if __name__ == "__main__":
    main()
