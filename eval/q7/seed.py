from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import struct
import sys
import threading
import time
import tomllib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pyarrow.fs as pafs
import pyarrow.parquet as pq

FOOTER_MAX_BYTES = 65_536
UPLOADS = 8


def log(text: str) -> None:
    print(f"[{time.strftime('%H:%M:%S', time.gmtime())}] {text}", file=sys.stderr, flush=True)


def load_design(prereg: Path) -> dict:
    design = tomllib.loads(prereg.read_text(encoding="utf-8"))["design"]
    return {"scale_factor": design["scale_factor"], "tables": design["tables"], **design["data"]}


def filesystem(out: str) -> tuple[pafs.FileSystem, str]:
    if out.startswith("s3://"):
        return pafs.S3FileSystem(endpoint_override=os.environ.get("AWS_ENDPOINT_URL")), out[len("s3://"):]
    return pafs.LocalFileSystem(), out


def objects(fs: pafs.FileSystem, prefix: str) -> dict[str, int]:
    found = fs.get_file_info(pafs.FileSelector(prefix, recursive=True, allow_not_found=True))
    return {i.path[len(prefix) + 1:]: i.size for i in found if i.type == pafs.FileType.File}


def described(path: Path) -> dict:
    with path.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
        f.seek(-8, os.SEEK_END)
        footer = struct.unpack("<I", f.read(4))[0]
    metadata = pq.read_metadata(path)
    return {"name": path.name, "rows": metadata.num_rows, "row_groups": metadata.num_row_groups,
            "bytes": path.stat().st_size, "footer_size": footer, "sha256": digest}


def heartbeat(database: Path, stop: threading.Event) -> None:
    while not stop.wait(60):
        written = sum(f.stat().st_size for f in database.parent.glob(database.name + "*"))
        log(f"generating: {written / 1e9:.1f} GB in the database")


def tables_of(connection) -> list[str]:
    return [t for (t,) in connection.execute("select table_name from duckdb_tables() order by 1").fetchall()]


def write_table(connection, design: dict, table: str, directory: Path) -> dict:
    shutil.rmtree(directory, ignore_errors=True)
    directory.parent.mkdir(parents=True, exist_ok=True)
    connection.execute(
        f"copy {table} to '{directory.as_posix()}' (format parquet, compression {design['compression']}, "
        f"row_group_size {design['row_group_rows']}, file_size_bytes {design['file_bytes']})"
    )
    (rows,) = connection.execute(f"select count(*) from {table}").fetchone()
    files = []
    for path in sorted(directory.iterdir()):
        file = described(path)
        if file["rows"] == 0:
            path.unlink()
        else:
            files.append(file)
    return {"rows": rows, "files": files}


def local_problems(tables: dict[str, dict], expected_tables: int) -> list[str]:
    problems = [] if len(tables) == expected_tables else [f"{len(tables)} tables, not {expected_tables}"]
    for name, table in tables.items():
        rows = sum(f["rows"] for f in table["files"])
        if rows != table["rows"] or rows == 0:
            problems.append(f"{name}: {rows} rows in its files, {table['rows']} in DuckDB")
        longest = max((f["footer_size"] for f in table["files"]), default=0)
        if longest > FOOTER_MAX_BYTES:
            problems.append(f"{name}: a footer of {longest} bytes, more than the catalog keeps")
    return problems


def stored_problems(fs: pafs.FileSystem, data: str, tables: dict[str, dict]) -> list[str]:
    expected = {f"{name}/{f['name']}": f["bytes"] for name, table in tables.items() for f in table["files"]}
    found = objects(fs, data)
    return [f"{path}: {found.get(path)} bytes in the store, {expected.get(path)} in the manifest"
            for path in sorted(expected.keys() | found.keys()) if found.get(path) != expected.get(path)]


def upload(fs: pafs.FileSystem, data: str, work: Path, tables: dict[str, dict]) -> None:
    def one(path: str) -> None:
        target = f"{data}/{path}"
        if isinstance(fs, pafs.LocalFileSystem):
            Path(target).parent.mkdir(parents=True, exist_ok=True)
        with (work / path).open("rb") as source, fs.open_output_stream(target) as sink:
            shutil.copyfileobj(source, sink, 8 << 20)

    paths = [f"{name}/{f['name']}" for name, table in tables.items() for f in table["files"]]
    with ThreadPoolExecutor(UPLOADS) as pool:
        list(pool.map(one, paths))


def read_manifest(out: str) -> dict | None:
    fs, root = filesystem(out)
    if fs.get_file_info(f"{root}/manifest.json").type != pafs.FileType.File:
        return None
    with fs.open_input_stream(f"{root}/manifest.json") as stream:
        return json.loads(stream.read())


def summary(manifest: dict) -> dict:
    files = [f for table in manifest["tables"].values() for f in table["files"]]
    return {"scale_factor": manifest["design"]["scale_factor"], "tables": len(manifest["tables"]), "files": len(files),
            "rows": sum(f["rows"] for f in files), "bytes": sum(f["bytes"] for f in files),
            "longest_footer": max(f["footer_size"] for f in files)}


def generate(design: dict, out: str, work: Path, memory: str) -> dict:
    fs, root = filesystem(out)
    data = f"{root}/data"
    made = read_manifest(out)
    if made is not None:
        if made["design"] != design:
            raise SystemExit(f"{out} holds data of another design: {json.dumps(made['design'])}")
        problems = stored_problems(fs, data, made["tables"])
        return summary(made) | {"generated": False, "problems": problems[:5], "ok": not problems}

    import duckdb

    work.mkdir(parents=True, exist_ok=True)
    database = work / "tpcds.duckdb"
    for old in work.glob(database.name + "*"):
        old.unlink() if old.is_file() else shutil.rmtree(old)
    connection = duckdb.connect(str(database))
    connection.execute(f"load tpcds; set memory_limit = '{memory}'")
    log(f"dsdgen at scale factor {design['scale_factor']}, DuckDB {duckdb.__version__}")
    stop, started = threading.Event(), time.monotonic()
    threading.Thread(target=heartbeat, args=(database, stop), daemon=True).start()
    try:
        connection.execute(f"call dsdgen(sf = {design['scale_factor']})")
    finally:
        stop.set()
    generated_s = round(time.monotonic() - started, 1)
    log(f"generated in {generated_s} s")

    tables = {}
    for name in tables_of(connection):
        tables[name] = write_table(connection, design, name, work / "data" / name)
        log(f"{name}: {tables[name]['rows']} rows in {len(tables[name]['files'])} files")
    connection.close()
    problems = local_problems(tables, design["tables"])
    if not problems:
        log("uploading")
        upload(fs, data, work / "data", tables)
        problems = stored_problems(fs, data, tables)
    manifest = {"design": design, "duckdb": duckdb.__version__, "tables": tables}
    if not problems:
        with fs.open_output_stream(f"{root}/manifest.json") as stream:
            stream.write(json.dumps(manifest, indent=1).encode())
    return summary(manifest) | {"generated": True, "dsdgen_s": generated_s, "problems": problems[:5], "ok": not problems}


def planned(connection, name: str) -> dict[str, tuple[int, int | None, bool]]:
    (ref,) = connection.execute("select ref_id from metalake.refs where name = 'main'").fetchone()
    row = connection.execute(
        "select table_id from metalake.table_named(%s, %s, %s)", (ref, ["workspace", "default"], name)
    ).fetchone()
    if row is None:
        return {}
    files = connection.execute(
        "select path, record_count, length(footer), content is not null from metalake.plan(%s, %s)", (ref, row[0])
    ).fetchall()
    return {path: (rows, footer, inline) for path, rows, footer, inline in files}


def load(out: str, catalog: str) -> dict:
    import metalake
    import psycopg

    manifest = read_manifest(out)
    if manifest is None:
        raise SystemExit(f"{out} has no manifest: generate first")
    problems = []
    with metalake.connect(catalog) as lake:
        for name in manifest["tables"]:
            report = lake.register(f"{out}/data/{name}", name)
            problems += [f"{name}: refused {list(r)}" for r in report.refused]
            log(f"{name}: {report.registered} files registered, {report.already} already")
        with psycopg.connect(catalog, autocommit=True) as connection:
            for name, table in manifest["tables"].items():
                expected = {f"{out}/data/{name}/{f['name']}": (f["rows"], f["footer_size"], False) for f in table["files"]}
                found = planned(connection, name)
                if found != expected:
                    differs = sorted(p for p in expected.keys() | found.keys() if found.get(p) != expected.get(p))
                    problems.append(f"{name}: {differs[0]}: {found.get(differs[0])} planned, {expected.get(differs[0])} expected")
                (rows,) = lake.sql(f"select count(*) as n from {name}").to_arrow().column("n").to_pylist()
                if rows != table["rows"]:
                    problems.append(f"{name}: a query counts {rows} rows, DuckDB {table['rows']}")
    return summary(manifest) | {"problems": problems[:5], "ok": not problems}


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description="Generates the 24 TPC-DS tables and registers them in MetaLake.")
    parser.add_argument("step", choices=["generate", "load"])
    parser.add_argument("--prereg", type=Path, required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--work", type=Path, help="generate: a directory with room for the database and the files")
    parser.add_argument("--memory", default="48GB", help="generate: DuckDB's memory limit")
    parser.add_argument("--catalog", help="load: the lake's PostgreSQL, without its password")
    parser.add_argument("--scale-factor", type=float, help="tests only: instead of the pre-registration's")
    args = parser.parse_args(argv)
    design = load_design(args.prereg)
    if args.scale_factor is not None:
        design["scale_factor"] = args.scale_factor
    out = args.out.rstrip("/")
    report = generate(design, out, args.work, args.memory) if args.step == "generate" else load(out, args.catalog)
    print(json.dumps(report), flush=True)
    if not report["ok"]:
        raise SystemExit(f"{args.step} failed its check: {json.dumps(report['problems'])}")
    return report


if __name__ == "__main__":
    main()
