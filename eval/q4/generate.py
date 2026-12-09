"""Q1's deterministic generator: the files of one level, byte for byte the same for the same pre-registration.

A file is a pure function of (seed, level, file index): its random generator is derived from those three alone, so
files come out the same in any order and with any number of processes. Every level holds the same metadata, the
pre-registration's files of 4 row groups with the same columns; only the rows per row group, and so the data bytes,
grow with the level.

    python generate.py --prereg preregistration.toml --level 1 --out s3://bucket/q1 --work /mnt/nvme/q1

writes `<out>/data/level=<label>/part-NNN.parquet` and `<out>/manifests/level=<label>.json`: each file's rows, bytes,
SHA-256 and footer size, and the sums the query must return. The manifest lies outside the data prefix, so
registering the prefix sees Parquet files alone. A file already at its destination with the size its sidecar in
`--work` records is kept, so a run that stops resumes where it was.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import platform
import sys
import tomllib
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict, dataclass
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

COLUMNS = ["id", "x", "y", "s"]
SCHEMA = pa.schema([("id", pa.int64()), ("x", pa.float64()), ("y", pa.int64()), ("s", pa.string())])
Y_BOUND = 1 << 20
S_LENGTH = 16
HEX = np.frombuffer(b"0123456789abcdef", dtype=np.uint8)
CALIBRATION_ROWS = 1 << 16
CALIBRATION_STREAM = 0xCA11


@dataclass(frozen=True)
class Plan:
    """What every file of a level shares."""

    seed: int
    level: int
    label: str
    files: int
    row_groups: int
    rows_per_row_group: int
    compression: str
    out: str
    work: str

    @property
    def rows_per_file(self) -> int:
        return self.rows_per_row_group * self.row_groups

    def data_path(self, index: int) -> str:
        return f"{self.out}/data/level={self.label}/part-{index:03d}.parquet"


@dataclass
class FileRecord:
    path: str
    rows: int
    bytes: int
    sha256: str
    footer_size: int
    sum_id: int
    sum_x: float
    sum_y: int
    sum_length_s: int


def writer_options(compression: str) -> dict:
    """Every option of the writer named, so that nothing depends on a default."""
    return dict(
        compression=compression,
        use_dictionary=False,
        write_statistics=True,
        data_page_size=1 << 20,
        data_page_version="1.0",
        version="2.6",
        write_page_index=False,
    )


def generator(seed: int, *stream: int) -> np.random.Generator:
    return np.random.Generator(np.random.PCG64(np.random.SeedSequence([seed, *stream])))


def row_group(rng: np.random.Generator, start: int, rows: int) -> pa.Table:
    """`rows` rows from id `start`: x, y and s drawn from `rng` in that order."""
    x = rng.random(rows)
    y = rng.integers(0, Y_BOUND, rows, dtype=np.int64)
    chars = HEX[rng.integers(0, 16, rows * S_LENGTH, dtype=np.uint8)]
    offsets = np.arange(0, (rows + 1) * S_LENGTH, S_LENGTH, dtype=np.int32)
    s = pa.StringArray.from_buffers(rows, pa.py_buffer(offsets), pa.py_buffer(chars))
    ids = np.arange(start, start + rows, dtype=np.int64)
    return pa.Table.from_arrays([pa.array(ids), pa.array(x), pa.array(y), s], schema=SCHEMA)


def file_cost(seed: int, compression: str, row_groups: int) -> tuple[float, float]:
    """What a file of `row_groups` row groups costs on disk: fixed bytes (footer, headers) and bytes per row, fitted
    on two files of their own stream, so that small test files land on their target as large ones do."""
    rng = generator(seed, CALIBRATION_STREAM)
    sizes = []
    for rows in (CALIBRATION_ROWS, 2 * CALIBRATION_ROWS):
        sink = pa.BufferOutputStream()
        with pq.ParquetWriter(sink, SCHEMA, **writer_options(compression)) as writer:
            for g in range(row_groups):
                writer.write_table(row_group(rng, g * rows, rows), row_group_size=rows)
        sizes.append(sink.getvalue().size)
    per_row = (sizes[1] - sizes[0]) / (row_groups * CALIBRATION_ROWS)
    return sizes[0] - per_row * row_groups * CALIBRATION_ROWS, per_row


def filesystem(uri: str) -> tuple[pafs.FileSystem, str]:
    """The file system of `uri` and the path in it. S3 takes its endpoint from AWS_ENDPOINT_URL, as MinIO needs."""
    if uri.startswith("s3://"):
        endpoint = os.environ.get("AWS_ENDPOINT_URL") or os.environ.get("AWS_ENDPOINT")
        scheme = "https"
        if endpoint and "://" in endpoint:
            scheme, endpoint = endpoint.split("://", 1)
        fs = pafs.S3FileSystem(
            endpoint_override=endpoint, scheme=scheme, region=os.environ.get("AWS_REGION", "us-east-1")
        )
        return fs, uri.removeprefix("s3://")
    return pafs.LocalFileSystem(), str(Path(uri).resolve()).replace("\\", "/")


def footer_size(local: Path) -> int:
    with local.open("rb") as f:
        f.seek(-8, os.SEEK_END)
        tail = f.read(8)
    if tail[4:] != b"PAR1":
        raise ValueError(f"{local} does not end in PAR1")
    return int.from_bytes(tail[:4], "little")


def sha256(local: Path) -> str:
    digest = hashlib.sha256()
    with local.open("rb") as f:
        while chunk := f.read(1 << 22):
            digest.update(chunk)
    return digest.hexdigest()


def make_file(plan: Plan, index: int) -> FileRecord:
    """One file: written on local disk, hashed, uploaded, its sidecar kept for a resumed run."""
    sidecar = Path(plan.work) / f"level={plan.label}" / f"part-{index:03d}.json"
    fs, root = filesystem(plan.out)
    destination = plan.data_path(index).removeprefix(plan.out)
    remote = root + destination
    if sidecar.exists():
        record = FileRecord(**json.loads(sidecar.read_text()))
        info = fs.get_file_info(remote)
        if info.type == pafs.FileType.File and info.size == record.bytes:
            return record

    local = sidecar.with_suffix(".parquet")
    local.parent.mkdir(parents=True, exist_ok=True)
    rng = generator(plan.seed, plan.level, index)
    start = index * plan.rows_per_file
    sum_y = 0
    partial_x: list[float] = []
    with pq.ParquetWriter(str(local), SCHEMA, **writer_options(plan.compression)) as writer:
        for g in range(plan.row_groups):
            table = row_group(rng, start + g * plan.rows_per_row_group, plan.rows_per_row_group)
            writer.write_table(table, row_group_size=plan.rows_per_row_group)
            partial_x.append(float(np.sum(table.column("x").to_numpy())))
            sum_y += int(np.sum(table.column("y").to_numpy()))
    rows = plan.rows_per_file
    record = FileRecord(
        path=plan.data_path(index),
        rows=rows,
        bytes=local.stat().st_size,
        sha256=sha256(local),
        footer_size=footer_size(local),
        sum_id=rows * start + rows * (rows - 1) // 2,
        sum_x=math.fsum(partial_x),
        sum_y=sum_y,
        sum_length_s=rows * S_LENGTH,
    )
    if isinstance(fs, pafs.LocalFileSystem):  # S3 has no directories: a marker object would sit among the data
        fs.create_dir(remote.rsplit("/", 1)[0], recursive=True)
    pafs.copy_files(local.resolve().as_posix(), remote, source_filesystem=pafs.LocalFileSystem(), destination_filesystem=fs)
    sidecar.write_text(json.dumps(asdict(record)))
    local.unlink()
    return record


def load_design(prereg: Path) -> dict:
    design = tomllib.loads(prereg.read_text(encoding="utf-8"))["design"]
    if list(design["columns"]) != COLUMNS:
        raise SystemExit(f"the pre-registration names columns {list(design['columns'])}, the generator {COLUMNS}")
    if design.get("dictionary") is not False:
        raise SystemExit("the generator writes no dictionary: the pre-registration must say dictionary = false")
    return design


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--prereg", type=Path, required=True)
    parser.add_argument("--level", type=int, required=True, help="a level of the pre-registration, in GB")
    parser.add_argument("--out", required=True, help="s3://bucket/prefix or a local directory")
    parser.add_argument("--work", required=True, help="local directory for the files being written")
    parser.add_argument("--jobs", type=int, default=os.cpu_count())
    parser.add_argument("--target-bytes", type=int, help="tests only: replace the level's size")
    args = parser.parse_args(argv)

    design = load_design(args.prereg)
    if args.target_bytes is None and args.level not in design["levels_gb"]:
        raise SystemExit(f"level {args.level} is not in the pre-registration's {design['levels_gb']}")
    target = args.target_bytes or args.level * 10**9
    label = f"{args.level}gb" if args.target_bytes is None else f"{args.level}gb-test"
    files, row_groups = design["files"], design["row_groups_per_file"]
    fixed, per_row = file_cost(design["seed"], design["compression"], row_groups)
    rows_per_row_group = max(1, round((target / files - fixed) / per_row / row_groups))
    plan = Plan(
        seed=design["seed"],
        level=args.level,
        label=label,
        files=files,
        row_groups=row_groups,
        rows_per_row_group=rows_per_row_group,
        compression=design["compression"],
        out=args.out.rstrip("/"),
        work=args.work,
    )

    with ProcessPoolExecutor(max_workers=args.jobs) as pool:
        records = list(pool.map(make_file, [plan] * files, range(files)))

    manifest = {
        "level": label,
        "target_bytes": target,
        "bytes": sum(r.bytes for r in records),
        "rows": sum(r.rows for r in records),
        "plan": asdict(plan) | {"rows_per_file": plan.rows_per_file, "bytes_per_row": per_row, "bytes_per_file_fixed": fixed},
        "preregistration_sha256": hashlib.sha256(args.prereg.read_bytes()).hexdigest(),
        "versions": {
            "python": platform.python_version(),
            "numpy": np.__version__,
            "pyarrow": pa.__version__,
        },
        "expected": {
            "sum_id": sum(r.sum_id for r in records),
            "sum_x": math.fsum(r.sum_x for r in records),
            "sum_y": sum(r.sum_y for r in records),
            "sum_length_s": sum(r.sum_length_s for r in records),
        },
        "files": [asdict(r) for r in records],
    }
    fs, root = filesystem(plan.out)
    manifest_path = f"{root}/manifests/level={label}.json"
    if isinstance(fs, pafs.LocalFileSystem):
        fs.create_dir(manifest_path.rsplit("/", 1)[0], recursive=True)
    with fs.open_output_stream(manifest_path) as out:
        out.write(json.dumps(manifest, indent=2).encode())
    print(json.dumps({k: manifest[k] for k in ("level", "target_bytes", "bytes", "rows", "expected")}))
    return manifest


if __name__ == "__main__":
    sys.exit(0 if main() else 1)
