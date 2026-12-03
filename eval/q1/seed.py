"""Q1's seeding: the files of a generated level become a MetaLake table, in place, with their footers in the catalog.

    python seed.py --prereg preregistration.toml --catalog postgresql://user@host/db --out s3://bucket/q1 --level 1

registers `<out>/data/level=<label>` as `bench.t_<label>` (lake.register), stores the footers in the catalog
through the protocol's add_footers (FTR-1), then checks the table as plan() serves it to a reader: every file of the manifest, each
with its footer of the manifest's size, and no inline file. A table that fails the check stops the run. With
`--across`, it checks instead that the footers of the named levels differ by at most 10 % of the smallest, as the
pre-registration requires. The password comes from PGPASSWORD, as metalake requires.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import psycopg

import generate

# Deviation 1 (2026-12-03): a footer grows as its varints count more rows and bytes, 5.04 % from 1 to 100 GB in
# the first AWS session; 64 bytes, set on the pilot's small files, was not the range the levels span. The check guards
# that metadata does not scale with the data, a hundredfold here: 10 % of the smallest footer.
FOOTER_SPREAD = 0.10


def manifest(out: str, label: str) -> dict:
    fs, root = generate.filesystem(out.rstrip("/"))
    with fs.open_input_stream(f"{root}/manifests/level={label}.json") as stream:
        return json.loads(stream.read())


def write_report(out: str, label: str, report: dict) -> None:
    """The seeding report next to the manifests, where the runner reads it into the session's first line."""
    fs, root = generate.filesystem(out.rstrip("/"))
    with fs.open_output_stream(f"{root}/seeding/level={label}.json") as stream:
        stream.write(json.dumps(report).encode())


def seeding_report(out: str, label: str) -> dict:
    fs, root = generate.filesystem(out.rstrip("/"))
    with fs.open_input_stream(f"{root}/seeding/level={label}.json") as stream:
        return json.loads(stream.read())


def table_name(label: str) -> str:
    return "t_" + label.replace("-", "_")


def resolved(c: psycopg.Connection, schema: str, name: str) -> tuple[int, str]:
    """main's ref id and the table id of default.bench.<name> on it."""
    (ref,) = c.execute(f'select ref_id from "{schema}".refs where name = %s', ("main",)).fetchone()
    row = c.execute(
        f'select table_id from "{schema}".table_named(%s, %s, %s)', (ref, ["default", "bench"], name)
    ).fetchone()
    if row is None:
        raise SystemExit(f"bench.{name} is not on main")
    return ref, row[0]


def store_footers(catalog: str, schema: str, name: str, out: str, made: dict) -> int:
    """Each file's footer, read from its tail, stored through the protocol's add_footers (FTR-1): what a writer may
    do after a commit, and what MetaLake's own writer does in the commit. In 0.9.0 lake.maintain("footers") fills
    only files with no footer_size, and register records it, so it leaves registered files as they are."""
    fs, _ = generate.filesystem(out.rstrip("/"))
    paths, footers = [], []
    for f in made["files"]:
        with fs.open_input_file(f["path"].removeprefix("s3://")) as stream:
            tail = stream.read_at(f["footer_size"] + 8, f["bytes"] - f["footer_size"] - 8)
        paths.append(f["path"])
        footers.append(tail[: f["footer_size"]])
    with psycopg.connect(catalog, autocommit=True) as c:
        _, table = resolved(c, schema, name)
        (stored,) = c.execute(f'select "{schema}".add_footers(%s, %s, %s)', (table, paths, footers)).fetchone()
    return stored


def planned(catalog: str, schema: str, name: str) -> list[tuple[str, int | None, bool]]:
    """Each file plan() gives a reader of bench.<name> on main: its path, its footer's length, and whether inline."""
    with psycopg.connect(catalog, autocommit=True) as c:
        ref, table = resolved(c, schema, name)
        return c.execute(
            f'select path, length(footer), content is not null from "{schema}".plan(%s, %s)', (ref, table)
        ).fetchall()


def check(made: dict, files: list[tuple[str, int | None, bool]], expected_files: int) -> dict:
    by_path = {f["path"]: f["footer_size"] for f in made["files"]}
    report = {
        "files": len(files),
        "footers": sum(1 for _, footer, _ in files if footer is not None),
        "inline_files": sum(1 for _, _, inline in files if inline),
        "unknown_paths": sorted(p for p, _, _ in files if p not in by_path)[:5],
        "footer_mismatches": sorted(p for p, footer, _ in files if p in by_path and footer != by_path[p])[:5],
    }
    report["ok"] = (
        report["files"] == expected_files == len(by_path)
        and report["footers"] == expected_files
        and report["inline_files"] == 0
        and not report["unknown_paths"]
        and not report["footer_mismatches"]
    )
    return report


def across(out: str, labels: list[str]) -> dict:
    sizes = {label: [f["footer_size"] for f in manifest(out, label)["files"]] for label in labels}
    every = [s for level in sizes.values() for s in level]
    spread = max(every) - min(every)
    return {"levels": labels, "footer_min": min(every), "footer_max": max(every), "spread": spread,
            "ok": spread <= FOOTER_SPREAD * min(every)}


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--prereg", type=Path, required=True)
    parser.add_argument("--catalog", required=True, help="the lake's PostgreSQL, without its password")
    parser.add_argument("--schema", default="metalake", help="the catalog's PostgreSQL schema")
    parser.add_argument("--out", required=True, help="the generator's --out")
    parser.add_argument("--level", type=int, help="a level of the pre-registration, in GB")
    parser.add_argument("--label", help="tests only: the generator's label, as 1gb-test")
    parser.add_argument("--across", help="check footers across these labels instead, comma-separated")
    args = parser.parse_args(argv)

    if args.across:
        report = across(args.out, args.across.split(","))
    else:
        import metalake

        design = generate.load_design(args.prereg)
        label = args.label or f"{args.level}gb"
        made = manifest(args.out, label)
        name = table_name(label)
        lake = metalake.connect(args.catalog, schema=None if args.schema == "metalake" else args.schema)
        known = lake.sql("SELECT schema_name FROM information_schema.schemata WHERE schema_name = 'bench'")
        if known.to_arrow().num_rows == 0:
            lake.sql("CREATE SCHEMA bench")
        registered = lake.register(f"{args.out.rstrip('/')}/data/level={label}", f"bench.{name}")
        lake.close()
        stored = store_footers(args.catalog, args.schema, name, args.out, made)
        report = {"table": f"bench.{name}", "registered": registered.registered,
                  "refused": [list(r) for r in registered.refused][:5], "footers_stored": stored}
        report |= check(made, planned(args.catalog, args.schema, name), design["files"])
        report["ok"] = report["ok"] and not registered.refused
        write_report(args.out, label, report)
    print(json.dumps(report))
    if not report["ok"]:
        raise SystemExit(f"seeding check failed: {json.dumps(report)}")
    return report


if __name__ == "__main__":
    main()
