from __future__ import annotations

import argparse
import json
import math
import re
from pathlib import Path

import pyarrow.ipc as ipc

TOLERANCE = 1e-9


def rows_of(path: Path) -> list[tuple]:
    with ipc.open_file(path) as reader:
        table = reader.read_all()
    columns = [column.to_pylist() for column in table.columns]
    return list(zip(*columns)) if columns else []


def order_key(row: tuple) -> tuple:
    exact = tuple((v is None, "" if v is None else str(v)) for v in row if not isinstance(v, float))
    return exact, tuple(v for v in row if isinstance(v, float))


def same_value(a, b) -> bool:
    if isinstance(a, float) and isinstance(b, float):
        return (math.isnan(a) and math.isnan(b)) or math.isclose(a, b, rel_tol=TOLERANCE)
    return a == b


def difference(a: list[tuple], b: list[tuple]) -> str | None:
    if len(a) != len(b):
        return f"{len(a)} rows against {len(b)}"
    for left, right in zip(sorted(a, key=order_key), sorted(b, key=order_key)):
        if len(left) != len(right) or not all(map(same_value, left, right)):
            return f"{left} against {right}"[:400]
    return None


JOIN = re.compile(r"^\s*(\w*Join\w*)(?:: (.*))?$")
TABLE = re.compile(r"metalake=(\w+)|/data/(\w+)/")


def shape(plan: str) -> str:
    root: list = []
    stack: list[tuple[int, list]] = [(-1, root)]
    for line in plan.splitlines():
        if not line.strip():
            continue
        depth = len(line) - len(line.lstrip())
        while stack[-1][0] >= depth:
            stack.pop()
        parent = stack[-1][1]
        join, table = JOIN.match(line), TABLE.search(line)
        if join:
            kind = re.search(r"join_type=(\w+)", join.group(2) or "")
            children: list = []
            parent.append((join.group(1) + (f":{kind.group(1)}" if kind else ""), children))
            stack.append((depth, children))
        elif table:
            named = re.search(r"metalake=(\w+)", line)
            parent.append((named.group(1) if named else table.group(2), None))
    return ", ".join(map(written, root))


def written(node: tuple) -> str:
    name, children = node
    return name if children is None else f"{name}({', '.join(map(written, children))})"


def compare(kind: str, a: Path, b: Path) -> dict:
    suffix = {"results": ".arrow", "plans": ".txt"}[kind]
    names = {side: {p.stem for p in directory.glob(f"*{suffix}")} for side, directory in (("A", a), ("B", b))}
    differ, empty = {}, []
    for name in sorted(names["A"] & names["B"], key=lambda n: [int(x) for x in re.findall(r"\d+", n)]):
        left, right = a / f"{name}{suffix}", b / f"{name}{suffix}"
        if kind == "results":
            rows = rows_of(left)
            found = difference(rows, rows_of(right))
            if not rows:
                empty.append(name)
        else:
            shapes = [shape(p.read_text(encoding="utf-8")) for p in (left, right)]
            found = None if shapes[0] == shapes[1] else shapes
        if found:
            differ[name] = found
    report = {"compared": len(names["A"] & names["B"]), "missing_in_a": sorted(names["B"] - names["A"]),
              "missing_in_b": sorted(names["A"] - names["B"]), "differ": differ}
    if kind == "results":
        report["empty"] = empty
    return report


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description="Compares the answers and the plans of the two cases of Q7.")
    parser.add_argument("kind", choices=["results", "plans"])
    parser.add_argument("a", type=Path)
    parser.add_argument("b", type=Path)
    args = parser.parse_args(argv)
    report = compare(args.kind, args.a, args.b)
    print(json.dumps(report), flush=True)
    if report["missing_in_a"] or report["missing_in_b"] or (args.kind == "results" and report["differ"]):
        raise SystemExit(1)
    return report


if __name__ == "__main__":
    main()
