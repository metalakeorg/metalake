"""The generator's properties, on small levels in local directories: determinism, size, constant footers, sums."""

from __future__ import annotations

import math
from pathlib import Path

import pytest
from datafusion import SessionContext

import generate

PREREG = Path(__file__).with_name("preregistration.toml")
SMALL, LARGER = 20_000_000, 200_000_000  # files of 20 and 200 kB: above the fixed cost of a file


def run(tmp: Path, name: str, target: int, level: int = 1) -> dict:
    out, work = tmp / name / "out", tmp / name / "work"
    return generate.main(
        ["--prereg", str(PREREG), "--level", str(level), "--out", str(out), "--work", str(work),
         "--jobs", "4", "--target-bytes", str(target)]
    )


@pytest.fixture(scope="module")
def small(tmp_path_factory) -> dict:
    return run(tmp_path_factory.mktemp("gen"), "a", SMALL)


def test_same_files_byte_for_byte(small, tmp_path):
    again = run(tmp_path, "b", SMALL)
    assert [f["sha256"] for f in again["files"]] == [f["sha256"] for f in small["files"]]
    assert again["expected"] == small["expected"]


def test_metadata_as_registered(small):
    design = generate.load_design(PREREG)
    assert len(small["files"]) == design["files"]
    assert {f["rows"] for f in small["files"]} == {small["plan"]["rows_per_file"]}


def test_size_on_target(small, tmp_path):
    larger = run(tmp_path, "c", LARGER)
    for manifest in (small, larger):
        assert abs(manifest["bytes"] - manifest["target_bytes"]) / manifest["target_bytes"] <= 0.02


def test_footers_constant_across_levels(small, tmp_path):
    larger = run(tmp_path, "d", LARGER)
    sizes = [f["footer_size"] for f in small["files"]] + [f["footer_size"] for f in larger["files"]]
    assert max(sizes) - min(sizes) <= 64


def test_sums_as_datafusion_reads_them(small):
    ctx = SessionContext()
    directory = str(Path(small["files"][0]["path"]).parent)
    ctx.register_parquet("t", directory)
    row = ctx.sql("SELECT sum(id), sum(x), sum(y), sum(length(s)) FROM t").to_pylist()[0]
    sum_id, sum_x, sum_y, sum_length = row.values()
    expected = small["expected"]
    assert (sum_id, sum_y, sum_length) == (expected["sum_id"], expected["sum_y"], expected["sum_length_s"])
    assert math.isclose(sum_x, expected["sum_x"], rel_tol=1e-9)
