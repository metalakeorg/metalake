"""Q7's load phase at a tiny scale: the generation on a local directory, and the load on a stand-in for AWS.

The load is skipped unless Q7_CATALOG and Q7_OUT name a PostgreSQL and an s3:// prefix.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

import seed

PREREG = Path(__file__).parent / "preregistration.toml"
TINY = ["--prereg", str(PREREG), "--scale-factor", "0.01", "--memory", "1GB"]


@pytest.fixture(scope="module")
def made(tmp_path_factory):
    root = tmp_path_factory.mktemp("q7")
    arguments = ["generate", *TINY, "--out", str(root / "out"), "--work", str(root / "work")]
    return root, arguments, seed.main(arguments)


def test_generates_the_24_tables(made):
    _, _, report = made
    assert report["ok"] and report["generated"]
    assert report["tables"] == 24


def test_second_run_checks_and_keeps(made):
    _, arguments, _ = made
    again = seed.main(arguments)
    assert again["ok"] and not again["generated"]


def test_another_design_is_refused(made):
    root, arguments, _ = made
    other = [a if a != "0.01" else "0.02" for a in arguments]
    with pytest.raises(SystemExit, match="another design"):
        seed.main(other)


def test_an_object_that_differs_or_does_not_belong_is_found(made):
    root, _, _ = made
    fs, out = seed.filesystem(str(root / "out"))
    tables = seed.read_manifest(out)["tables"]
    assert seed.stored_problems(fs, f"{out}/data", tables) == []
    extra = Path(out) / "data" / "item" / "extra.parquet"
    extra.write_bytes(b"x")
    try:
        assert len(seed.stored_problems(fs, f"{out}/data", tables)) == 1
    finally:
        extra.unlink()


def test_lost_rows_and_long_footers_are_found():
    file = {"name": "a", "rows": 9, "footer_size": 100, "bytes": 1}
    assert seed.local_problems({"t": {"rows": 9, "files": [file]}}, 1) == []
    assert len(seed.local_problems({"t": {"rows": 10, "files": [file]}}, 1)) == 1
    assert len(seed.local_problems({"t": {"rows": 9, "files": [file | {"footer_size": 65_537}]}}, 1)) == 1
    assert len(seed.local_problems({"t": {"rows": 9, "files": [file]}}, 24)) == 1


@pytest.mark.skipif("Q7_CATALOG" not in os.environ, reason="no stand-in for AWS")
def test_load(tmp_path):
    import metalake

    out, catalog = os.environ["Q7_OUT"], os.environ["Q7_CATALOG"]
    seed.main(["generate", *TINY, "--out", out, "--work", str(tmp_path)])
    os.chdir(tmp_path)
    metalake.init(catalog, f"{out}/warehouse").close()
    report = seed.main(["load", "--prereg", str(PREREG), "--out", out, "--catalog", catalog])
    assert report["ok"]
    assert seed.main(["load", "--prereg", str(PREREG), "--out", out, "--catalog", catalog])["ok"]
