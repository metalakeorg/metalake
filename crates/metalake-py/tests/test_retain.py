"""Tests of the retention policy of a branch, and of its application in `maintain`."""

import datetime

import pytest

import metalake

pl = pytest.importorskip("polars")

ROWS = 200_000


@pytest.fixture(scope="module")
def directory(tmp_path_factory):
    directory = tmp_path_factory.mktemp("retain")
    yield directory
    metalake._cli(["metalake", "--lake", str(directory), "stop"])


@pytest.fixture(scope="module")
def lake(directory):
    made = metalake.init(directory / "lake")
    made.branch("kept")
    return made


def stored(directory):
    return set((directory / "lake" / "data").rglob("*.parquet"))


def big(start):
    return pl.DataFrame({"k": range(start, start + ROWS)})


def test_retain_policy(lake):
    assert lake.retain("kept", max_age="30d", min_snapshots=10) is None
    lake.retain("kept", max_age=datetime.timedelta(days=30))
    lake.retain("kept", min_seq=1)


def test_retain_requires_policy(lake):
    with pytest.raises(metalake.UsageError, match="missing retention criterion"):
        lake.retain("kept")


def test_invalid_age_raises(lake):
    with pytest.raises(metalake.UsageError, match="malformed duration: value soon"):
        lake.retain("kept", max_age="soon")
    with pytest.raises(metalake.UsageError, match="malformed duration"):
        lake.grace("é")
    with pytest.raises(TypeError):
        lake.retain("kept", max_age=3)


def test_missing_ref_raises(lake):
    with pytest.raises(metalake.MetaLakeError, match="ref nobody not found"):
        lake.retain("nobody", max_age="1d")


def test_no_policy_preserves_objects(lake, directory):
    lake.sql("create table nothing_goes (k bigint)")
    t = lake.table("nothing_goes")
    t.append(big(0))
    t.overwrite(big(ROWS))
    before = stored(directory)
    lake.grace("0s")
    lake.maintain()
    assert stored(directory) >= before


def test_policy_removes_objects(lake, directory):
    lake.sql("create table let_go (k bigint)")
    t = lake.table("let_go")
    t.append(big(0))
    old = stored(directory)
    point = t.overwrite(big(ROWS)).commit
    new = stored(directory) - old
    assert new

    lake.grace("0s")
    lake.retain("main", min_seq=point, min_snapshots=1)
    lake.retain("kept", min_seq=point, min_snapshots=1)
    lake.maintain()

    after = stored(directory)
    assert new <= after, "what is kept stays"
    assert len(after) < len(old | new), "what was let go is gone"
    assert pl.DataFrame(lake.sql("select count(*) as n from let_go"))["n"][0] == ROWS
