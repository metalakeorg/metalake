"""Tests of `lake.on` with an earlier commit.

The session reads all the tables as of `"main@1234"`, as after `USE BRANCH main AS OF 1234`, and is read-only. If the
commit is not valid or the branch does not exist, the call fails and the session keeps its current branch.
"""

import pytest

import metalake

pyarrow = pytest.importorskip("pyarrow")


@pytest.fixture(scope="module")
def directory(tmp_path_factory):
    directory = tmp_path_factory.mktemp("on_point")
    yield directory
    metalake._cli(["metalake", "--lake", str(directory / "lake"), "stop"])


@pytest.fixture(scope="module")
def lake(directory):
    lake = metalake.init(directory / "lake")
    lake.sql("create schema demo; create table demo.t (k bigint); create table demo.u (k bigint)")
    lake.sql("insert into demo.t values (1), (2); insert into demo.u values (1)")
    yield lake
    lake.on("main")


def counts(lake):
    sql = "select (select count(*) from demo.t) as t, (select count(*) from demo.u) as u"
    return lake.sql(sql).to_arrow().to_pylist()[0]


def test_on_a_point_reads_every_table_as_of_it(lake):
    mark = lake.log("main", limit=1)[0].seq
    then = counts(lake)
    lake.sql("insert into demo.t values (3); insert into demo.u values (2)")
    now = counts(lake)

    lake.on(f"main@{mark}")
    try:
        assert lake.ref == f"main@{mark}"
        assert counts(lake) == then, "both tables, at the same commit"
        lake.sql(f"use branch main as of {mark}")
        assert counts(lake) == then, "as USE BRANCH main AS OF reads it"
    finally:
        lake.on("main")
    assert counts(lake) == now


def test_on_a_point_takes_no_write(lake):
    mark = lake.log("main", limit=1)[0].seq
    before = counts(lake)
    lake.on(f"main@{mark}")
    try:
        with pytest.raises(metalake.MetaLakeError, match="past"):
            lake.sql("insert into demo.t values (9)")
        with pytest.raises(metalake.MetaLakeError, match="past"):
            lake.table("demo.t").append(pyarrow.table({"k": [9]}))
    finally:
        lake.on("main")
    assert counts(lake) == before


def test_information_schema_at_a_point_lists_what_the_ref_saw_then(lake):
    mark = lake.log("main", limit=1)[0].seq
    lake.sql("create table demo.later (k bigint)")
    sql = "select table_name from information_schema.tables where table_schema = 'demo' order by table_name"
    lake.on(f"main@{mark}")
    try:
        assert [r["table_name"] for r in lake.sql(sql).to_arrow().to_pylist()] == ["t", "u"]
        lake.refresh()
        assert [r["table_name"] for r in lake.sql(sql).to_arrow().to_pylist()] == ["t", "u"], "a refresh keeps it"
    finally:
        lake.on("main")
    assert "later" in [r["table_name"] for r in lake.sql(sql).to_arrow().to_pylist()]


def test_information_schema_at_a_point_lists_a_schema_with_no_table_then(lake):
    lake.sql("create schema bare")
    mark = lake.log("main", limit=1)[0].seq
    lake.sql("create table bare.t (k bigint)")
    sql = "select schema_name from information_schema.schemata where schema_name = 'bare'"
    tables = "select table_name from information_schema.tables where table_schema = 'bare'"
    lake.on(f"main@{mark}")
    try:
        assert [r["schema_name"] for r in lake.sql(sql).to_arrow().to_pylist()] == ["bare"]
        assert lake.sql(tables).to_arrow().to_pylist() == []
    finally:
        lake.on("main")


def test_a_point_past_the_last_commit_lists_the_commits_made_up_to_it_since(lake):
    point = lake.log("main", limit=1)[0].seq + 2
    sql = "select table_name from information_schema.tables where table_schema = 'demo'"
    lake.on(f"main@{point}")
    try:
        assert "ahead" not in [r["table_name"] for r in lake.sql(sql).to_arrow().to_pylist()]
    finally:
        lake.on("main")
    lake.sql("create table demo.ahead (k bigint); insert into demo.ahead values (7)")
    assert lake.log("main", limit=1)[0].seq <= point, "both commits are at or below the point"
    lake.on(f"main@{point}")
    try:
        assert "ahead" in [r["table_name"] for r in lake.sql(sql).to_arrow().to_pylist()]
        assert lake.sql("select k from demo.ahead").to_arrow().to_pylist() == [{"k": 7}]
    finally:
        lake.on("main")


def test_a_ref_named_with_at_is_refused(lake):
    """`@` separates the branch from the commit (BR-4), and a branch name cannot contain it. Otherwise, `main@N` would
    refer both to a branch and to a commit of `main`."""
    mark = lake.log("main", limit=1)[0].seq
    for create in (lake.branch, lake.tag):
        with pytest.raises(metalake.errors.lookup("INVALID_REF_NAME")):
            create(f"main@{mark}")
    with pytest.raises(metalake.errors.lookup("INVALID_REF_NAME")):
        lake.sql('create branch "team@prod"')
    assert not [r for r in lake.refs() if "@" in r.name]


def test_a_point_that_is_none_changes_nothing(lake):
    with pytest.raises(metalake.UsageError, match=r"malformed point \(ref point\): value soon"):
        lake.on("main@soon")
    with pytest.raises(metalake.UsageError, match="ref nothing@1 not found"):
        lake.on("nothing@1")
    assert lake.ref == "main"


def test_the_engines_lake_iceberg_connected_take_no_point(lake):
    pytest.importorskip("duckdb")
    mark = lake.log("main", limit=1)[0].seq
    lake.iceberg.duckdb()
    with pytest.raises(metalake.UsageError, match="cannot move to point with engines"):
        lake.on(f"main@{mark}")
    assert lake.ref == "main"
