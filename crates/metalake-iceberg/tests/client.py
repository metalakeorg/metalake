"""Runs PyIceberg on the Iceberg REST server, and prints the results as JSON for the `c12_client`, `c12_read` and
`c16_prune` tests."""

import json
import sys
import urllib.request

import pyarrow
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import (
    NamespaceAlreadyExistsError,
    NamespaceNotEmptyError,
    NoSuchNamespaceError,
    NoSuchTableError,
    TableAlreadyExistsError,
)
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType


class LocalIO(PyArrowFileIO):
    """FileIO that converts local URLs to paths. PyArrow does not parse local URLs correctly on Windows."""

    @staticmethod
    def parse_location(location, properties=None):
        path = location.removeprefix("file://")
        return "file", "", path[1:] if path[2:3] == ":" else path


def connect(uri):
    return load_catalog("metalake", **{"type": "rest", "uri": uri, "py-io-impl": "client.LocalIO"})


def namespaces(uri):
    catalog = connect(uri)
    said = {"top": sorted(catalog.list_namespaces()), "under_db": sorted(catalog.list_namespaces("db"))}
    try:
        catalog.list_namespaces("nowhere")
        said["nowhere"] = "answered"
    except NoSuchNamespaceError as refused:
        said["nowhere"] = str(refused)
    return said


def read(uri):
    catalog = connect(uri)
    table = catalog.load_table("db.plain")
    manifests = table.current_snapshot().manifests(table.io)
    entries = [entry for manifest in manifests for entry in manifest.fetch_manifest_entry(table.io)]
    said = {
        "entries": sorted((entry.status.name, entry.sequence_number) for entry in entries),
        "current": table.current_snapshot().snapshot_id,
        "tables": sorted(catalog.list_tables("db")),
        "rows": sorted(row["k"] for row in table.scan().to_arrow().to_pylist()),
        "planned": len(list(table.scan().plan_files())),
        "pruned": len(list(table.scan(row_filter="k >= 100").plan_files())),
        "inline": table.refresh().scan().to_arrow().num_rows,
        "small": catalog.load_table("db.small").scan().to_arrow().num_rows,
        "history": len(table.metadata.snapshots),
        "metadata": json.load(urllib.request.urlopen(f"{uri}/v1/namespaces/db/tables/plain"))["metadata"],
    }
    try:
        catalog.load_table("db.nowhere")
        said["nowhere"] = "answered"
    except NoSuchTableError as refused:
        said["nowhere"] = str(refused)
    return said


def rows(uri):
    table = connect(uri).load_table("db.plain")
    return {"rows": sorted(row["k"] for row in table.scan().to_arrow().to_pylist())}


def as_of(uri):
    """Reads the table at each timestamp of its `snapshot-log`, and one millisecond before it. Returns the snapshot of
    each timestamp, by the Iceberg rule, and its rows."""
    table = connect(uri).load_table("db.plain")
    said = []
    for entry in table.metadata.snapshot_log:
        for at in (entry.timestamp_ms - 1, entry.timestamp_ms):
            snapshot = table.snapshot_as_of_timestamp(at)
            rows = None if snapshot is None else sorted(
                row["k"] for row in table.scan(snapshot_id=snapshot.snapshot_id).to_arrow().to_pylist())
            said.append({"at": at, "snapshot": None if snapshot is None else snapshot.snapshot_id, "rows": rows})
    return said


def append(uri):
    table = connect(uri).load_table("db.plain")
    before = table.current_snapshot().snapshot_id
    table.append(pyarrow.Table.from_pylist([{"k": 7}, {"k": 8}], schema=table.schema().as_arrow()), snapshot_properties={"job": "7"})
    current = table.current_snapshot()
    reread = connect(uri).load_table("db.plain")
    summary = reread.current_snapshot().summary
    return {
        "kept": {key: summary.get(key) for key in ("job", "total-records")},
        "before": before,
        "after": current.snapshot_id,
        "reread": reread.current_snapshot().snapshot_id,
        "metadata_exists": reread.io.new_input(reread.metadata_location).exists(),
        "rows": sorted(row["k"] for row in reread.scan().to_arrow().to_pylist()),
    }


def manifests(uri):
    table = connect(uri).load_table("db.evolved")
    current = table.current_snapshot()
    listed = current.manifests(table.io)
    shown = [
        [m.partition_spec_id, m.added_files_count, m.existing_files_count, m.added_snapshot_id == current.snapshot_id]
        for m in listed
    ]
    rows = lambda name: sorted(row["k"] for row in connect(uri).load_table(name).scan().to_arrow().to_pylist())
    return {
        "manifests": sorted(shown),
        "merged": rows("db.merged"),
        "removed": rows("db.removed"),
        "evolved": rows("db.evolved"),
    }


def rolled(uri):
    table = connect(uri).load_table("db.rolled")
    shape = table.schema().as_arrow()
    for k in range(105):
        table.append(pyarrow.Table.from_pylist([{"k": k}], schema=shape))
        if k == 98:
            before = table.current_snapshot().snapshot_id
    reread = connect(uri).load_table("db.rolled")
    listed = reread.current_snapshot().manifests(reread.io)
    entries = [entry for m in listed for entry in m.fetch_manifest_entry(reread.io) if m.existing_files_count]
    keys = lambda scan: sorted(row["k"] for row in scan.to_arrow().to_pylist())
    return {
        "counts": sorted([m.added_files_count, m.existing_files_count] for m in listed),
        "statuses": sorted({entry.status.name for entry in entries}),
        "sequences": len({entry.sequence_number for entry in entries}),
        "rows": keys(reread.scan()),
        "before": keys(reread.scan(snapshot_id=before)),
    }


def rows_of(table, keys):
    return pyarrow.Table.from_pylist([{"k": k} for k in keys], schema=table.schema().as_arrow())


def retry(uri):
    """Tests the retry of a commit after a 409 response. PyIceberg rebases the commit, with the same snapshot ID."""
    catalog = connect(uri)
    session, post = catalog._session, catalog._session.post
    sent = []

    def recording(url, data=None, **kwargs):
        response = post(url, data=data, **kwargs)
        sent.append((url, data, kwargs.get("headers"), response.status_code))
        return response

    def resend(body=None):
        url, data, headers, _ = sent[-1]
        return post(url, data=body or data, headers=headers).status_code

    def proposed(data):
        return json.loads(data)["updates"][0]["snapshot"]["snapshot-id"]

    head = lambda: catalog.load_table("db.plain").current_snapshot().snapshot_id
    first, second = catalog.load_table("db.plain"), catalog.load_table("db.plain")
    first.append(rows_of(first, [10]))
    session.post = recording
    second.append(rows_of(second, [11]))
    session.post = post
    statuses = [status for _, _, _, status in sent]
    same_id = proposed(sent[0][1]) == proposed(sent[-1][1])

    at = head()
    repeated = resend()
    unchanged = head() == at

    later = catalog.load_table("db.plain")
    later.append(rows_of(later, [12]))
    moved = head()
    stale = resend()
    stale_unchanged = head() == moved

    other = json.loads(sent[-1][1])
    other["updates"][0]["snapshot"]["snapshot-id"] += 1
    other["updates"][1]["snapshot-id"] += 1
    other = json.dumps(other)
    return {
        "statuses": statuses,
        "same_id": same_id,
        "repeated": repeated,
        "unchanged": unchanged,
        "stale": stale,
        "stale_unchanged": stale_unchanged,
        "conflicts": [resend(other), resend(other)],
        "rows": sorted(row["k"] for row in catalog.load_table("db.plain").scan().to_arrow().to_pylist()),
    }


def lifecycle(uri):
    """Runs all the catalog changes of a client, on an empty catalog."""
    catalog = connect(uri)
    said = {}
    keys = lambda table: sorted(row["k"] for row in table.scan().to_arrow().to_pylist())

    catalog.create_namespace("flow", {"owner": "a"})
    said["namespace_exists"] = catalog.namespace_exists("flow")
    said["namespace_missing"] = catalog.namespace_exists("nowhere")
    summary = catalog.update_namespace_properties("flow", {"owner"}, {"team": "b"})
    said["namespace_summary"] = [sorted(summary.removed), sorted(summary.updated), sorted(summary.missing)]
    said["namespace_properties"] = catalog.load_namespace_properties("flow")
    try:
        catalog.create_namespace("flow")
        said["namespace_again"] = "created"
    except NamespaceAlreadyExistsError:
        said["namespace_again"] = "refused"

    schema = Schema(NestedField(1, "k", LongType(), required=False), NestedField(2, "s", StringType(), required=False))
    table = catalog.create_table("flow.t", schema, properties={"a": "1"})
    said["table_exists"] = catalog.table_exists("flow.t")
    try:
        catalog.create_table("flow.t", schema)
        said["table_again"] = "created"
    except TableAlreadyExistsError:
        said["table_again"] = "refused"

    data = lambda rows: pyarrow.Table.from_pylist(
        [{"k": k, "s": str(k)} for k in rows], schema=table.schema().as_arrow()
    )
    table.append(data([1, 2, 3]))
    said["appended"] = keys(table)
    table.overwrite(data([7, 8]), overwrite_filter="k = 2")
    said["overwritten"] = keys(catalog.load_table("flow.t"))
    table = catalog.load_table("flow.t")
    table.delete("k = 3")
    said["deleted"] = keys(catalog.load_table("flow.t"))
    table = catalog.load_table("flow.t")
    table.overwrite(data([9]))
    said["replaced"] = keys(catalog.load_table("flow.t"))

    with catalog.load_table("flow.t").transaction() as transaction:
        transaction.set_properties(b="2")
        transaction.remove_properties("a")
    said["properties"] = {
        k: v for k, v in catalog.load_table("flow.t").properties.items() if not k.startswith("write.")
    }

    staged = catalog.create_table_transaction("flow.staged", schema)
    staged.append(pyarrow.Table.from_pylist([{"k": 5, "s": "5"}], schema=schema.as_arrow()))
    staged.commit_transaction()
    said["staged"] = keys(catalog.load_table("flow.staged"))

    catalog.rename_table("flow.staged", "flow.moved")
    said["renamed"] = sorted(name for _, name in catalog.list_tables("flow"))
    said["moved"] = keys(catalog.load_table("flow.moved"))

    body = {"table-changes": [
        {"identifier": {"namespace": ["flow"], "name": name}, "requirements": [],
         "updates": [{"action": "set-properties", "updates": {"both": "yes"}}]}
        for name in ("t", "moved")
    ]}
    request = urllib.request.Request(f"{uri}/v1/transactions/commit", json.dumps(body).encode(), method="POST")
    said["transaction"] = urllib.request.urlopen(request).status
    said["both"] = [catalog.load_table(f"flow.{n}").properties.get("both") for n in ("t", "moved")]

    try:
        catalog.drop_namespace("flow")
        said["not_empty"] = "dropped"
    except NamespaceNotEmptyError:
        said["not_empty"] = "refused"
    catalog.drop_table("flow.moved")
    catalog.purge_table("flow.t")
    said["dropped"] = catalog.table_exists("flow.t")
    catalog.drop_namespace("flow")
    said["namespace_dropped"] = catalog.namespace_exists("flow")
    return said


def wide(uri):
    catalog = connect(uri)
    table = catalog.load_table("db.wide")
    keys = lambda scan: sorted(row["k"] for row in scan.to_arrow().to_pylist())
    return {
        "main": keys(table.scan()),
        "branch": keys(table.scan(snapshot_id=table.metadata.refs["b"].snapshot_id)),
        "pruned": len(list(table.scan(row_filter="k >= 10").plan_files())),
        "files": len(list(table.scan().plan_files())),
        "deletes": sorted(len(task.delete_files) for task in table.scan().plan_files()),
        "schemas": len(table.metadata.schemas),
        "columns": [field.name for field in table.schema().fields],
        "metadata": json.load(urllib.request.urlopen(f"{uri}/v1/namespaces/db/tables/wide"))["metadata"],
    }


if __name__ == "__main__":
    print(json.dumps({"namespaces": namespaces, "read": read, "rows": rows, "wide": wide, "as_of": as_of, "append": append, "retry": retry, "lifecycle": lifecycle, "manifests": manifests, "rolled": rolled}[sys.argv[1]](sys.argv[2])))
