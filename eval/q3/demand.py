"""Q3's demand, from Redset (Amazon Redshift, PVLDB 17, 2024), as the pre-registration's [demand] counts it: every
cluster of the trace as one lake on one catalog. DuckDB reads only the columns it needs, from the public files over
HTTPS; nothing is downloaded whole.

    python demand.py [full|sample] [out.json]

A query reaching the catalog is one that the result cache did not answer and that touches a table. It plans once per
distinct table it reads, and once more if it reads external tables, which Redset counts as accesses and names by no
id; it commits once if it writes a table and was not aborted, however many tables it writes.
"""

from __future__ import annotations

import json
import sys
import tempfile
import urllib.request
from pathlib import Path

import duckdb

BASE = "https://s3.amazonaws.com/redshift-downloads/redset"
FILES = {"full": "full.parquet", "sample": "sample_0.001.parquet"}
KINDS = ("provisioned", "serverless")


def source(which: str) -> dict[str, str]:
    return {kind: f"{BASE}/{kind}/{FILES[which]}" for kind in KINDS}


def identity(url: str) -> dict:
    """The file as served: its ETag and length, so the numbers name the bytes they came from."""
    with urllib.request.urlopen(urllib.request.Request(url, method="HEAD")) as r:
        return {"url": url, "etag": r.headers["ETag"].strip('"'), "bytes": int(r.headers["Content-Length"])}


QUERIES = """
create table q as
select cluster, ts, count(*) as n, sum(plans) as plans, sum(commits) as commits from (
select '{kind}:' || instance_id as cluster,
       date_trunc('second', arrival_timestamp) as ts,
       case when coalesce(read_table_ids, '') = '' then 0
            else len(list_distinct(string_split(read_table_ids, ','))) end
         + case when coalesce(num_external_tables_accessed, 0) > 0 then 1 else 0 end as plans,
       case when coalesce(write_table_ids, '') <> '' and not coalesce(was_aborted::boolean, false) then 1 else 0 end
         as commits
from read_parquet('{url}')
where not coalesce(was_cached::boolean, false)
  and (coalesce(read_table_ids, '') <> '' or coalesce(write_table_ids, '') <> ''
       or coalesce(num_external_tables_accessed, 0) > 0)
) group by cluster, ts
"""


def demand(urls: dict[str, str]) -> dict:
    # On disk, per cluster and second: the full trace is 4.4e8 queries, more than a laptop holds in memory.
    work = Path(tempfile.mkdtemp(prefix="redset-"))
    con = duckdb.connect(str(work / "redset.duckdb"))
    con.execute("install httpfs; load httpfs")
    first = True
    for kind, url in urls.items():
        select = QUERIES.format(kind=kind, url=url)
        con.execute(select if first else select.replace("create table q as", "insert into q"))
        first = False

    def one(sql: str) -> tuple:
        return con.execute(sql).fetchone()

    span = one("select min(ts), max(ts), sum(n), count(distinct cluster), sum(plans), sum(commits) from q")
    # The busiest minute of each measure on its own, and the busiest second for the reader.
    minute = "select date_trunc('minute', ts) m, sum({c}) n from q group by 1 order by n desc, m limit 1"
    second = "select ts, sum({c}) n from q group by 1 order by n desc, ts limit 1"
    plans_m, commits_m = one(minute.format(c="plans")), one(minute.format(c="commits"))
    plans_s, commits_s = one(second.format(c="plans")), one(second.format(c="commits"))
    # Each cluster's own busiest minute of plans; the 99th percentile over clusters.
    per_cluster = one("""
        select quantile_cont(n, 0.99), median(n), max(n) from (
          select cluster, max(n) / 60.0 n from (
            select cluster, date_trunc('minute', ts) m, sum(plans) n from q group by 1, 2) group by 1)
    """)
    return {
        "queries": span[2], "clusters": span[3], "from": str(span[0]), "to": str(span[1]),
        "plans": int(span[4]), "commits": int(span[5]),
        "plans_per_s": plans_m[1] / 60.0, "plans_busiest_minute": str(plans_m[0]),
        "commits_per_s": commits_m[1] / 60.0, "commits_busiest_minute": str(commits_m[0]),
        "per_cluster": per_cluster[0],
        "per_cluster_median": per_cluster[1], "per_cluster_max": per_cluster[2],
        "plans_busiest_second": {"at": str(plans_s[0]), "plans": int(plans_s[1])},
        "commits_busiest_second": {"at": str(commits_s[0]), "commits": int(commits_s[1])},
    }


def main(which: str, out: Path | None) -> None:
    urls = source(which)
    result = {"source": which, "files": [identity(u) for u in urls.values()], "duckdb": duckdb.__version__}
    result |= demand(urls)
    text = json.dumps(result, indent=2)
    print(text)
    if out:
        out.write_text(text + "\n", encoding="utf-8")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "full", Path(sys.argv[2]) if len(sys.argv) > 2 else None)
