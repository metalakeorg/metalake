//! A table's partitioning evolved in SQL, end to end on the tests' Postgres: an unpartitioned table (spec 0) partitioned
//! by `month(ts)` (spec 1), then by `day(ts)` (spec 2), by Iceberg's `ALTER TABLE … PARTITION FIELD`; the files written
//! under each spec keep it, and all are read as one table (TBL-3).

use std::sync::atomic::{AtomicU32, Ordering};

use datafusion::arrow::util::pretty::pretty_format_batches;
use futures_util::TryStreamExt;
use metalake::{Catalog, CatalogConfig, Scan};
use metalake_client::{Error, Lake, Session};
use serde_json::json;

fn url() -> String {
    std::env::var("DATABASE_URL").expect("DATABASE_URL: run CRATE=metalake-client bash sql/test.sh")
}

/// What a text answers, as a table.
async fn sql(session: &Session, text: &str) -> String {
    let prepared = session.run(text).await.unwrap_or_else(|e| panic!("{text}: {e}"));
    let batches: Vec<_> = prepared.read().unwrap().try_collect().await.unwrap();
    pretty_format_batches(&batches).unwrap().to_string()
}

/// The error a text is refused with.
async fn refused(session: &Session, text: &str) -> Error {
    match session.run(text).await {
        Ok(_) => panic!("{text}: not refused"),
        Err(e) => e,
    }
}

#[tokio::test]
async fn month_to_day_in_sql() {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let schema = format!(
        "partitions_sql_{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let dir = std::env::temp_dir().join(&schema);
    let data = dir.join("data");
    let lake = Lake::create(
        &url(),
        Some(&data.to_string_lossy()),
        Some(&schema),
        Some(&dir),
        Some(2),
    )
    .await
    .expect("a lake");
    let session = Session::new(&lake).await.unwrap();
    sql(
        &session,
        "create schema demo; create table demo.e (k bigint, ts timestamp);
         alter table demo.e add partition field months(ts);
         insert into demo.e values (1, timestamp '2026-01-15 10:00:00'), (2, timestamp '2026-02-15 10:00:00');
         alter table demo.e replace partition field months(ts) with days(ts);
         insert into demo.e values (3, timestamp '2026-03-01 10:00:00'), (4, timestamp '2026-03-02 10:00:00')",
    )
    .await;

    let catalog = Catalog::connect(CatalogConfig::new(url(), &schema)).await.unwrap();
    let table = catalog
        .branch("main")
        .await
        .unwrap()
        .table(&["default", "demo"], "e")
        .await
        .unwrap();
    assert_eq!(table.spec_id(), Some(2), "spec 1 by months(ts), spec 2 by days(ts)");
    assert_eq!(table.specs()[&1][0]["transform"], "month");
    assert_eq!(
        table.specs()[&2],
        json!([{"source_ids": [2], "field_id": 1001, "name": "ts_day", "transform": "day"}])
    );
    let tasks: Vec<_> = Scan::new(&catalog, &table)
        .plan()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut specs: Vec<i32> = tasks.iter().map(|t| t.spec_id).collect();
    specs.sort();
    assert_eq!(specs, [1, 1, 2, 2], "the files written before keep their spec");

    let all = sql(&session, "select k from demo.e order by k").await;
    assert!(
        ["| 1 |", "| 2 |", "| 3 |", "| 4 |"].iter().all(|k| all.contains(k)),
        "{all}"
    );
    let one =
        "select k from demo.e where ts >= timestamp '2026-02-15 00:00:00' and ts < timestamp '2026-03-02 00:00:00'";
    let read = sql(&session, one).await;
    assert!(
        read.contains("| 2 |") && read.contains("| 3 |") && !read.contains("| 4 |"),
        "{read}"
    );

    // Refused as Iceberg refuses them, and nothing changes.
    let redundant = refused(&session, "alter table demo.e add partition field hours(ts)").await;
    let r = redundant.report.as_ref().expect("a condition");
    assert_eq!(r.condition().name(), "DUPLICATE_TIME_TRANSFORM");
    assert_eq!(r.param("column").as_deref(), Some("ts"));
    let missing = refused(&session, "alter table demo.e drop partition field ts_month").await;
    let r = missing.report.as_ref().expect("a condition");
    assert_eq!(r.condition().name(), "PARTITION_FIELD_NOT_FOUND");
    let wrong = refused(&session, "alter table demo.e add partition field truncate(4, ts)").await;
    let r = wrong.report.as_ref().expect("a condition");
    assert_eq!(r.condition().name(), "INVALID_PARTITION_FIELD.TRANSFORM_TYPE_MISMATCH");
    assert_eq!(r.param("column").as_deref(), Some("ts"));
    let table = catalog
        .branch("main")
        .await
        .unwrap()
        .table(&["default", "demo"], "e")
        .await
        .unwrap();
    assert_eq!(table.spec_id(), Some(2));

    // Dropped by its name, the table is unpartitioned from then on; Hive's partition statements stay DataFusion's.
    sql(&session, "alter table demo.e drop partition field ts_day").await;
    let table = catalog
        .branch("main")
        .await
        .unwrap()
        .table(&["default", "demo"], "e")
        .await
        .unwrap();
    assert_eq!(table.specs()[&table.spec_id().unwrap()], json!([]));
    assert!(
        !refused(&session, "alter table demo.e add partition (ts = 1)")
            .await
            .message
            .contains("PARTITION FIELD")
    );
    lake.close();
}
