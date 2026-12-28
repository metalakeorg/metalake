#[path = "../../metalake/tests/common/mod.rs"]
mod common;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, UInt64Type};
use arrow_schema::{DataType, Field, Schema};
use common::{fresh_schema, url};
use datafusion::prelude::SessionContext;
use metalake::{Catalog, CatalogConfig, Error, NewTable, Ref, Storage};
use metalake_datafusion::MetaLake;
use metalake_errors_transport::report::Report;

struct Lake {
    main: Ref,
    context: SessionContext,
}

async fn lake() -> Result<Lake, Box<dyn std::error::Error>> {
    let catalog = Catalog::init(
        CatalogConfig::new(url(), fresh_schema()).warehouse("memory:///wh"),
        None,
    )
    .await?;
    let main = catalog.branch("main").await?;
    let shape = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("n", DataType::Int32, true),
        Field::new("s", DataType::Utf8, true),
    ]);
    let table = |name| NewTable {
        namespace: &["workspace", "db"],
        name,
        schema: &shape,
        location: None,
        cluster_key: vec!["k"],
        partitioning: vec![],
        properties: vec![("inline.max-bytes", "0")],
    };
    let (tx, _) = main
        .transaction()
        .create_namespace(&["workspace"])
        .create_namespace(&["workspace", "db"])
        .create_table(table("t"))?;
    let (tx, _) = tx.create_table(table("changes"))?;
    tx.commit().await?;
    let context = MetaLake::new(catalog, Storage::in_memory()).await?.context()?;
    Ok(Lake { main, context })
}

impl Lake {
    async fn run(&self, sql: &str) -> Result<u64, Box<dyn std::error::Error>> {
        let batches = self.context.sql(sql).await?.collect().await?;
        Ok(batches[0].column(0).as_primitive::<UInt64Type>().value(0))
    }

    async fn rows(&self, table: &str) -> Result<Vec<(i64, i32)>, Box<dyn std::error::Error>> {
        let sql = format!("select k, cast(coalesce(n, -1) as int) as n from {table} order by k, n");
        let mut rows = Vec::new();
        for b in self.context.sql(&sql).await?.collect().await? {
            let k = b.column(0).as_primitive::<Int64Type>();
            let n = b.column(1).as_primitive::<Int32Type>();
            rows.extend(k.values().iter().copied().zip(n.values().iter().copied()));
        }
        Ok(rows)
    }
}

#[tokio::test]
async fn merge_into_single_commit() -> Result<(), Box<dyn std::error::Error>> {
    let lake = lake().await?;
    lake.run("insert into db.t values (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c')")
        .await?;
    lake.run("insert into db.t values (4, 40, 'd')").await?;
    let before = lake.main.table(&["workspace", "db"], "t").await?.snapshot_id().unwrap();
    lake.run("insert into db.changes values (1, 11, 'keep'), (2, 22, 'gone'), (5, 50, 'new'), (6, null, 'new')")
        .await?;

    let sql = "merge into db.t t using db.changes c on t.k = c.k
               when matched and c.s = 'gone' then delete
               when matched then update set n = t.n + c.n
               when not matched then insert (k, n) values (c.k, c.n)";
    assert_eq!(lake.run(sql).await?, 4);
    assert_eq!(lake.rows("db.t").await?, [(1, 21), (3, 30), (4, 40), (5, 50), (6, -1)]);
    let inserted = lake
        .context
        .sql("select s from db.t where k = 5")
        .await?
        .collect()
        .await?;
    assert!(inserted[0].column(0).is_null(0));

    let latest = lake.main.table(&["workspace", "db"], "t").await?.snapshot_id().unwrap();
    assert_ne!(latest, before);
    MetaLake::on_ref(&lake.context, &format!("main@{}", latest - 1));
    assert_eq!(lake.rows("db.t").await?, [(1, 10), (2, 20), (3, 30), (4, 40)]);
    Ok(())
}

#[tokio::test]
async fn merge_into_clause_order() -> Result<(), Box<dyn std::error::Error>> {
    let lake = lake().await?;
    lake.run("insert into db.t values (1, 1, 'a'), (2, 2, 'b'), (3, 3, null)")
        .await?;

    let sql = "merge into db.t t using (select k from db.t) c on t.k = c.k
               when matched and t.s = 'a' then update set n = 100
               when matched and t.k < 3 then update set n = 200
               when matched then update set n = 300";
    assert_eq!(lake.run(sql).await?, 3);
    assert_eq!(lake.rows("db.t").await?, [(1, 100), (2, 200), (3, 300)]);

    let sql = "merge into db.t t using db.t c on t.k = c.k when matched and t.n = 100 then delete";
    assert_eq!(lake.run(sql).await?, 1);
    assert_eq!(lake.rows("db.t").await?, [(2, 200), (3, 300)]);
    Ok(())
}

#[tokio::test]
async fn merge_into_noop_skips_commit() -> Result<(), Box<dyn std::error::Error>> {
    let lake = lake().await?;
    lake.run("insert into db.t values (1, 1, 'a')").await?;
    lake.main.create_branch("dev").await?;
    let before = lake.main.table(&["workspace", "db"], "t").await?.snapshot_id();

    let sql = "merge into db.t t using db.changes c on t.k = c.k when matched then delete";
    assert_eq!(lake.run(sql).await?, 0);
    let sql = "merge into db.t t using (select 9 as k) c on t.k = c.k when matched then delete";
    assert_eq!(lake.run(sql).await?, 0);
    assert_eq!(lake.main.table(&["workspace", "db"], "t").await?.snapshot_id(), before);

    MetaLake::on_ref(&lake.context, "dev");
    let sql = "merge into db.t t using (select 1 as k, 5 as n, 'x' as s union all select 2, 6, 'y') c on t.k = c.k
               when matched then update set n = c.n
               when not matched then insert values (c.k, c.n, c.s)";
    assert_eq!(lake.run(sql).await?, 2);
    assert_eq!(lake.rows("db.t").await?, [(1, 5), (2, 6)]);
    MetaLake::on_ref(&lake.context, "main");
    assert_eq!(lake.rows("db.t").await?, [(1, 1)]);

    lake.main.create_tag("v1").await?;
    MetaLake::on_ref(&lake.context, "v1");
    let sql = "merge into db.t t using db.changes c on t.k = c.k when matched then delete";
    let refused = match lake.context.sql(sql).await {
        Ok(statement) => statement.collect().await.map(|_| ()),
        Err(e) => Err(e),
    };
    let refused = refused.expect_err("a merge into a tag");
    let r = report(&refused).unwrap_or_else(|| panic!("{refused}"));
    assert_eq!(r.condition().name(), "REF_READ_ONLY.TAG");
    assert_eq!(r.param("ref").as_deref(), Some("v1"));
    Ok(())
}

#[tokio::test]
async fn merge_into_duplicate_match_refused() -> Result<(), Box<dyn std::error::Error>> {
    let lake = lake().await?;
    lake.run("insert into db.t values (1, 1, 'a'), (2, 2, 'b')").await?;
    lake.run("insert into db.changes values (1, 10, 'x'), (1, 20, 'y')")
        .await?;
    let before = lake.main.table(&["workspace", "db"], "t").await?.snapshot_id();
    for action in ["update set n = c.n", "delete"] {
        let sql = format!("merge into db.t t using db.changes c on t.k = c.k when matched then {action}");
        assert!(lake.context.sql(&sql).await?.collect().await.is_err(), "{action}");
    }
    assert_eq!(lake.rows("db.t").await?, [(1, 1), (2, 2)]);
    assert_eq!(lake.main.table(&["workspace", "db"], "t").await?.snapshot_id(), before);

    let sql = "merge into db.t t using db.changes c on t.k = c.k
               when matched and c.s = 'x' then update set n = c.n";
    assert_eq!(lake.run(sql).await?, 1);
    assert_eq!(lake.rows("db.t").await?, [(1, 10), (2, 2)]);
    let sql = "merge into db.changes t using (select 7 as k union all select 7) c on t.k = c.k
               when not matched then insert (k) values (c.k)";
    assert_eq!(lake.run(sql).await?, 2);
    Ok(())
}

#[tokio::test]
async fn merge_into_not_matched_by_source() -> Result<(), Box<dyn std::error::Error>> {
    let lake = lake().await?;
    lake.run("insert into db.t values (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c'), (4, 4, 'd')")
        .await?;
    lake.run("insert into db.changes values (1, 10, 'x')").await?;

    let sql = "merge into db.t t using db.changes c on t.k = c.k
               when matched then update set n = c.n
               when not matched by source and t.k = 2 then delete
               when not matched by source and t.k = 3 then update set n = 33";
    assert_eq!(lake.run(sql).await?, 3);
    assert_eq!(lake.rows("db.t").await?, [(1, 10), (3, 33), (4, 4)]);

    lake.run("delete from db.changes").await?;
    let sql = "merge into db.t t using db.changes c on t.k = c.k when not matched by source then delete";
    assert_eq!(lake.run(sql).await?, 3);
    assert!(lake.rows("db.t").await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn merge_into_conflicts_with_earlier_commit() -> Result<(), Box<dyn std::error::Error>> {
    let lake = lake().await?;
    lake.run("insert into db.t values (1, 1, 'a')").await?;
    lake.run("insert into db.t values (2, 2, 'b')").await?;
    let upsert = "merge into db.t t using (select 7 as k, 70 as n) c on t.k = c.k
                  when matched then update set n = c.n
                  when not matched then insert (k, n) values (c.k, c.n)";

    let (first, second) = (lake.context.sql(upsert).await?, lake.context.sql(upsert).await?);
    first.collect().await?;
    assert!(second.collect().await.is_err());
    assert_eq!(lake.rows("db.t").await?, [(1, 1), (2, 2), (7, 70)]);

    let update = "merge into db.t t using (select 1 as k) c on t.k = c.k when matched then update set n = 100";
    let merge = lake.context.sql(update).await?;
    lake.run("delete from db.t where k = 1").await?;
    assert!(merge.collect().await.is_err());
    assert_eq!(lake.rows("db.t").await?, [(2, 2), (7, 70)]);

    let on = |k: i64, n: i32| {
        format!("merge into db.t t using (select {k} as k) c on t.k = c.k when matched then update set n = {n}")
    };
    let (first, second) = (lake.context.sql(&on(2, 22)).await?, lake.context.sql(&on(7, 77)).await?);
    first.collect().await?;
    second.collect().await?;
    assert_eq!(lake.rows("db.t").await?, [(2, 22), (7, 77)]);
    Ok(())
}

fn report<'a>(error: &'a (dyn std::error::Error + 'static)) -> Option<&'a Report> {
    let mut current = Some(error);
    while let Some(e) = current {
        if let Some(r) = e.downcast_ref::<Error>() {
            return Some(r);
        }
        if let Some(r) = e.downcast_ref::<Report>() {
            return Some(r);
        }
        current = e.source();
    }
    None
}
