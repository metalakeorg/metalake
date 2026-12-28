#[path = "../../metalake/tests/common/mod.rs"]
mod common;

use std::time::{Duration, SystemTime};

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, UInt64Type};
use arrow_schema::{DataType, Field, Schema};
use common::{fresh_schema, url};
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::DFParser;
use futures_util::TryStreamExt;
use metalake::{Catalog, CatalogConfig, Error, NewTable, Outcome, Ref, Scan, Storage, Table};
use metalake_datafusion::{MetaLake, WrittenRow};
use metalake_errors_transport::report::Report;
use metalake_pg::{Commit, Pool, Protocol};
use serde_json::json;

fn shape() -> Schema {
    Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Utf8, true),
    ])
}

struct Lake {
    catalog: Catalog,
    main: Ref,
    schema: String,
    engine: MetaLake,
    context: SessionContext,
}

async fn lake() -> Result<Lake, Box<dyn std::error::Error>> {
    let schema = fresh_schema();
    let catalog = Catalog::init(CatalogConfig::new(url(), &schema).warehouse("memory:///wh"), None).await?;
    let main = catalog.branch("main").await?;
    let storage = Storage::in_memory();
    let shape = shape();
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
    let (tx, _) = tx.create_table(NewTable {
        properties: vec![],
        ..table("small")
    })?;
    let (tx, _) = tx.create_table(table("source"))?;
    tx.commit().await?;
    let engine = MetaLake::new(catalog.clone(), storage).await?;
    let context = engine.context()?;
    Ok(Lake {
        catalog,
        main,
        schema,
        engine,
        context,
    })
}

impl Lake {
    fn on(&self, name: &str) {
        MetaLake::on_ref(&self.context, name);
    }

    async fn keys_on(&self, name: &str, table: &str) -> Result<Vec<i64>, Box<dyn std::error::Error>> {
        self.on(name);
        let keys = self.keys(table).await;
        self.on("main");
        keys
    }

    async fn execute(&self, sql: &str) -> datafusion::error::Result<Vec<RecordBatch>> {
        let mut statements = DFParser::parse_sql(sql)?;
        let statement = statements.pop_front().expect("a statement");
        self.engine.execute(&self.context, statement).await?.collect().await
    }

    async fn run(&self, sql: &str) -> Result<u64, Box<dyn std::error::Error>> {
        let batches = self.context.sql(sql).await?.collect().await?;
        Ok(batches[0].column(0).as_primitive::<UInt64Type>().value(0))
    }

    async fn keys(&self, table: &str) -> Result<Vec<i64>, Box<dyn std::error::Error>> {
        let sql = format!("select k from {table} order by k");
        let batches: Vec<RecordBatch> = self.context.sql(&sql).await?.collect().await?;
        Ok(batches
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
            .collect())
    }

    async fn table(&self, name: &str) -> Result<Table, Error> {
        self.main.table(&["workspace", "db"], name).await
    }

    async fn rows_before_last_commit(&self, name: &str) -> Result<u64, Box<dyn std::error::Error>> {
        let seq = self.table(name).await?.snapshot_id().unwrap();
        let then = self.main.at(seq - 1).table(&["workspace", "db"], name).await?;
        Ok(self.files(&then).await?.iter().map(|f| f.record_count as u64).sum())
    }

    async fn snapshot(&self, name: &str) -> Result<Option<i64>, Error> {
        Ok(self.table(name).await?.snapshot_id())
    }

    async fn files(&self, t: &Table) -> Result<Vec<metalake::ScanTask>, Error> {
        Scan::new(&self.catalog, t).plan().await?.try_collect().await
    }
}

#[tokio::test]
async fn insert_single_commit() -> Result<(), Box<dyn std::error::Error>> {
    let lake = lake().await?;
    assert_eq!(lake.run("insert into db.t values (1, 'a'), (2, null)").await?, 2);
    assert_eq!(lake.keys("db.t").await?, [1, 2]);

    assert_eq!(lake.run("insert into db.t (s, k) values ('c', 3)").await?, 1);
    assert_eq!(lake.run("insert into db.t (k) values (4)").await?, 1);
    let row = lake
        .context
        .sql("select s from db.t where k = 3")
        .await?
        .collect()
        .await?;
    assert_eq!(row[0].num_rows(), 1);
    assert_eq!(lake.keys("db.t").await?, [1, 2, 3, 4]);

    for at in 0..4 {
        let sql = format!("insert into db.source values ({at}, 'x'), ({}, 'y')", at + 100);
        lake.run(&sql).await?;
    }
    let sql = "insert into db.t select k + 1000, s from db.source where k >= 100";
    assert_eq!(lake.run(sql).await?, 4);
    assert_eq!(lake.rows_before_last_commit("t").await?, 4, "all four in one commit");
    assert_eq!(lake.keys("db.t").await?, [1, 2, 3, 4, 1100, 1101, 1102, 1103]);

    assert_eq!(lake.run("insert into db.t select * from db.t where k = 1").await?, 1);
    assert_eq!(lake.keys("db.t").await?.len(), 9);
    assert_eq!(lake.run("insert into db.t select * from db.t where k = -1").await?, 0);
    assert_eq!(lake.keys("db.t").await?.len(), 9);

    lake.run("insert into db.small values (1, 'a')").await?;
    let small = lake.table("small").await?;
    assert!(lake.files(&small).await?.iter().all(|f| f.path.is_none()));
    assert_eq!(lake.keys("db.small").await?, [1]);
    Ok(())
}

#[tokio::test]
async fn create_table_as_select_in_one_commit() -> Result<(), Box<dyn std::error::Error>> {
    let lake = lake().await?;
    let run = |sql: &'static str| lake.execute(sql);
    run("insert into db.source values (1, 'a'), (2, 'b'), (3, null)").await?;

    run("create table db.copy as select k * 10 as k, s from db.source where k > 1").await?;
    assert_eq!(lake.keys("db.copy").await?, [20, 30]);
    let copy = lake.table("copy").await?;
    let fields: Vec<(&str, &str)> = copy.fields().iter().map(|f| (f.name.as_str(), f.ty.as_str())).collect();
    assert_eq!(fields, [("k", "long"), ("s", "string")]);
    let before = lake
        .main
        .at(copy.snapshot_id().unwrap() - 1)
        .table(&["workspace", "db"], "copy")
        .await;
    assert_not_found(&before, "copy");

    run("create table db.none as select k from db.source where k < 0").await?;
    assert!(lake.keys("db.none").await?.is_empty());

    run("create table if not exists db.copy as select 1 as k").await?;
    assert_eq!(lake.keys("db.copy").await?, [20, 30]);

    assert!(
        run("create table db.broken as select k / 0 as k from db.source")
            .await
            .is_err()
    );
    assert_not_found(&lake.table("broken").await, "broken");
    Ok(())
}

#[tokio::test]
async fn create_schema_if_not_exists_passes_over_one_there() -> Result<(), Box<dyn std::error::Error>> {
    let lake = lake().await?;
    let namespaces = || async {
        let mut all: Vec<Vec<String>> = lake
            .main
            .namespaces()
            .await?
            .into_iter()
            .map(|row| row.namespace)
            .collect();
        all.sort();
        Ok::<_, Error>(all)
    };
    let at = || async { Ok::<_, Error>(lake.main.history(100).await?.len()) };

    let before = at().await?;
    lake.execute("create schema if not exists ventas.eu").await?;
    assert_eq!(at().await?, before + 1);
    let made = namespaces().await?;
    assert!(made.contains(&vec!["ventas".to_string()]) && made.contains(&vec!["ventas".to_string(), "eu".to_string()]));

    let before = at().await?;
    lake.execute("create schema if not exists ventas.eu").await?;
    lake.execute("create schema if not exists db").await?;
    assert_eq!(at().await?, before);
    assert_eq!(namespaces().await?, made);

    assert!(lake.execute("create schema ventas.eu").await.is_err());

    for sql in ["create database compras", "create database if not exists ventas"] {
        let refused = lake.execute(sql).await.expect_err(sql);
        let r = report(&refused).unwrap_or_else(|| panic!("{sql}: {refused}"));
        assert_eq!(r.condition().name(), "UNSUPPORTED_CREATE_CATALOG", "{sql}");
    }
    assert_eq!(namespaces().await?, made);
    Ok(())
}

#[tokio::test]
async fn alter_table_in_one_commit_each() -> Result<(), Box<dyn std::error::Error>> {
    let lake = lake().await?;
    let run = |sql: &'static str| lake.execute(sql);
    run("insert into db.source values (1, 'a'), (2, null)").await?;
    run("create table db.a as select cast(k as int) as k, s, 'x' as gone from db.source").await?;

    for sql in [
        "alter table db.a add column n bigint not null default 7",
        "alter table db.a alter column k type bigint",
        "alter table db.a alter column k drop not null",
        "alter table db.a rename column s to label",
        "alter table db.a drop column gone",
        "alter table db.a rename to b",
    ] {
        run(sql).await.map_err(|e| format!("{sql}: {e}"))?;
    }
    let b = lake.table("b").await?;
    let fields: Vec<(&str, &str, bool)> = b
        .fields()
        .iter()
        .map(|f| (f.name.as_str(), f.ty.as_str(), f.required))
        .collect();
    assert_eq!(
        fields,
        [("k", "long", false), ("label", "string", false), ("n", "long", true)]
    );
    assert_not_found(&lake.table("a").await, "a");

    let rows = lake
        .context
        .sql("select k, label, n from db.b order by k")
        .await?
        .collect()
        .await?;
    let batch = &rows[0];
    assert_eq!(batch.column(0).as_primitive::<Int64Type>().values().to_vec(), [1, 2]);
    assert_eq!(
        batch.column(1).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("a"), None]
    );
    assert_eq!(batch.column(2).as_primitive::<Int64Type>().values().to_vec(), [7, 7]);

    run("alter table db.b add column if not exists n int, add column x int, drop column if exists nope").await?;
    let b = lake.table("b").await?;
    assert_eq!(
        b.fields().iter().map(|f| f.name.as_str()).collect::<Vec<_>>(),
        ["k", "label", "n", "x"]
    );
    assert_eq!(
        lake.main
            .at(b.seq() - 1)
            .table(&["workspace", "db"], "b")
            .await?
            .fields()
            .len(),
        3,
        "one commit"
    );
    run("alter table if exists db.nope add column z int").await?;

    for (sql, condition, (param, value)) in [
        (
            "alter table db.b alter column k type int",
            "CANNOT_CHANGE_COLUMN_TYPE",
            ("column", "k"),
        ),
        (
            "alter table db.b add column r varchar not null",
            "MISSING_COLUMN_DEFAULT",
            ("column", "r"),
        ),
        (
            "alter table db.b alter column label set not null",
            "CANNOT_SET_COLUMN_NOT_NULL",
            ("column", "label"),
        ),
        (
            "alter table db.b add column y int first",
            "UNSUPPORTED_TABLE_CLAUSE",
            ("table", "workspace.db.b"),
        ),
        (
            "alter table db.nope add column z int",
            "TABLE_NOT_FOUND",
            ("table", "workspace.db.nope"),
        ),
    ] {
        let refused = run(sql).await.expect_err(sql);
        let r = report(&refused).unwrap_or_else(|| panic!("{sql}: {refused}"));
        assert_eq!(r.condition().name(), condition, "{sql}");
        assert_eq!(r.param(param).as_deref(), Some(value), "{sql}");
    }
    assert_eq!(lake.table("b").await?.fields(), b.fields());
    Ok(())
}

#[tokio::test]
async fn refused_commit_rolls_back() -> Result<(), Box<dyn std::error::Error>> {
    let lake = lake().await?;
    let t = lake.table("t").await?;
    let statement = lake.context.sql("insert into db.t values (1, 'a')").await?;
    let pool = Pool::new(&url(), 1)?;
    let session = pool.get().await?;
    let p = Protocol::new(&lake.schema);
    let drop = Commit {
        ref_id: lake.main.id(),
        operation: "update".into(),
        changes: Some(json!({ t.id().to_string(): {"drop": true} })),
        ..Default::default()
    };
    p.commit(&session, &drop).await?;
    let refused = statement.collect().await;
    assert!(refused.is_err(), "{refused:?}");

    let later = SystemTime::now() + Duration::from_secs(48 * 3600);
    assert_eq!(p.orphans(&session, Some(later)).await?.len(), 1);
    assert_not_found(&lake.table("t").await, "t");
    Ok(())
}

#[tokio::test]
async fn delete_by_predicate_on_ref() -> Result<(), Box<dyn std::error::Error>> {
    let lake = lake().await?;
    lake.run("insert into db.t values (1, 'a'), (2, 'b'), (3, null)")
        .await?;
    lake.run("insert into db.t values (4, 'a'), (5, 'b')").await?;
    lake.main.create_branch("dev").await?;

    let before = lake.snapshot("t").await?;
    assert_eq!(lake.run("delete from db.t where k > 100").await?, 0);
    assert_eq!(lake.snapshot("t").await?, before);

    assert_eq!(lake.run("delete from db.t where s = 'a'").await?, 2);
    assert_ne!(lake.snapshot("t").await?, before);
    assert_eq!(lake.keys("db.t").await?, [2, 3, 5]);
    assert_eq!(lake.keys_on("dev", "db.t").await?, [1, 2, 3, 4, 5]);
    let t = lake.table("t").await?;
    let files = lake.files(&t).await?;
    assert_eq!(files.len(), 2);
    assert!(
        files
            .iter()
            .all(|f| f.vector.as_ref().is_some_and(|v| v.cardinality == 1))
    );

    lake.on("dev");
    assert_eq!(lake.run("delete from db.t where k = 5").await?, 1);
    assert_eq!(lake.keys("db.t").await?, [1, 2, 3, 4]);
    lake.on("main");
    assert_eq!(lake.keys("db.t").await?, [2, 3, 5]);

    assert_eq!(lake.run("delete from db.t").await?, 3);
    assert!(lake.keys("db.t").await?.is_empty());
    assert_eq!(lake.keys_on("dev", "db.t").await?, [1, 2, 3, 4]);

    assert!(lake.context.sql("delete from dev.db.t").await.is_err());
    Ok(())
}

#[tokio::test]
async fn tag_refuses_writes() -> Result<(), Box<dyn std::error::Error>> {
    let lake = lake().await?;
    lake.run("insert into db.t values (1, 'a')").await?;
    lake.main.create_tag("v1").await?;
    lake.on("v1");
    for sql in ["insert into db.t values (2, 'b')", "delete from db.t"] {
        let refused = match lake.context.sql(sql).await {
            Ok(statement) => statement.collect().await.map(|_| ()),
            Err(e) => Err(e),
        };
        let refused = refused.expect_err(sql);
        let r = report(&refused).unwrap_or_else(|| panic!("{sql}: {refused}"));
        assert_eq!(r.condition().name(), "REF_READ_ONLY.TAG", "{sql}");
        assert_eq!(r.param("ref").as_deref(), Some("v1"), "{sql}");
    }
    assert_eq!(lake.keys("db.t").await?, [1]);
    Ok(())
}

#[tokio::test]
async fn insert_commit_options() -> Result<(), Box<dyn std::error::Error>> {
    let lake = lake().await?;
    let context = &lake.context;
    for set in [
        "set metalake.author = 'ana'",
        "set metalake.message = 'two rows'",
        "set metalake.app = 'loader'",
        "set metalake.app_version = 1",
    ] {
        context.sql(set).await?.collect().await?;
    }
    let insert = "insert into db.t values (1, 'a'), (2, 'b')";
    let written = context.sql(insert).await?.collect().await?;
    let last = &lake.main.history(1).await?[0];
    assert_eq!(
        (last.author.as_deref(), last.message.as_deref()),
        (Some("ana"), Some("two rows"))
    );
    let row = WrittenRow::of(&written[0])?;
    assert_eq!((row.count, row.outcome), (2, Some(Outcome::Committed(last.commit_seq))));

    let again = context.sql(insert).await?.collect().await?;
    assert_eq!(
        WrittenRow::of(&again[0])?.outcome,
        Some(Outcome::AlreadyApplied(last.commit_seq))
    );
    let count = context.sql("select count(*) from db.t").await?.collect().await?;
    assert_eq!(count[0].column(0).as_primitive::<Int64Type>().value(0), 2);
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

fn assert_not_found(found: &Result<Table, Error>, name: &str) {
    let r = found
        .as_ref()
        .err()
        .unwrap_or_else(|| panic!("{name}: {:?}", found.as_ref().err()));
    assert_eq!(r.condition().name(), "TABLE_NOT_FOUND");
    assert_eq!(r.param("table"), Some(format!("workspace.db.{name}")));
}
