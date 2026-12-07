//! The lake the load runs on: the design's files, the seeding of each curve's tables, the check that they hold what
//! the design says, and the two operations a step issues. Nothing here reads or writes objects: every file is
//! metadata the catalog keeps, as in Q2.

use std::collections::{BTreeSet, HashMap};
use std::env;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::TryStreamExt;
use metalake::partition::Scalar;
use metalake::{Catalog, CatalogConfig, FileAdd, NewTable, Ref, Scan, Table, bounds};
use serde_json::{Value, json};

use crate::Error;

pub const NAMESPACE: [&str; 2] = ["default", "bench"];
pub const PLAN_TABLE: &str = "plan";
pub const PLAN_FILES: u64 = 1_000_000;
pub const HOT_TABLE: &str = "hot";
pub const TABLES: usize = 1000;
pub const SEEDED: u64 = 10;
pub const PER_COMMIT: u64 = 10;
const SELECTED: u64 = 100;
const BATCH: u64 = 100_000;
const ROWS: i64 = 1_000_000;
const BYTES: i64 = 100_000_000;
const S_MIN: &str = "0000000000000000";
const S_MAX: &str = "ffffffffffffffff";
const Y_MAX: i64 = (1 << 20) - 1;

/// The catalog as MetaLake's client reaches it: the password from PGPASSWORD, never in the URL given.
pub fn config(catalog: &str, schema: &str, connections: usize) -> CatalogConfig {
    let password = env::var(metalake::environment::PASSWORD).ok();
    let postgres = metalake::environment::with_password(catalog, password.as_deref());
    let mut config = CatalogConfig::new(postgres, schema);
    config.connections = connections;
    config
}

pub fn table_name(i: usize) -> String {
    format!("t_{i:04}")
}

/// File i of a table holds id in [i * ROWS, (i + 1) * ROWS - 1]: disjoint and ordered, so a range of id selects
/// whole files. Its object never exists.
fn root(table: &str) -> String {
    format!("s3://q3/{table}")
}

fn path(table: &str, i: u64) -> String {
    format!("{}/part-{i:08}.parquet", root(table))
}

fn ids(i: u64) -> (i64, i64) {
    (i as i64 * ROWS, (i as i64 + 1) * ROWS - 1)
}

/// The files of `bench.plan` the pruned query selects: the 100 around the middle, as Q2's.
pub fn selected() -> (i64, i64, BTreeSet<String>) {
    let first = PLAN_FILES / 2 - SELECTED / 2;
    let last = first + SELECTED - 1;
    (ids(first).0, ids(last).1, (first..=last).map(|i| path(PLAN_TABLE, i)).collect())
}

/// A table as the load writes to it: its catalog entry, the field ids its files' statistics name, and the next
/// file's number, so paths and ids continue the table's own.
pub struct Target {
    pub name: String,
    pub table: Table,
    fields: [i32; 4],
    next: AtomicU64,
}

impl Target {
    pub fn new(table: Table, next: u64) -> Result<Self, Error> {
        let ids: HashMap<&str, i32> = table.fields().iter().map(|f| (f.name.as_str(), f.field_id)).collect();
        let field = |n: &str| ids.get(n).copied().ok_or_else(|| format!("no field {n} in {}", table.name()));
        let fields = [field("id")?, field("x")?, field("y")?, field("s")?];
        Ok(Self { name: table.name().to_string(), table, fields, next: AtomicU64::new(next) })
    }

    fn file(&self, i: u64) -> FileAdd {
        let (lo, hi) = ids(i);
        let string = bounds::truncate_lower(bounds::Truncation::of("string"), &bounds::string(S_MIN));
        let string_upper = bounds::truncate_upper(bounds::Truncation::of("string"), &bounds::string(S_MAX));
        FileAdd {
            table_id: self.table.id(),
            file_id: None,
            path: Some(path(&self.name, i)),
            spec_id: self.table.spec_id().unwrap_or(0),
            partition: json!([]),
            sort_order_id: None,
            record_count: ROWS,
            file_size: BYTES,
            footer_size: 0,
            first_row_id: None,
            stat_field_ids: self.fields.to_vec(),
            lower: vec![Some(bounds::long(lo)), bounds::double(0.0), Some(bounds::long(0)), Some(string)],
            upper: vec![Some(bounds::long(hi)), bounds::double(1.0), Some(bounds::long(Y_MAX)), string_upper],
            null_count: vec![Some(0); 4],
            nan_count: vec![None, Some(0), None, None],
            value_count: Some(vec![Some(ROWS); 4]),
            content: None,
            footer: None,
        }
    }

    /// The next `n` files of this table, their numbers taken at once: concurrent commits never share one.
    fn next_files(&self, n: u64) -> Vec<FileAdd> {
        let first = self.next.fetch_add(n, Ordering::Relaxed);
        (first..first + n).map(|i| self.file(i)).collect()
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The operations.

/// One plan: the table looked up on main, as an engine does for each query, then the protocol's plan of the pruned
/// range, collected and checked against the files the design selects.
pub async fn plan(catalog: &Catalog, main: &Ref, lo: i64, hi: i64, expected: &BTreeSet<String>) -> Result<(), String> {
    let table = main.table(&NAMESPACE, PLAN_TABLE).await.map_err(|e| e.to_string())?;
    let scan = Scan::new(catalog, &table)
        .filter("id", Some(Scalar::Long(lo)), Some(Scalar::Long(hi)))
        .map_err(|e| e.to_string())?;
    let tasks: Vec<_> = scan.plan().await.map_err(|e| e.to_string())?.try_collect().await.map_err(|e| e.to_string())?;
    let got: BTreeSet<String> = tasks.into_iter().filter_map(|t| t.path).collect();
    if &got == expected { Ok(()) } else { Err(format!("planned {} files, not the {} expected", got.len(), expected.len())) }
}

/// One commit: the next 10 files of a table appended on main, a streaming micro-batch.
pub async fn commit(main: &Ref, target: &Target) -> Result<i64, String> {
    let outcome = main
        .transaction()
        .append(target.next_files(PER_COMMIT))
        .message("q3 load")
        .commit()
        .await
        .map_err(|e| e.to_string())?;
    Ok(outcome.seq())
}

// ---------------------------------------------------------------------------------------------------------------------
// Seeding.

fn schema() -> arrow_schema::Schema {
    use arrow_schema::{DataType, Field, Schema};
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("x", DataType::Float64, false),
        Field::new("y", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ])
}

async fn namespaces(main: &Ref) -> Result<metalake::Transaction, Error> {
    let known: BTreeSet<Vec<String>> = main.namespaces().await?.into_iter().map(|n| n.namespace).collect();
    let mut tx = main.transaction();
    for depth in 1..=NAMESPACE.len() {
        let level = &NAMESPACE[..depth];
        if !known.contains(&level.iter().map(|s| s.to_string()).collect::<Vec<_>>()) {
            tx = tx.create_namespace(level);
        }
    }
    Ok(tx)
}

fn new_table<'a>(name: &'a str, schema: &'a arrow_schema::Schema, location: &'a str) -> NewTable<'a> {
    // Clustered by id: the column MetaLake's catalog indexes for pruning (STA-3).
    NewTable {
        namespace: &NAMESPACE,
        name,
        schema,
        location: Some(location.to_string()),
        cluster_key: vec!["id"],
        partitioning: vec![],
        properties: vec![],
    }
}

/// Curve A's table: `bench.plan`, 10^6 files committed in batches of 10^5, as Q2 seeded its tables.
pub async fn seed_plan(catalog: &Catalog) -> Result<Value, Error> {
    let main = catalog.branch("main").await?;
    if main.table(&NAMESPACE, PLAN_TABLE).await.is_ok() {
        return Err("bench.plan is already in this schema: seed a fresh one".into());
    }
    let schema = schema();
    let location = root(PLAN_TABLE);
    let (tx, _) = namespaces(&main).await?.create_table(new_table(PLAN_TABLE, &schema, &location))?;
    tx.message("q3 seed: table").commit().await?;
    let target = Target::new(main.table(&NAMESPACE, PLAN_TABLE).await?, 0)?;
    let mut commits = 0;
    while target.next.load(Ordering::Relaxed) < PLAN_FILES {
        let n = BATCH.min(PLAN_FILES - target.next.load(Ordering::Relaxed));
        main.transaction().append(target.next_files(n)).message("q3 seed: files").commit().await?;
        commits += 1;
    }
    Ok(json!({"table": "bench.plan", "files": PLAN_FILES, "commits": commits}))
}

/// Curves B and C's tables: `bench.t_0000` to `bench.t_0999` and `bench.hot`, created in one commit and given their
/// 10 files each in another.
pub async fn seed_commit_tables(catalog: &Catalog) -> Result<Value, Error> {
    let main = catalog.branch("main").await?;
    if main.table(&NAMESPACE, HOT_TABLE).await.is_ok() {
        return Err("bench.hot is already in this schema: seed a fresh one".into());
    }
    let schema = schema();
    let names: Vec<String> = (0..TABLES).map(table_name).chain([HOT_TABLE.to_string()]).collect();
    let locations: Vec<String> = names.iter().map(|n| root(n)).collect();
    let mut tx = namespaces(&main).await?;
    for (name, location) in names.iter().zip(&locations) {
        tx = tx.create_table(new_table(name, &schema, location))?.0;
    }
    tx.message("q3 seed: tables").commit().await?;
    let (targets, hot) = (targets(&main, 0).await?, targets_hot(&main, 0).await?);
    let adds: Vec<FileAdd> = targets.iter().chain([&hot]).flat_map(|t| t.next_files(SEEDED)).collect();
    main.transaction().append(adds).message("q3 seed: files").commit().await?;
    Ok(json!({"tables": names.len(), "files_each": SEEDED}))
}

/// B's tables, in order, each continuing from file `next`.
pub async fn targets(main: &Ref, next: u64) -> Result<Vec<Target>, Error> {
    let mut all = Vec::with_capacity(TABLES);
    for i in 0..TABLES {
        all.push(Target::new(main.table(&NAMESPACE, &table_name(i)).await?, next)?);
    }
    Ok(all)
}

pub async fn targets_hot(main: &Ref, next: u64) -> Result<Target, Error> {
    Target::new(main.table(&NAMESPACE, HOT_TABLE).await?, next)
}

// ---------------------------------------------------------------------------------------------------------------------
// The seeding check.

/// Each table's files as the catalog holds them for main (visible_files), against the design: every path once, its
/// rows, bytes and the bounds of id. Read through MetaLake's own connection, its TLS included.
pub async fn check(catalog_url: &str, schema_name: &str, tables: &[(Table, u64)]) -> Result<Value, Error> {
    let password = env::var(metalake::environment::PASSWORD).ok();
    let pool = metalake_pg::Pool::new(&metalake::environment::with_password(catalog_url, password.as_deref()), 1)?;
    let session = pool.get().await?;
    let s = format!("\"{}\"", schema_name.replace('"', "\"\""));
    // visible_files reads the catalog's other functions through the search path, as the protocol's callers set it.
    session.batch_execute(&format!("set search_path = {s}")).await?;
    let sql = format!(
        "select f.path, f.record_count, f.file_size, {s}.decode_long(f.lower[1]), {s}.decode_long(f.upper[1])
           from {s}.visible_files($1, $2::text::uuid, 9223372036854775806) f");
    let (mut files, mut wrong, mut examples) = (0u64, 0u64, Vec::new());
    for (table, n) in tables {
        let (ref_id, id) = (table.ref_id(), table.id().to_string());
        let rows = session.query(&sql, &[&ref_id, &id]).await?;
        let mut seen = vec![false; *n as usize];
        for row in rows {
            files += 1;
            let object: Option<String> = row.get(0);
            let got = (object.unwrap_or_default(), row.get::<_, i64>(1), row.get::<_, i64>(2), row.get::<_, Option<i64>>(3),
                       row.get::<_, Option<i64>>(4));
            let i = got.0.rsplit("part-").next().and_then(|p| p.strip_suffix(".parquet")).and_then(|p| p.parse::<u64>().ok());
            let ok = match i {
                Some(i) if i < *n && !seen[i as usize] => {
                    seen[i as usize] = true;
                    let (lo, hi) = ids(i);
                    got == (path(table.name(), i), ROWS, BYTES, Some(lo), Some(hi))
                }
                _ => false,
            };
            if !ok {
                wrong += 1;
                if examples.len() < 5 {
                    examples.push(format!("{}: {got:?}", table.name()));
                }
            }
        }
        let missing = seen.iter().filter(|s| !**s).count() as u64;
        if missing > 0 {
            wrong += missing;
            if examples.len() < 5 {
                examples.push(format!("{}: {missing} files missing", table.name()));
            }
        }
    }
    Ok(json!({"tables": tables.len(), "files": files, "wrong": wrong, "examples": examples, "same": wrong == 0}))
}
