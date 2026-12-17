//! MetaLake: a lake of one table for each cell, its orphans' intents, its cleanup, and what registering intents costs.

use std::collections::{BTreeSet, HashMap};
use std::env;
use std::time::{Duration, Instant};

use futures::TryStreamExt;
use metalake::{Catalog, CatalogConfig, FileAdd, NewTable, Ref, Scan, Storage, Table, bounds};
use metalake_pg::{Pool, Protocol};
use serde_json::{Value, json};

use crate::Error;
use crate::names::{Cell, ORPHANS, PARTITIONS, checksum};

const NAMESPACE: [&str; 1] = ["bench"];
const TABLE: &str = "files";
pub const ROWS: i64 = 1_000_000;
pub const BYTES: i64 = 100_000_000;
pub const S_MIN: &str = "0000000000000000";
pub const S_MAX: &str = "ffffffffffffffff";
pub const Y_MAX: i64 = (1 << 20) - 1;
/// How long the orphans' intents live: they have expired when the run starts.
const TTL: Duration = Duration::from_secs(1);

pub fn schema_name(cell: &Cell) -> String {
    format!("q6_{}_{}", cell.layout, cell.files)
}

fn url(catalog: &str) -> String {
    let password = env::var(metalake::environment::PASSWORD).ok();
    metalake::environment::with_password(catalog, password.as_deref())
}

async fn open(catalog: &str, cell: &Cell) -> Result<(Catalog, Ref, Table), Error> {
    let lake = Catalog::connect(CatalogConfig::new(url(catalog), schema_name(cell))).await?;
    let main = lake.branch("main").await?;
    let table = main.table(&NAMESPACE, TABLE).await?;
    Ok((lake, main, table))
}

/// What a file's metadata says, as in Q2.
struct Files {
    table: Table,
    fields: [i32; 4],
}

impl Files {
    fn new(table: &Table) -> Result<Self, Error> {
        let ids: HashMap<&str, i32> = table.fields().iter().map(|f| (f.name.as_str(), f.field_id)).collect();
        let field = |n: &str| ids.get(n).copied().ok_or_else(|| format!("no field {n}"));
        Ok(Self { table: table.clone(), fields: [field("id")?, field("x")?, field("y")?, field("s")?] })
    }

    fn add(&self, cell: &Cell, path: String, i: u64) -> FileAdd {
        let lo = i as i64 * ROWS;
        let string = bounds::truncate_lower(bounds::Truncation::of("string"), &bounds::string(S_MIN));
        let string_upper = bounds::truncate_upper(bounds::Truncation::of("string"), &bounds::string(S_MAX));
        FileAdd {
            table_id: self.table.id(),
            file_id: None,
            path: Some(path),
            spec_id: self.table.spec_id().unwrap_or(0),
            partition: if cell.partitioned() { json!([i % PARTITIONS]) } else { json!([]) },
            sort_order_id: None,
            record_count: ROWS,
            file_size: BYTES,
            footer_size: 0,
            first_row_id: None,
            stat_field_ids: self.fields.to_vec(),
            lower: vec![Some(bounds::long(lo)), bounds::double(0.0), Some(bounds::long(0)), Some(string)],
            upper: vec![Some(bounds::long(lo + ROWS - 1)), bounds::double(1.0), Some(bounds::long(Y_MAX)), string_upper],
            null_count: vec![Some(0); 4],
            nan_count: vec![None, Some(0), None, None],
            value_count: Some(vec![Some(ROWS); 4]),
            content: None,
            footer: None,
        }
    }
}

/// The cell's lake made, its table registered in batches and read back through plan().
pub async fn seed(catalog: &str, out: &str, cell: &Cell, batch: u64) -> Result<Value, Error> {
    use arrow_schema::{DataType, Field, Schema};
    let config = CatalogConfig::new(url(catalog), schema_name(cell)).warehouse(out);
    let lake = Catalog::init(config, None).await?;
    let main = lake.branch("main").await?;
    let mut fields = vec![
        Field::new("id", DataType::Int64, false),
        Field::new("x", DataType::Float64, false),
        Field::new("y", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ];
    let mut partitioning = vec![];
    if cell.partitioned() {
        fields.push(Field::new("p", DataType::Int32, true));
        partitioning.push(("p", "identity"));
    }
    let schema = Schema::new(fields);
    let (tx, _) = main.transaction().create_namespace(&NAMESPACE).create_table(NewTable {
        namespace: &NAMESPACE,
        name: TABLE,
        schema: &schema,
        location: Some(cell.root.clone()),
        cluster_key: vec!["id"],
        partitioning,
        properties: vec![],
    })?;
    tx.message("q6 seed: table").commit().await?;
    let files = Files::new(&main.table(&NAMESPACE, TABLE).await?)?;
    let mut start = 0;
    while start < cell.files {
        let end = (start + batch).min(cell.files);
        let adds = (start..end).map(|i| files.add(cell, format!("{}/{}", cell.root, cell.live(i)), i));
        main.transaction().append(adds).message("q6 seed: files").commit().await?;
        start = end;
    }
    // What autovacuum would do by itself a minute later.
    let pool = Pool::new(&url(catalog), 1)?;
    let session = pool.get().await?;
    for table in ["data_file", "intent", "deletion_vector", "deletion_queue"] {
        session.batch_execute(&format!("vacuum analyze \"{}\".{table}", schema_name(cell))).await?;
    }
    let table = main.table(&NAMESPACE, TABLE).await?;
    let prefix = format!("{}/", cell.root);
    let planned: Vec<String> = Scan::new(&lake, &table)
        .plan()
        .await?
        .map_ok(|t| t.path.unwrap_or_default().trim_start_matches(prefix.as_str()).to_string())
        .try_collect()
        .await?;
    lake.close();
    let distinct: BTreeSet<&str> = planned.iter().map(String::as_str).collect();
    Ok(json!({"files": planned.len(), "sha256": checksum(distinct.iter().copied()),
              "ok": planned.len() as u64 == cell.files && distinct.len() == planned.len()}))
}

/// The intents of a run's orphans, registered as the writer registers a file's, with a lifetime of a second.
pub async fn intents(catalog: &str, cell: &Cell, run: u64) -> Result<(), Error> {
    let (lake, main, table) = open(catalog, cell).await?;
    let pool = Pool::new(&url(catalog), 1)?;
    let paths: Vec<String> = (0..ORPHANS).map(|i| format!("{}/{}", cell.root, cell.orphan(run, i))).collect();
    let session = pool.get().await?;
    Protocol::new(&schema_name(cell)).register_intents(&session, main.id(), table.id(), &paths, TTL).await?;
    lake.close();
    Ok(())
}

/// The lake held open for a block's runs.
pub struct Cleaner {
    lake: Catalog,
    storage: Storage,
}

impl Cleaner {
    pub async fn open(catalog: &str, cell: &Cell, storage: Storage) -> Result<Self, Error> {
        let (lake, ..) = open(catalog, cell).await?;
        Ok(Self { lake, storage })
    }

    pub async fn clean(&self) -> Result<u64, Error> {
        Ok(self.lake.maintenance().orphans(&self.storage).await?)
    }
}

/// What a writer pays so that its orphans are found without listing: registering one file's intent, and a commit that
/// deletes its file's intent against one whose file has none.
pub async fn register_cost(catalog: &str, cell: &Cell, registers: u64, commits: u64) -> Result<Value, Error> {
    let (lake, main, table) = open(catalog, cell).await?;
    let (pool, protocol) = (Pool::new(&url(catalog), 1)?, Protocol::new(&schema_name(cell)));
    let session = pool.get().await?;
    let files = Files::new(&table)?;
    let path = |kind: &str, i: u64| format!("{}/cost/{kind}-{i:06}.parquet", cell.root);
    let hour = Duration::from_secs(3600);
    let mut register_ms = Vec::new();
    for i in 0..registers {
        let path = [path("register", i)];
        let started = Instant::now();
        protocol.register_intents(&session, main.id(), table.id(), &path, hour).await?;
        register_ms.push(started.elapsed().as_secs_f64() * 1e3);
    }
    let (mut with, mut without) = (Vec::new(), Vec::new());
    for i in 0..2 * commits {
        let (path, intent) = (path("commit", i), i % 2 == 0);
        if intent {
            protocol.register_intents(&session, main.id(), table.id(), std::slice::from_ref(&path), hour).await?;
        }
        let commit = main.transaction().append([files.add(cell, path, cell.files + i)]);
        let started = Instant::now();
        commit.commit().await?;
        let elapsed = started.elapsed().as_secs_f64() * 1e3;
        if intent { with.push(elapsed) } else { without.push(elapsed) }
    }
    lake.close();
    Ok(json!({"register_ms": register_ms, "commit_with_intent_ms": with, "commit_without_ms": without, "ok": true}))
}
