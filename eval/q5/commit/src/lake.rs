use std::collections::{BTreeSet, HashMap};
use std::env;

use futures::TryStreamExt;
use metalake::{Catalog, CatalogConfig, FileAdd, NewTable, Ref, Scan, Table, bounds};
use serde_json::{Value, json};

use crate::Error;

pub const NAMESPACE: [&str; 2] = ["workspace", "bench"];
const ROWS: i64 = 1_000_000;
const BYTES: i64 = 100_000_000;
const S_MIN: &str = "0000000000000000";
const S_MAX: &str = "ffffffffffffffff";
const Y_MAX: i64 = (1 << 20) - 1;

pub fn config(catalog: &str, schema: &str) -> CatalogConfig {
    let password = env::var(metalake::environment::PASSWORD).ok();
    let postgres = metalake::environment::with_password(catalog, password.as_deref());
    let mut config = CatalogConfig::new(postgres, schema);
    config.connections = 2;
    config
}

pub fn table_name(j: usize) -> String {
    format!("t_{j:04}")
}

fn root(schema: &str, table: &str) -> String {
    format!("s3://q5/m/{schema}/{table}")
}

fn ids(i: u64) -> (i64, i64) {
    (i as i64 * ROWS, (i as i64 + 1) * ROWS - 1)
}

pub struct Target {
    table: Table,
    location: String,
    fields: [i32; 4],
}

impl Target {
    fn new(table: Table, schema: &str) -> Result<Self, Error> {
        let ids: HashMap<&str, i32> = table.fields().iter().map(|f| (f.name.as_str(), f.field_id)).collect();
        let field = |n: &str| ids.get(n).copied().ok_or_else(|| format!("no field {n} in {}", table.name()));
        let fields = [field("id")?, field("x")?, field("y")?, field("s")?];
        Ok(Self { location: root(schema, table.name()), table, fields })
    }

    pub fn file(&self, i: u64) -> FileAdd {
        let (lo, hi) = ids(i);
        let string = bounds::truncate_lower(bounds::Truncation::of("string"), &bounds::string(S_MIN));
        let string_upper = bounds::truncate_upper(bounds::Truncation::of("string"), &bounds::string(S_MAX));
        FileAdd {
            table_id: self.table.id(),
            file_id: None,
            path: Some(format!("{}/part-{i:08}.parquet", self.location)),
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
}

pub async fn commit(main: &Ref, targets: &[Target], i: u64) -> Result<i64, String> {
    let files: Vec<FileAdd> = targets.iter().map(|t| t.file(i)).collect();
    let outcome = main.transaction().append(files).message("q5").commit().await.map_err(|e| e.to_string())?;
    Ok(outcome.seq())
}

fn schema() -> arrow_schema::Schema {
    use arrow_schema::{DataType, Field, Schema};
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("x", DataType::Float64, false),
        Field::new("y", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ])
}

pub async fn seed(catalog: &Catalog, schema_name: &str, k: usize) -> Result<Value, Error> {
    let main = catalog.branch("main").await?;
    if main.table(&NAMESPACE, &table_name(0)).await.is_ok() {
        return Err("bench.t_0000 is already in this schema: seed a fresh one".into());
    }
    let schema = schema();
    let names: Vec<String> = (0..k).map(table_name).collect();
    let locations: Vec<String> = names.iter().map(|n| root(schema_name, n)).collect();
    let known: BTreeSet<Vec<String>> = main.namespaces().await?.into_iter().map(|n| n.namespace).collect();
    let mut tx = main.transaction();
    for depth in 1..=NAMESPACE.len() {
        let level = &NAMESPACE[..depth];
        if !known.contains(&level.iter().map(|s| s.to_string()).collect::<Vec<_>>()) {
            tx = tx.create_namespace(level);
        }
    }
    for (name, location) in names.iter().zip(&locations) {
        tx = tx
            .create_table(NewTable {
                namespace: &NAMESPACE,
                name,
                schema: &schema,
                location: Some(location.clone()),
                cluster_key: vec!["id"],
                partitioning: vec![],
                properties: vec![],
            })?
            .0;
    }
    tx.message("q5 seed: tables").commit().await?;
    Ok(json!({"tables": k}))
}

pub async fn targets(main: &Ref, schema_name: &str, k: usize) -> Result<Vec<Target>, Error> {
    let mut all = Vec::with_capacity(k);
    for j in 0..k {
        all.push(Target::new(main.table(&NAMESPACE, &table_name(j)).await?, schema_name)?);
    }
    Ok(all)
}

pub async fn check(catalog: &Catalog, main: &Ref, k: usize, expected: u64) -> Result<Value, Error> {
    let (mut wrong, mut examples) = (0u64, Vec::new());
    for j in 0..k {
        let table = main.table(&NAMESPACE, &table_name(j)).await?;
        let tasks: Vec<_> = Scan::new(catalog, &table).plan().await?.try_collect().await?;
        let got: BTreeSet<u64> = tasks
            .iter()
            .filter_map(|t| t.path.as_deref())
            .filter_map(|p| p.rsplit("part-").next()?.strip_suffix(".parquet")?.parse().ok())
            .collect();
        if tasks.len() as u64 != expected || got.len() as u64 != expected {
            wrong += 1;
            if examples.len() < 5 {
                examples.push(format!("{}: {} files, {} distinct", table.name(), tasks.len(), got.len()));
            }
        }
    }
    Ok(json!({"tables": k, "expected": expected, "wrong": wrong, "examples": examples, "same": wrong == 0}))
}
