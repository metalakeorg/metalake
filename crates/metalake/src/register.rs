use std::collections::{BTreeMap, HashMap, HashSet};

use arrow_schema::{Field as ArrowField, Schema};
use futures_util::{StreamExt, TryStreamExt, stream};
use parquet::arrow::parquet_to_arrow_schema;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use serde::Serialize;
use serde_json::{Value, json};

use crate::catalog::Ref;
use crate::error::{Error, Result};
use crate::mapping::{self, NameMapping};
use crate::scan::Scan;
use crate::schema::{self, spec_fields, spec_type};
use crate::stats::{self, FileFacts};
use crate::storage::{Listed, Storage};
use crate::table::Table;
use crate::write::{NewTable, Transaction};

const CONCURRENCY: usize = 32;
pub const BATCH: usize = 10_000;
const TAIL: u64 = 64 * 1024;
const PARTITION_TYPES: [&str; 5] = ["string", "int", "long", "date", "boolean"];
const NULL_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";
pub const SOURCE_PROPERTY: &str = "metalake.register.source";

#[derive(Debug, Clone)]
pub struct Register<'a> {
    pub source: Option<&'a str>,
    pub namespace: &'a [&'a str],
    pub name: &'a str,
    pub partition: Vec<(&'a str, &'a str)>,
    pub adopt: bool,
    pub location: Option<String>,
    pub check: bool,
    pub batch: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Report {
    pub table: String,
    pub source: String,
    pub partition: Vec<(String, String)>,
    pub created: bool,
    pub check: bool,
    pub registered: usize,
    pub already: usize,
    pub skipped_hidden: usize,
    pub refused: Vec<Refusal>,
    pub rows: i64,
    pub bytes: u64,
    pub commits: Vec<i64>,
    pub adopted: Option<String>,
}

impl std::fmt::Display for Report {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let verb = match (self.check, self.refused.is_empty()) {
            (true, _) => "would register",
            (false, true) => "registered",
            (false, false) => "registered nothing:",
        };
        write!(
            f,
            "{} {verb} {} files, {} rows, {} bytes",
            self.table, self.registered, self.rows, self.bytes
        )?;
        write!(
            f,
            "; {} already held, {} hidden skipped",
            self.already, self.skipped_hidden
        )?;
        if self.created {
            write!(f, "; created")?;
            if !self.partition.is_empty() {
                let columns: Vec<String> = self.partition.iter().map(|(c, t)| format!("{c} {t}")).collect();
                write!(f, ", partitioned by {}", columns.join(", "))?;
            }
        }
        if let Some(prefix) = &self.adopted {
            write!(f, "; owns {prefix}")?;
        }
        if !self.commits.is_empty() {
            let commits: Vec<String> = self.commits.iter().map(i64::to_string).collect();
            write!(f, "; commits {}", commits.join(", "))?;
        }
        for refusal in &self.refused {
            write!(f, "\nrefused {} ({}): {}", refusal.path, refusal.rule, refusal.why)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Refusal {
    pub path: String,
    pub rule: &'static str,
    pub why: String,
}

#[derive(Debug, Clone)]
struct Candidate {
    url: String,
    size: u64,
    partition: Value,
    rows: i64,
}

pub async fn register(on: &Ref, storage: &Storage, r: &Register<'_>) -> Result<Report> {
    for (column, ty) in &r.partition {
        if !PARTITION_TYPES.contains(ty) {
            return Err(Error::Invalid(format!(
                "partition {column}: {ty} is none of {}",
                PARTITION_TYPES.join(", ")
            )));
        }
    }
    let existing = match on.table(r.namespace, r.name).await {
        Ok(table) => Some(table),
        Err(Error::NotFound(_)) => None,
        Err(e) => return Err(e),
    };
    let name = format!("{}.{}", r.namespace.join("."), r.name);
    let source = match (r.source, &existing) {
        (Some(source), _) => resolved(storage, source)?,
        (None, Some(table)) => table.properties().get(SOURCE_PROPERTY).cloned().ok_or_else(|| {
            Error::Invalid(format!(
                "{name} keeps no source ({SOURCE_PROPERTY}): say where its files are"
            ))
        })?,
        (None, None) => {
            return Err(Error::Invalid(format!(
                "{name} does not exist: say where its files are"
            )));
        }
    };
    let source = source.as_str();
    let mut report = Report {
        table: name,
        source: source.to_string(),
        created: existing.is_none(),
        check: r.check,
        ..Report::default()
    };
    let mut partition: Vec<(String, String)> = match &existing {
        Some(table) => {
            if !r.partition.is_empty() {
                check_partitioning(table, &r.partition)?;
            }
            partitioning_of(table)?
        }
        None => r
            .partition
            .iter()
            .map(|(c, t)| (c.to_string(), t.to_string()))
            .collect(),
    };
    let mapping = match &existing {
        Some(table) => Some(NameMapping::of_table(table)?.ok_or_else(|| {
            Error::Invalid(format!(
                "{} has no name mapping ({}): it holds files MetaLake wrote, not registered ones",
                report.table,
                mapping::PROPERTY
            ))
        })?),
        None => None,
    };
    let held: HashSet<String> = match &existing {
        Some(table) => Scan::new(on.catalog(), table)
            .list()
            .await?
            .map_ok(|f| f.path)
            .try_collect::<Vec<_>>()
            .await?
            .into_iter()
            .flatten()
            .collect(),
        None => HashSet::new(),
    };

    let mut listed = Vec::new();
    for object in storage.listed(source).await? {
        let relative = object.url[source.len()..].trim_start_matches('/').to_string();
        if relative
            .split('/')
            .any(|part| part.starts_with('_') || part.starts_with('.'))
        {
            report.skipped_hidden += 1;
        } else if held.contains(&object.url) {
            report.already += 1;
        } else {
            listed.push((object, relative));
        }
    }
    listed.sort_by(|a, b| a.0.url.cmp(&b.0.url));
    if existing.is_none() && r.partition.is_empty() {
        partition = discovered(listed.iter().map(|(_, relative)| relative.as_str()));
    }
    report.partition = partition.clone();
    let partition: Vec<(&str, &str)> = partition.iter().map(|(c, t)| (c.as_str(), t.as_str())).collect();
    let read = stream::iter(listed.into_iter().map(|(object, relative)| {
        let storage = storage.clone();
        async move {
            let footer = footer(&storage, &object).await?;
            Ok::<_, Error>((object, relative, footer))
        }
    }))
    .buffered(CONCURRENCY)
    .try_collect::<Vec<_>>()
    .await?;

    let mut merged = Merged::default();
    let mut candidates = Vec::new();
    for (object, relative, footer) in read {
        let refuse = |rule, why| Refusal {
            path: object.url.clone(),
            rule,
            why,
        };
        let metadata = match footer {
            Ok((metadata, _)) => metadata,
            Err(why) => {
                report.refused.push(refuse("parquet", why));
                continue;
            }
        };
        let partition = match partition_of(&relative, &partition) {
            Ok(partition) => partition,
            Err(why) => {
                report.refused.push(refuse("partition", why));
                continue;
            }
        };
        let file = metadata.file_metadata();
        let schema = match parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata()) {
            Ok(schema) => schema,
            Err(e) => {
                report.refused.push(refuse("schema", e.to_string()));
                continue;
            }
        };
        let fits = match (&existing, &mapping) {
            (Some(table), Some(mapping)) => fits_table(table, mapping, &schema),
            _ => merged.add(&schema),
        };
        if let Err(why) = fits {
            report.refused.push(refuse("schema", why));
            continue;
        }
        candidates.push(Candidate {
            url: object.url,
            size: object.size,
            partition,
            rows: file.num_rows(),
        });
    }
    report.registered = candidates.len();
    report.rows = candidates.iter().map(|c| c.rows).sum();
    report.bytes = candidates.iter().map(|c| c.size).sum();
    if r.adopt {
        report.adopted = Some(source.to_string());
    }
    if r.check || !report.refused.is_empty() {
        report.commits.clear();
        return Ok(report);
    }

    let table = match existing {
        Some(table) => table,
        None => {
            let schema = merged.schema(&partition)?;
            let fields = spec_fields(&schema)?;
            let mapping = NameMapping::of_fields(&fields).to_json();
            let partitioning: Vec<(&str, &str)> = partition.iter().map(|(c, _)| (*c, "identity")).collect();
            // The table's namespace and each above it that the ref lacks, in the same commit (NS-2).
            let known: HashSet<Vec<String>> = on.namespaces().await?.into_iter().map(|n| n.namespace).collect();
            let mut tx = on.transaction();
            for depth in 1..=r.namespace.len() {
                let level = &r.namespace[..depth];
                if !known.contains(&level.iter().map(|s| s.to_string()).collect::<Vec<_>>()) {
                    tx = tx.create_namespace(level);
                }
            }
            let (tx, id) = tx.create_table(NewTable {
                namespace: r.namespace,
                name: r.name,
                schema: &schema,
                location: r.location.clone(),
                cluster_key: vec![],
                partitioning,
                properties: vec![(mapping::PROPERTY, &mapping), (SOURCE_PROPERTY, source)],
            })?;
            let tx = if r.adopt { tx.own(id, &[source]) } else { tx };
            report.commits.push(tx.message("register").commit().await?.seq());
            on.table(r.namespace, r.name).await?
        }
    };
    let mut adopt = r.adopt && !report.created;
    let mut keep = !table.properties().contains_key(SOURCE_PROPERTY);
    for batch in candidates.chunks(r.batch.max(1)) {
        let adds = stream::iter(batch.iter().cloned().map(|c| {
            let (storage, table) = (storage.clone(), table.clone());
            async move { file_add(&storage, &table, &c).await }
        }))
        .buffered(CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;
        let tx = said(on.transaction().append(adds), &table, source, &mut keep, &mut adopt);
        report.commits.push(tx.commit().await?.seq());
    }
    if keep || adopt {
        let tx = said(on.transaction(), &table, source, &mut keep, &mut adopt);
        report.commits.push(tx.commit().await?.seq());
    }
    Ok(report)
}

#[derive(Debug, Clone)]
pub struct RegisterSchema<'a> {
    pub source: &'a str,
    pub namespace: &'a [&'a str],
    pub adopt: bool,
    pub check: bool,
    pub batch: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct SchemaReport {
    pub schema: String,
    pub source: String,
    pub tables: Vec<TableOutcome>,
}

impl SchemaReport {
    pub fn clean(&self) -> bool {
        self.tables
            .iter()
            .all(|t| t.error.is_none() && t.report.as_ref().is_some_and(|r| r.refused.is_empty()))
    }
}

impl std::fmt::Display for SchemaReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "schema {} from {}: {} tables",
            self.schema,
            self.source,
            self.tables.len()
        )?;
        for table in &self.tables {
            match (&table.report, &table.error) {
                (Some(report), _) => write!(
                    f,
                    "
{report}"
                )?,
                (None, Some(error)) => write!(
                    f,
                    "
{}: not registered: {error}",
                    table.name
                )?,
                (None, None) => {}
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TableOutcome {
    pub name: String,
    pub report: Option<Report>,
    pub error: Option<String>,
}

pub async fn register_schema(on: &Ref, storage: &Storage, r: &RegisterSchema<'_>) -> Result<SchemaReport> {
    let source = resolved(storage, r.source)?;
    let mut names: Vec<String> = Vec::new();
    for object in storage.listed(&source).await? {
        let relative = object.url[source.len()..].trim_start_matches('/');
        let Some((first, _)) = relative.split_once('/') else {
            if !(relative.starts_with('_') || relative.starts_with('.')) {
                return Err(Error::Invalid(format!(
                    "{source} holds files of its own, as {relative}: it is a table, which REGISTER TABLE takes"
                )));
            }
            continue;
        };
        if first.starts_with('_') || first.starts_with('.') || names.iter().any(|n| n == first) {
            continue;
        }
        if first.contains('=') {
            return Err(Error::Invalid(format!(
                "{source} is partitioned, as {first} is: it is a table, which REGISTER TABLE takes"
            )));
        }
        names.push(first.to_string());
    }
    names.sort();
    let mut report = SchemaReport {
        schema: r.namespace.join("."),
        source: source.clone(),
        tables: Vec::with_capacity(names.len()),
    };
    for name in names {
        let outcome = if name.ends_with(".db") {
            Err(format!(
                "{name} is a Hive database's directory: register it as a schema of its own, from {source}/{name}"
            ))
        } else {
            let table = Register {
                source: Some(&format!("{source}/{name}")),
                namespace: r.namespace,
                name: &name,
                partition: vec![],
                adopt: r.adopt,
                location: None,
                check: r.check,
                batch: r.batch,
            };
            register(on, storage, &table).await.map_err(|e| e.to_string())
        };
        report.tables.push(match outcome {
            Ok(table) => TableOutcome {
                name,
                report: Some(table),
                error: None,
            },
            Err(error) => TableOutcome {
                name,
                report: None,
                error: Some(error),
            },
        });
    }
    Ok(report)
}

fn said(mut tx: Transaction, table: &Table, source: &str, keep: &mut bool, adopt: &mut bool) -> Transaction {
    if std::mem::take(keep) {
        tx = tx.define(table.id(), json!({"properties": {SOURCE_PROPERTY: source}}));
    }
    if std::mem::take(adopt) {
        tx = tx.own(table.id(), &[source]);
    }
    tx.message("register")
}

async fn footer(storage: &Storage, object: &Listed) -> Result<std::result::Result<(ParquetMetaData, i32), String>> {
    if object.size < 12 {
        return Ok(Err(format!("{} bytes is too few for Parquet", object.size)));
    }
    let mut tail = storage.tail(&object.url, object.size, TAIL.min(object.size)).await?;
    let Some(length) = stats::footer_size(&tail).filter(|l| *l >= 0) else {
        return Ok(Err("no Parquet footer: the file does not end in PAR1".into()));
    };
    let needed = length as u64 + 8;
    if needed > object.size {
        return Ok(Err(format!("a footer of {length} bytes in a file of {}", object.size)));
    }
    if needed > tail.len() as u64 {
        tail = storage.tail(&object.url, object.size, needed).await?;
    }
    let end = tail.len() - 8;
    Ok(
        ParquetMetaDataReader::decode_metadata(&tail[end - length as usize..end])
            .map(|metadata| (metadata, length))
            .map_err(|e| format!("its footer does not read: {e}")),
    )
}

async fn file_add(storage: &Storage, table: &Table, c: &Candidate) -> Result<metalake_pg::records::FileAdd> {
    let listed = Listed {
        url: c.url.clone(),
        size: c.size,
        age: 0,
    };
    let (metadata, footer_size) = footer(storage, &listed)
        .await?
        .map_err(|why| Error::Corrupt(format!("{}: {why}", c.url)))?;
    let statistics = stats::of_footer(table, &metadata, &HashMap::new());
    Ok(statistics.into_file_add(
        table.id(),
        FileFacts {
            path: Some(c.url.clone()),
            content: None,
            file_size: c.size as i64,
            footer_size,
            footer: None,
            spec_id: table.spec_id().unwrap_or(0),
            partition: c.partition.clone(),
            sort_order_id: None,
        },
    ))
}

fn partition_of(relative: &str, declared: &[(&str, &str)]) -> std::result::Result<Value, String> {
    let directories: Vec<&str> = relative.split('/').collect();
    let directories = &directories[..directories.len() - 1];
    if directories.len() != declared.len() {
        let keys: Vec<&str> = declared.iter().map(|(c, _)| *c).collect();
        return Err(format!(
            "it lies {} directories deep, and the partition is [{}]",
            directories.len(),
            keys.join(", ")
        ));
    }
    let mut values = Vec::with_capacity(declared.len());
    for (directory, (column, ty)) in directories.iter().zip(declared) {
        let Some((key, raw)) = directory.split_once('=') else {
            return Err(format!("{directory} is not {column}=value"));
        };
        if unescaped(key) != *column {
            return Err(format!("{directory} is not {column}=value"));
        }
        let value = unescaped(raw);
        values.push(if value == NULL_PARTITION {
            Value::Null
        } else {
            typed(&value, ty).ok_or_else(|| format!("{column}={value} is not a {ty}"))?
        });
    }
    Ok(Value::Array(values))
}

fn typed(value: &str, ty: &str) -> Option<Value> {
    Some(match ty {
        "string" => json!(value),
        "int" => json!(value.parse::<i32>().ok()?),
        "long" => json!(value.parse::<i64>().ok()?),
        "boolean" => json!(value.parse::<bool>().ok()?),
        "date" => {
            let mut parts = value.splitn(3, '-').map(|p| p.parse::<u32>().ok());
            let (y, m, d) = (parts.next()??, parts.next()??, parts.next()??);
            let days = [
                31,
                if y % 4 == 0 && (y % 100 != 0 || y % 400 == 0) {
                    29
                } else {
                    28
                },
                31,
                30,
                31,
                30,
                31,
                31,
                30,
                31,
                30,
                31,
            ];
            if value.len() != 10 || !(1..=12).contains(&m) || d == 0 || d > days[m as usize - 1] {
                return None;
            }
            json!(value)
        }
        _ => return None,
    })
}

fn unescaped(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| (b as char).to_digit(16);
        match (
            bytes[i],
            bytes.get(i + 1).copied().and_then(hex),
            bytes.get(i + 2).copied().and_then(hex),
        ) {
            (b'%', Some(hi), Some(lo)) => {
                out.push((hi * 16 + lo) as u8);
                i += 3;
            }
            (b, _, _) => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn resolved(storage: &Storage, source: &str) -> Result<String> {
    storage.url_of(source)
}

fn partitioning_of(table: &Table) -> Result<Vec<(String, String)>> {
    let columns: HashMap<i32, (&str, &str)> = table
        .fields()
        .iter()
        .filter(|f| f.parent_field_id.is_none())
        .map(|f| (f.field_id, (f.name.as_str(), f.ty.as_str())))
        .collect();
    let spec = table
        .spec_id()
        .and_then(|id| table.specs().get(&id))
        .cloned()
        .unwrap_or(json!([]));
    spec.as_array()
        .into_iter()
        .flatten()
        .map(|f| {
            let column = f["source_ids"][0].as_i64().and_then(|i| columns.get(&(i as i32)));
            match (column, f["transform"].as_str()) {
                (Some((name, ty)), Some("identity")) if PARTITION_TYPES.contains(ty) => {
                    Ok((name.to_string(), ty.to_string()))
                }
                _ => Err(Error::Invalid(format!(
                    "{} is partitioned by {f}, which no directory says: only identity partitions of {} are registered",
                    table.name(),
                    PARTITION_TYPES.join(", ")
                ))),
            }
        })
        .collect()
}

fn discovered<'a>(relatives: impl Iterator<Item = &'a str> + Clone) -> Vec<(String, String)> {
    let directories = |relative: &'a str| {
        let mut parts: Vec<&str> = relative.split('/').collect();
        parts.pop();
        parts
            .into_iter()
            .map(|d| d.split_once('=').map(|(k, v)| (unescaped(k), unescaped(v))))
            .collect::<Option<Vec<(String, String)>>>()
    };
    let mut layouts: Vec<(Vec<String>, usize)> = Vec::new();
    for laid in relatives.clone().filter_map(directories) {
        let keys: Vec<String> = laid.into_iter().map(|(k, _)| k).collect();
        match layouts.iter_mut().find(|(seen, _)| *seen == keys) {
            Some((_, count)) => *count += 1,
            None => layouts.push((keys, 1)),
        }
    }
    let most = layouts.iter().map(|(_, count)| *count).max().unwrap_or(0);
    let Some((keys, _)) = layouts.into_iter().find(|(_, count)| *count == most) else {
        return vec![];
    };
    let mut values: Vec<Vec<String>> = vec![vec![]; keys.len()];
    for laid in relatives.filter_map(directories) {
        if laid.iter().map(|(k, _)| k).eq(keys.iter()) {
            for (at, (_, value)) in laid.into_iter().enumerate() {
                if value != NULL_PARTITION {
                    values[at].push(value);
                }
            }
        }
    }
    keys.into_iter()
        .zip(values)
        .map(|(key, values)| (key, discovered_type(&values).to_string()))
        .collect()
}

fn discovered_type(values: &[String]) -> &'static str {
    let integer = |v: &str| {
        let digits = v.strip_prefix('-').unwrap_or(v);
        !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) && (digits == "0" || !digits.starts_with('0'))
    };
    if values.is_empty() {
        "string"
    } else if values.iter().all(|v| v.len() == 10 && typed(v, "date").is_some()) {
        "date"
    } else if values.iter().all(|v| integer(v) && v.parse::<i32>().is_ok()) {
        "int"
    } else if values.iter().all(|v| integer(v) && v.parse::<i64>().is_ok()) {
        "long"
    } else {
        "string"
    }
}

fn check_partitioning(table: &Table, declared: &[(&str, &str)]) -> Result<()> {
    let names: HashMap<i32, &str> = table
        .fields()
        .iter()
        .filter(|f| f.parent_field_id.is_none())
        .map(|f| (f.field_id, f.name.as_str()))
        .collect();
    let spec = table
        .spec_id()
        .and_then(|id| table.specs().get(&id))
        .cloned()
        .unwrap_or(json!([]));
    let has: Vec<(String, String)> = spec
        .as_array()
        .into_iter()
        .flatten()
        .map(|f| {
            let source = f["source_ids"][0]
                .as_i64()
                .and_then(|i| names.get(&(i as i32)).copied());
            (
                source.unwrap_or("?").to_string(),
                f["transform"].as_str().unwrap_or("?").to_string(),
            )
        })
        .collect();
    let wanted: Vec<(String, String)> = declared
        .iter()
        .map(|(c, _)| (c.to_string(), "identity".into()))
        .collect();
    if has != wanted {
        return Err(Error::Invalid(format!(
            "{} is partitioned by {has:?}, not by {wanted:?} as declared",
            table.name()
        )));
    }
    Ok(())
}

fn fits_table(table: &Table, mapping: &NameMapping, schema: &Schema) -> std::result::Result<(), String> {
    let mapped = mapping.apply(schema);
    let fields: HashMap<i32, &str> = table.fields().iter().map(|f| (f.field_id, f.ty.as_str())).collect();
    for column in mapped.fields() {
        let id = column
            .metadata()
            .get(schema::FIELD_ID)
            .and_then(|i| i.parse::<i32>().ok());
        let Some(ty) = id.and_then(|i| fields.get(&i)) else {
            return Err(format!("{} is a column the table lacks", column.name()));
        };
        if let Ok(file) = spec_type(column.data_type())
            && file != *ty
        {
            return Err(format!("{} is a {file}, and the table's is a {ty}", column.name()));
        }
    }
    Ok(())
}

#[derive(Debug, Default)]
struct Merged {
    columns: BTreeMap<usize, ArrowField>,
    at: HashMap<String, usize>,
    files: usize,
    seen: HashMap<String, usize>,
}

impl Merged {
    fn add(&mut self, schema: &Schema) -> std::result::Result<(), String> {
        for column in schema.fields() {
            if let Some(at) = self.at.get(column.name()) {
                let known = &self.columns[at];
                if known.data_type() != column.data_type() {
                    return Err(format!(
                        "{} is a {}, and another file's is a {}",
                        column.name(),
                        column.data_type(),
                        known.data_type()
                    ));
                }
            }
        }
        for column in schema.fields() {
            if !self.at.contains_key(column.name()) {
                let at = self.columns.len();
                self.at.insert(column.name().clone(), at);
                self.columns.insert(
                    at,
                    column
                        .as_ref()
                        .clone()
                        .with_nullable(column.is_nullable() || self.files > 0),
                );
            }
            *self.seen.entry(column.name().clone()).or_default() += 1;
        }
        self.files += 1;
        Ok(())
    }

    fn schema(&self, partition: &[(&str, &str)]) -> Result<Schema> {
        let mut fields: Vec<ArrowField> = self
            .columns
            .values()
            .map(|c| {
                let everywhere = self.seen.get(c.name()) == Some(&self.files);
                c.clone().with_nullable(c.is_nullable() || !everywhere)
            })
            .collect();
        for (column, ty) in partition {
            if !self.at.contains_key(*column) {
                fields.push(ArrowField::new(*column, schema::arrow_type(ty)?, true));
            }
        }
        if fields.is_empty() {
            return Err(Error::Invalid("the source holds no Parquet file to register".into()));
        }
        Ok(Schema::new(fields))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::DataType;

    #[test]
    fn partition_discovered() {
        let found = |paths: &[&str]| -> Vec<(String, String)> { discovered(paths.iter().copied()) };
        let pairs = |p: &[(&str, &str)]| -> Vec<(String, String)> {
            p.iter().map(|(c, t)| (c.to_string(), t.to_string())).collect()
        };
        assert_eq!(
            found(&["dt=2024-01-02/a.parquet", "dt=2024-01-03/b.parquet"]),
            pairs(&[("dt", "date")])
        );
        assert_eq!(
            found(&[
                "year=2024/month=1/a",
                "year=2024/month=12/b",
                "year=2025/month=__HIVE_DEFAULT_PARTITION__/c"
            ]),
            pairs(&[("year", "int"), ("month", "int")])
        );
        assert_eq!(found(&["id=3000000000/a", "id=-1/b"]), pairs(&[("id", "long")]));
        for value in ["007", "+5", "2024-1-02", "ES"] {
            assert_eq!(found(&[&format!("c={value}/a")]), pairs(&[("c", "string")]), "{value}");
        }
        assert_eq!(found(&["d=2024%2D01%2D02/a"]), pairs(&[("d", "date")]));
        assert_eq!(
            found(&["region=EU/a", "year=2024/b", "year=2025/c"]),
            pairs(&[("year", "int")])
        );
        assert_eq!(found(&["k=1/a", "region=EU/b"]), pairs(&[("k", "int")]));
        assert!(found(&["a.parquet"]).is_empty());
        assert!(found(&["data/a.parquet", "data/b.parquet"]).is_empty());
        assert!(found(&["a.parquet", "b.parquet", "k=1/c"]).is_empty());
        assert!(found(&[]).is_empty());
    }

    #[test]
    fn source_resolved_on_the_store() {
        let memory = Storage::from_store(
            "memory:///wh",
            std::sync::Arc::new(object_store::memory::InMemory::new()),
        )
        .unwrap();
        assert_eq!(resolved(&memory, "/wh/hive/t/").unwrap(), "memory:///wh/hive/t");
        assert_eq!(resolved(&memory, "wh/hive/t").unwrap(), "memory:///wh/hive/t");
        assert_eq!(resolved(&memory, "memory:///wh/hive/t").unwrap(), "memory:///wh/hive/t");
        assert!(resolved(&memory, "s3://other/t").is_err());
    }

    #[test]
    fn partition_from_directories() {
        let declared = [("dt", "date"), ("country", "string")];
        assert_eq!(
            partition_of("dt=2024-01-02/country=ES/part-0.parquet", &declared),
            Ok(json!(["2024-01-02", "ES"]))
        );
        assert_eq!(
            partition_of("dt=2024-01-02/country=a%3Ab/x.parquet", &declared),
            Ok(json!(["2024-01-02", "a:b"])),
            "unescaped as Hive escapes"
        );
        assert_eq!(
            partition_of("dt=__HIVE_DEFAULT_PARTITION__/country=ES/x.parquet", &declared),
            Ok(json!([null, "ES"]))
        );
        for (relative, why) in [
            ("dt=2024-13-01/country=ES/x.parquet", "is not a date"),
            ("country=ES/dt=2024-01-02/x.parquet", "is not dt=value"),
            ("dt=2024-01-02/x.parquet", "1 directories deep"),
            ("x.parquet", "0 directories deep"),
        ] {
            let refused = partition_of(relative, &declared).unwrap_err();
            assert!(refused.contains(why), "{relative}: {refused}");
        }
        assert_eq!(partition_of("x.parquet", &[]), Ok(json!([])));
        assert_eq!(partition_of("n=7/x.parquet", &[("n", "int")]), Ok(json!([7])));
        assert!(partition_of("n=x/x.parquet", &[("n", "long")]).is_err());
        assert!(typed("2024-02-29", "date").is_some() && typed("2023-02-29", "date").is_none());
    }

    #[test]
    fn merged_schema_by_name() {
        let a = Schema::new(vec![
            ArrowField::new("k", DataType::Int64, false),
            ArrowField::new("v", DataType::Utf8, true),
        ]);
        let b = Schema::new(vec![
            ArrowField::new("k", DataType::Int64, false),
            ArrowField::new("w", DataType::Int32, false),
        ]);
        let mut merged = Merged::default();
        merged.add(&a).unwrap();
        merged.add(&b).unwrap();
        let schema = merged.schema(&[("dt", "date")]).unwrap();
        let shape: Vec<(&str, bool)> = schema
            .fields()
            .iter()
            .map(|f| (f.name().as_str(), f.is_nullable()))
            .collect();
        assert_eq!(
            shape,
            [("k", false), ("v", true), ("w", true), ("dt", true)],
            "k in every file and required; w only in the second; dt from the directories"
        );
        let clash = Schema::new(vec![ArrowField::new("k", DataType::Utf8, true)]);
        assert!(merged.add(&clash).unwrap_err().contains("k is a Utf8"));
    }
}
