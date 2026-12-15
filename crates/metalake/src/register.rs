//! Registering files in place: the Parquet files under a prefix of the lake's store become a table's, by commits of the
//! catalog's rows and no byte copied, as when a Hive table is moved under MetaLake. Each file keeps its path; the table
//! writes what is new under its own location, and owns the source only when it adopts it (OWN-1, OWN-2).
//!
//! A run plans first: it lists the source, reads each file's footer and directories, and settles the schema. A file
//! that does not fit is refused, and a run with a refusal commits nothing, so that a table never silently lacks part of
//! its data. Then it commits: the table's creation, with its name mapping (ENG-4), then the files in batches, their
//! statistics read through the mapping (ENG-3). A run again adds only what the table does not hold, so a run that
//! failed is resumed by running it again.

use std::collections::{BTreeMap, HashMap, HashSet};

use std::sync::Arc;

use arrow_schema::{DataType, Field as ArrowField, Fields, Schema};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use metalake_errors::{
    Cause, ColumnNotFound, ColumnTypeMismatch, InternalErrorWrite, InvalidParquetFile, InvalidRegisterFieldId,
    InvalidRegisterPartitionField, InvalidRegisterSchemaSource, MissingRegisterSource, NameMappingNotFound,
    RegisterFilesNotFound, RegisterPartitionConflict, UnsupportedRegisterPartition,
};
use parquet::arrow::parquet_to_arrow_schema;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use serde::Serialize;
use serde_json::{Value, json};

use crate::catalog::Ref;
use crate::error::{Error, Result};
use crate::mapping::{self, NameMapping};
use crate::scan::Scan;
use crate::schema::{self, spec_fields_keeping_ids, spec_type};
use crate::stats::{self, FileFacts};
use crate::storage::{Listed, Storage};
use crate::table::Table;
use crate::write::{FOOTER_MAX_BYTES, NewTable, Transaction};

/// Footers read at once.
const CONCURRENCY: usize = 32;
/// Files of one commit.
pub const BATCH: usize = 10_000;
/// What a first request of a file's tail fetches: most footers, and their length.
const TAIL: u64 = 64 * 1024;
/// The partition types a directory's value is read as.
const PARTITION_TYPES: [&str; 5] = ["string", "int", "long", "date", "boolean"];
/// Hive's name of a null partition value.
const NULL_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";
/// The table's property that keeps where it was registered from, as a URL of the lake's store: a run again with no
/// source registers from there.
pub const SOURCE_PROPERTY: &str = "metalake.register.source";

/// What to register.
#[derive(Debug, Clone)]
pub struct Register<'a> {
    /// The prefix whose files are registered, on the lake's store: a URL of it, or a path in it, `/user/hive/…`, which
    /// the store's scheme and authority are put before. None registers again from where the table was registered from.
    pub source: Option<&'a str>,
    pub namespace: &'a [&'a str],
    pub name: &'a str,
    /// The directories' keys that are partition columns, in order, each with its type. Empty, they are found: a new
    /// table's from the directories (discovery), an existing one's from its partition spec. Given, a new table's are
    /// these, and an existing one's must be these.
    pub partition: Vec<(&'a str, &'a str)>,
    /// The table owns the source from this run's first commit (OWN-2).
    pub adopt: bool,
    /// Where the table writes what is new; the warehouse's, by name, when not given.
    pub location: Option<String>,
    /// Plan and report, committing nothing.
    pub check: bool,
    pub batch: usize,
}

/// What a run did, or would do with `check`.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Report {
    pub table: String,
    /// The source, as a URL of the lake's store.
    pub source: String,
    /// The table's partition columns and their types: found or given for a new table, its own for an existing one.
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

/// A file a run refuses, the rule it breaks, and why: the condition it is refused with, its parameters, and its
/// message.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Refusal {
    pub path: String,
    pub rule: &'static str,
    pub condition: String,
    pub params: BTreeMap<String, String>,
    pub why: String,
}

/// A failure as a report keeps it: its condition, its parameters (each its wire form), and its message.
fn described(error: &Error) -> (String, BTreeMap<String, String>, String) {
    let condition = error.condition();
    let params = condition
        .params()
        .into_iter()
        .map(|(n, v)| (n.to_string(), v))
        .collect();
    (condition.name(), params, condition.message())
}

/// A file that fits, as the plan found it.
#[derive(Debug, Clone)]
struct Candidate {
    url: String,
    size: u64,
    partition: Value,
    rows: i64,
}

/// Registers the files under `r.source` as table `r.namespace.r.name` on `on`, creating it on the first run.
pub async fn register(on: &Ref, storage: &Storage, r: &Register<'_>) -> Result<Report> {
    for (column, ty) in &r.partition {
        if !PARTITION_TYPES.contains(ty) {
            return Err(Error::new(
                InvalidRegisterPartitionField::new(column.to_string())
                    .column(column.to_string())
                    .r#type(ty.to_string())
                    .unsupported_type(),
            ));
        }
    }
    let existing = match on.table(r.namespace, r.name).await {
        Ok(table) => Some(table),
        Err(e) if e.is("TABLE_NOT_FOUND") => None,
        Err(e) => return Err(e),
    };
    let name = format!("{}.{}", r.namespace.join("."), r.name);
    let source = match (r.source, &existing) {
        (Some(source), _) => resolved(storage, source)?,
        (None, Some(table)) => table
            .properties()
            .get(SOURCE_PROPERTY)
            .cloned()
            .ok_or_else(|| Error::new(MissingRegisterSource::new(name.to_string(), on.name()).no_source()))?,
        (None, None) => {
            return Err(Error::new(
                MissingRegisterSource::new(name.to_string(), on.name()).table_not_found(),
            ));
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
    // The partition: an existing table's own, which a declared one must be; else the declared one, or, none declared,
    // the one the directories show, found once the source is listed.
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
        Some(table) => Some(
            NameMapping::of_table(table)?
                .ok_or_else(|| Error::new(NameMappingNotFound::new(&report.table, on.name())))?,
        ),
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

    // The plan: what fits, what is refused, and the schema the files give.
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
            // Only what plans the run is held for every file: the footers' bytes are read again as each is added.
            let footer = footer(&storage, &object).await?.map(|(metadata, _)| metadata);
            Ok::<_, Error>((object, relative, footer))
        }
    }))
    .buffered(CONCURRENCY)
    .try_collect::<Vec<_>>()
    .await?;

    let mut merged = Merged::default();
    let mut candidates = Vec::new();
    for (object, relative, footer) in read {
        let refuse = |rule, error: Error| {
            let (condition, params, why) = described(&error);
            Refusal {
                path: object.url.clone(),
                rule,
                condition,
                params,
                why,
            }
        };
        let metadata = match footer {
            Ok(metadata) => metadata,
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
                let unsupported = InvalidParquetFile::new(object.url.as_str()).cause(Cause::of(e));
                report
                    .refused
                    .push(refuse("schema", Error::new(unsupported.unsupported_schema())));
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

    // The commits: the table, then its files in batches.
    let table = match existing {
        Some(table) => table,
        None => {
            let schema = merged.schema(&partition, source)?;
            let fields = spec_fields_keeping_ids(&schema)?;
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
            // A column that carries a field id keeps it: it is read by it (ENG-3, step 1).
            let (tx, id) = tx.create_table_keeping_field_ids(NewTable {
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
    // A table that keeps no source, as one registered before it was kept, keeps this one from this run on.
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
    // Nothing new: the source kept, or owned, by a commit of its own.
    if keep || adopt {
        let tx = said(on.transaction(), &table, source, &mut keep, &mut adopt);
        report.commits.push(tx.commit().await?.seq());
    }
    Ok(report)
}

/// What to register as a schema: each prefix right under `source` a table of `namespace`, by its name.
#[derive(Debug, Clone)]
pub struct RegisterSchema<'a> {
    /// A prefix of the lake's store, as a path in it or a URL of it: a Hive database's directory, say.
    pub source: &'a str,
    pub namespace: &'a [&'a str],
    pub adopt: bool,
    pub check: bool,
    pub batch: usize,
}

/// What registering a schema did to each of its tables, or would do with `check`.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct SchemaReport {
    pub schema: String,
    /// The source, as a URL of the lake's store.
    pub source: String,
    /// Each table, in the order of their names.
    pub tables: Vec<TableOutcome>,
}

impl SchemaReport {
    /// Whether every table registered, or would: none refused a file, none failed.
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

/// One table of a schema: its report, or why it was not registered at all: the message, the condition and its
/// parameters.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TableOutcome {
    pub name: String,
    pub report: Option<Report>,
    pub error: Option<String>,
    pub condition: Option<String>,
    pub params: BTreeMap<String, String>,
}

/// Registers each prefix right under `r.source` as a table of `r.namespace`, named as its prefix is: a Hive
/// database's directory becomes a schema with its tables. Each table is registered as `register` does, in commits of
/// its own: one refused or failing leaves the others registered, and says why. Run again, it adds what is new to each
/// table and registers the tables new under the prefix.
///
/// A prefix is not a schema when files lie right under it, or its prefixes are `k=v`: it is then a table, which
/// `register` takes. A prefix under it named as a Hive database is (`ventas.db`) is refused, a schema under a schema.
pub async fn register_schema(on: &Ref, storage: &Storage, r: &RegisterSchema<'_>) -> Result<SchemaReport> {
    let source = resolved(storage, r.source)?;
    let mut names: Vec<String> = Vec::new();
    for object in storage.listed(&source).await? {
        let relative = object.url[source.len()..].trim_start_matches('/');
        let Some((first, _)) = relative.split_once('/') else {
            if !(relative.starts_with('_') || relative.starts_with('.')) {
                return Err(Error::new(
                    InvalidRegisterSchemaSource::new(r.namespace.join("."), source.to_string())
                        .path(relative)
                        .files_at_root(),
                ));
            }
            continue;
        };
        if first.starts_with('_') || first.starts_with('.') || names.iter().any(|n| n == first) {
            continue;
        }
        if first.contains('=') {
            return Err(Error::new(
                InvalidRegisterSchemaSource::new(r.namespace.join("."), source.to_string())
                    .path(first)
                    .partitioned(),
            ));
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
            Err(Error::new(
                InvalidRegisterSchemaSource::new(r.namespace.join("."), source.to_string())
                    .path(name.as_str())
                    .hive_database(),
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
            register(on, storage, &table).await
        };
        report.tables.push(match outcome {
            Ok(table) => TableOutcome {
                name,
                report: Some(table),
                error: None,
                condition: None,
                params: BTreeMap::new(),
            },
            Err(error) => {
                let (condition, params, message) = described(&error);
                TableOutcome {
                    name,
                    report: None,
                    error: Some(message),
                    condition: Some(condition),
                    params,
                }
            }
        });
    }
    Ok(report)
}

/// A commit of a run, with what its first also says of the table: its source kept, then the source owned, each once.
/// A definition replaces the table's changes and `own` adds to them, so in that order.
fn said(mut tx: Transaction, table: &Table, source: &str, keep: &mut bool, adopt: &mut bool) -> Transaction {
    if std::mem::take(keep) {
        tx = tx.define(table.id(), json!({"properties": {SOURCE_PROPERTY: source}}));
    }
    if std::mem::take(adopt) {
        tx = tx.own(table.id(), &[source]);
    }
    tx.message("register")
}

/// A file's footer, decoded and as its bytes: its tail, then the rest of the footer if the tail was short. A file that
/// is not Parquet is a refusal, not an error.
async fn footer(storage: &Storage, object: &Listed) -> Result<std::result::Result<(ParquetMetaData, Bytes), Error>> {
    let invalid = || InvalidParquetFile::new(object.url.as_str()).size(object.size);
    if object.size < 12 {
        return Ok(Err(Error::new(invalid().too_small())));
    }
    let mut tail = storage.tail(&object.url, object.size, TAIL.min(object.size)).await?;
    let Some(length) = stats::footer_size(&tail).filter(|l| *l >= 0) else {
        return Ok(Err(Error::new(invalid().no_footer())));
    };
    let needed = length as u64 + 8;
    if needed > object.size {
        return Ok(Err(Error::new(invalid().footer(length as u64).footer_too_large())));
    }
    if needed > tail.len() as u64 {
        tail = storage.tail(&object.url, object.size, needed).await?;
    }
    let end = tail.len() - 8;
    let footer = tail.slice(end - length as usize..end);
    Ok(ParquetMetaDataReader::decode_metadata(&footer)
        .map(|metadata| (metadata, footer))
        .map_err(|e| Error::new(invalid().cause(Cause::of(e)).malformed_footer())))
}

/// The file's row, ready to commit: its statistics from its footer, read again, through the table's mapping (ENG-3), and
/// the footer itself, which the catalog serves to readers (FTR-1) unless it is longer than the catalog keeps.
async fn file_add(storage: &Storage, table: &Table, c: &Candidate) -> Result<metalake_pg::records::FileAdd> {
    let listed = Listed {
        url: c.url.clone(),
        size: c.size,
        age: 0,
    };
    let (metadata, footer) = footer(storage, &listed)
        .await?
        // The file's own condition (INVALID_PARQUET_FILE), whole, as the cause of a footer that read when registered.
        .map_err(|why| Error::with_cause(InternalErrorWrite::malformed_registered_footer_with(&c.url, |s| s), why))?;
    let statistics = stats::of_footer(table, &metadata, &HashMap::new());
    Ok(statistics.into_file_add(
        table.id(),
        FileFacts {
            path: Some(c.url.clone()),
            content: None,
            file_size: c.size as i64,
            footer_size: footer.len() as i32,
            footer: (footer.len() <= FOOTER_MAX_BYTES).then(|| footer.to_vec()),
            spec_id: table.spec_id().unwrap_or(0),
            partition: c.partition.clone(),
            sort_order_id: None,
        },
    ))
}

/// The partition of a file from the directories between the source and its name: `k=v` for each declared column, in
/// order, unescaped as Hive escapes them, each value in Iceberg's JSON single value (PAR-2).
fn partition_of(relative: &str, declared: &[(&str, &str)]) -> std::result::Result<Value, Error> {
    let directories: Vec<&str> = relative.split('/').collect();
    let directories = &directories[..directories.len() - 1];
    if directories.len() != declared.len() {
        let keys: Vec<&str> = declared.iter().map(|(c, _)| *c).collect();
        let deep = InvalidRegisterPartitionField::new(keys.join(", ")).value(directories.len().to_string());
        return Err(Error::new(deep.depth_mismatch()));
    }
    let mut values = Vec::with_capacity(declared.len());
    for (directory, (column, ty)) in directories.iter().zip(declared) {
        let Some((key, raw)) = directory.split_once('=') else {
            return Err(malformed(column, ty, directory));
        };
        if unescaped(key) != *column {
            return Err(malformed(column, ty, directory));
        }
        let value = unescaped(raw);
        values.push(if value == NULL_PARTITION {
            Value::Null
        } else {
            typed(&value, ty).ok_or_else(|| malformed(column, ty, directory))?
        });
    }
    Ok(Value::Array(values))
}

/// A directory that is not `column=value`, or whose value is not a `ty`.
fn malformed(column: &str, ty: &str, directory: &str) -> Error {
    Error::new(
        InvalidRegisterPartitionField::new(column)
            .r#type(ty)
            .value(directory)
            .malformed(),
    )
}

/// A directory's value as a partition value of `ty`, in Iceberg's JSON single value.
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

/// A directory's text as Hive escapes it, `%3A` for `:`.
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

/// The table's partitioning is the one a later run declares: identity fields over those columns, in order.
/// The source as a URL of the lake's store: a path in it, `/user/hive/…` or `raw/orders`, after the store's scheme and
/// authority; a URL, as it is, refused unless it is on the store, so that the catalog holds one spelling of it.
fn resolved(storage: &Storage, source: &str) -> Result<String> {
    storage.url_of(source)
}

/// An existing table's partition, as `register` takes one: each identity field's source column and its type.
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
                _ => Err(Error::new(UnsupportedRegisterPartition::new(
                    (f["name"].as_str().unwrap_or_default()).to_string(),
                    table.name(),
                    (column.map_or("", |(name, _)| *name)).to_string(),
                ))),
            }
        })
        .collect()
}

/// The partition the directories show, partition discovery: the `k=v` keys most files lie under, in order (the first
/// seen of those as many), each typed by every value it takes in those files. `date` when each is `YYYY-MM-DD`; `int`, or
/// `long` past 32 bits, when each is an integer written with no leading zero; `string` otherwise, as `007` is. Hive's
/// null takes no part. A file laid out otherwise is refused by [`partition_of`], saying how.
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

/// The narrowest type every value reads as.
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
        return Err(Error::new(RegisterPartitionConflict::new(
            wanted.iter().map(|(c, _)| c.as_str()).collect::<Vec<_>>().join(", "),
            table.name(),
            format!("{wanted:?}"),
            format!("{has:?}"),
        )));
    }
    Ok(())
}

/// Whether a file's columns are the table's: each top-level column named by the mapping, of the field's type.
fn fits_table(table: &Table, mapping: &NameMapping, schema: &Schema) -> std::result::Result<(), Error> {
    // A column that carries a field id is read by it (ENG-3, step 1), whatever the mapping says: the id must be the
    // table's field of that name, or of a name it had.
    for (path, id) in own_ids(schema) {
        let column = path.join(".");
        let Some(field) = table.fields().iter().find(|f| f.field_id == id) else {
            return Err(Error::new(
                ColumnNotFound::new(column.as_str())
                    .table(table.name())
                    .usage("register")
                    .field_id(),
            ));
        };
        let name = path.last().map(String::as_str).unwrap_or_default();
        if !mapping
            .names_of(id)
            .is_some_and(|names| names.iter().any(|n| n == name))
        {
            return Err(Error::new(
                InvalidRegisterFieldId::new(column.as_str(), id.to_string())
                    .expected(field.name.as_str())
                    .name_mismatch(),
            ));
        }
    }
    let mapped = mapping.apply(schema);
    let fields: HashMap<i32, &str> = table.fields().iter().map(|f| (f.field_id, f.ty.as_str())).collect();
    for column in mapped.fields() {
        let id = column
            .metadata()
            .get(schema::FIELD_ID)
            .and_then(|i| i.parse::<i32>().ok());
        let Some(ty) = id.and_then(|i| fields.get(&i)) else {
            return Err(Error::new(
                ColumnNotFound::new(column.name().as_str())
                    .table(table.name())
                    .usage("register"),
            ));
        };
        if let Ok(file) = spec_type(column.data_type())
            && file != *ty
        {
            return Err(Error::new(ColumnTypeMismatch::new(column.name().as_str(), file, *ty)));
        }
    }
    Ok(())
}

/// The schema of a first run: the files' top-level columns, by name, in the order first seen; one missing from a file
/// is optional.
#[derive(Debug, Default)]
struct Merged {
    columns: BTreeMap<usize, ArrowField>,
    at: HashMap<String, usize>,
    files: usize,
    seen: HashMap<String, usize>,
    /// The field id each column's path carries in the files that give it one, and the path of each id.
    ids: HashMap<Vec<String>, i32>,
    paths: HashMap<i32, Vec<String>>,
}

impl Merged {
    fn add(&mut self, schema: &Schema) -> std::result::Result<(), Error> {
        // Each column one id and each id one column, in this file and across the files.
        let found = own_ids(schema);
        let mut here: HashMap<i32, &Vec<String>> = HashMap::new();
        for (path, id) in &found {
            let refused = |other: &[String]| {
                InvalidRegisterFieldId::new(path.join(".").as_str(), id.to_string()).expected(other.join(".").as_str())
            };
            if let Some(other) = here.insert(*id, path) {
                return Err(Error::new(refused(other).id_conflict()));
            }
            if let Some(known) = self.ids.get(path).filter(|known| *known != id) {
                return Err(Error::new(
                    InvalidRegisterFieldId::new(path.join(".").as_str(), id.to_string())
                        .expected(known.to_string())
                        .column_conflict(),
                ));
            }
            if let Some(other) = self.paths.get(id).filter(|other| *other != path) {
                return Err(Error::new(refused(other).id_conflict()));
            }
        }
        for column in schema.fields() {
            if let Some(at) = self.at.get(column.name()) {
                let known = &self.columns[at];
                if stripped(known.data_type()) != stripped(column.data_type()) {
                    return Err(Error::new(ColumnTypeMismatch::new(
                        column.name().as_str(),
                        column.data_type().to_string(),
                        known.data_type().to_string(),
                    )));
                }
            }
        }
        for column in schema.fields() {
            if !self.at.contains_key(column.name()) {
                let at = self.columns.len();
                self.at.insert(column.name().clone(), at);
                // A column first seen after some files is missing from them.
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
        for (path, id) in found {
            self.paths.insert(id, path.clone());
            self.ids.insert(path, id);
        }
        self.files += 1;
        Ok(())
    }

    /// The table's schema: the files' columns, each optional unless every file has it as required, then the partition
    /// columns no file holds, of their declared types. `source` is where the files are, which a refusal names.
    fn schema(&self, partition: &[(&str, &str)], source: &str) -> Result<Schema> {
        let mut fields: Vec<ArrowField> = self
            .columns
            .values()
            .map(|c| {
                let everywhere = self.seen.get(c.name()) == Some(&self.files);
                identified(c, vec![c.name().clone()], &self.ids).with_nullable(c.is_nullable() || !everywhere)
            })
            .collect();
        for (column, ty) in partition {
            if !self.at.contains_key(*column) {
                fields.push(ArrowField::new(*column, schema::arrow_type(ty)?, true));
            }
        }
        if fields.is_empty() {
            return Err(Error::new(RegisterFilesNotFound::new(source)));
        }
        Ok(Schema::new(fields))
    }
}

/// The field id of each column of a file that carries one, by its path of names as the specification names them.
fn own_ids(schema: &Schema) -> Vec<(Vec<String>, i32)> {
    let mut found = Vec::new();
    let mut stack: Vec<(Vec<String>, &ArrowField)> = schema
        .fields()
        .iter()
        .map(|f| (vec![f.name().clone()], f.as_ref()))
        .collect();
    while let Some((path, field)) = stack.pop() {
        for (name, child) in schema::children_of(field.data_type()) {
            let mut under = path.clone();
            under.push(name);
            stack.push((under, child));
        }
        if let Some(id) = schema::own_id(field) {
            found.push((path, id));
        }
    }
    found.sort();
    found
}

/// A column with the field ids the files give its path and what lies under it, and no other.
fn identified(field: &ArrowField, path: Vec<String>, ids: &HashMap<Vec<String>, i32>) -> ArrowField {
    let under = |name: &str| {
        let mut path = path.clone();
        path.push(name.to_string());
        path
    };
    let ty = match field.data_type() {
        DataType::Struct(fs) => DataType::Struct(
            fs.iter()
                .map(|c| identified(c, under(c.name()), ids))
                .collect::<Fields>(),
        ),
        DataType::List(e) => DataType::List(Arc::new(identified(e, under("element"), ids))),
        DataType::LargeList(e) => DataType::LargeList(Arc::new(identified(e, under("element"), ids))),
        DataType::Map(entries, sorted) => match entries.data_type() {
            DataType::Struct(kv) if kv.len() == 2 => {
                let kv = Fields::from(vec![
                    identified(&kv[0], under("key"), ids),
                    identified(&kv[1], under("value"), ids),
                ]);
                DataType::Map(
                    Arc::new(entries.as_ref().clone().with_data_type(DataType::Struct(kv))),
                    *sorted,
                )
            }
            _ => field.data_type().clone(),
        },
        other => other.clone(),
    };
    let mut metadata = field.metadata().clone();
    metadata.remove(schema::FIELD_ID);
    if let Some(id) = ids.get(&path) {
        metadata.insert(schema::FIELD_ID.to_string(), id.to_string());
    }
    field.clone().with_data_type(ty).with_metadata(metadata)
}

/// A type with no field's metadata in it: two files' columns are of one type whatever ids they carry.
fn stripped(ty: &DataType) -> DataType {
    let bare = |f: &ArrowField| {
        f.clone()
            .with_data_type(stripped(f.data_type()))
            .with_metadata(HashMap::new())
    };
    match ty {
        DataType::Struct(fs) => DataType::Struct(fs.iter().map(|f| bare(f)).collect::<Fields>()),
        DataType::List(e) => DataType::List(Arc::new(bare(e))),
        DataType::LargeList(e) => DataType::LargeList(Arc::new(bare(e))),
        DataType::Map(entries, sorted) => DataType::Map(Arc::new(bare(entries)), *sorted),
        other => other.clone(),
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
        // A leading zero, a sign, a date not well formed, words: strings.
        for value in ["007", "+5", "2024-1-02", "ES"] {
            assert_eq!(found(&[&format!("c={value}/a")]), pairs(&[("c", "string")]), "{value}");
        }
        // Hive's escaping is undone before the type is found.
        assert_eq!(found(&["d=2024%2D01%2D02/a"]), pairs(&[("d", "date")]));
        // The layout most files share, whichever sorts first; the others are refused later. As many: the first seen.
        assert_eq!(
            found(&["region=EU/a", "year=2024/b", "year=2025/c"]),
            pairs(&[("year", "int")])
        );
        assert_eq!(found(&["k=1/a", "region=EU/b"]), pairs(&[("k", "int")]));
        // No directories, or one that is not k=v: no partition.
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
        let refused = resolved(&memory, "s3://other/t").unwrap_err();
        let report = &refused;
        assert_eq!(report.condition().name(), "WAREHOUSE_PATH_MISMATCH");
        assert_eq!(report.param("warehouse").as_deref(), Some("memory://"));
    }

    #[test]
    fn partition_from_directories() {
        let declared = [("dt", "date"), ("country", "string")];
        assert_eq!(
            partition_of("dt=2024-01-02/country=ES/part-0.parquet", &declared).ok(),
            Some(json!(["2024-01-02", "ES"]))
        );
        assert_eq!(
            partition_of("dt=2024-01-02/country=a%3Ab/x.parquet", &declared).ok(),
            Some(json!(["2024-01-02", "a:b"])),
            "unescaped as Hive escapes"
        );
        assert_eq!(
            partition_of("dt=__HIVE_DEFAULT_PARTITION__/country=ES/x.parquet", &declared).ok(),
            Some(json!([null, "ES"]))
        );
        for (relative, condition, value) in [
            (
                "dt=2024-13-01/country=ES/x.parquet",
                "INVALID_REGISTER_PARTITION_FIELD.MALFORMED",
                "dt=2024-13-01",
            ),
            (
                "country=ES/dt=2024-01-02/x.parquet",
                "INVALID_REGISTER_PARTITION_FIELD.MALFORMED",
                "country=ES",
            ),
            (
                "dt=2024-01-02/x.parquet",
                "INVALID_REGISTER_PARTITION_FIELD.DEPTH_MISMATCH",
                "1",
            ),
            ("x.parquet", "INVALID_REGISTER_PARTITION_FIELD.DEPTH_MISMATCH", "0"),
        ] {
            let refused = partition_of(relative, &declared).unwrap_err();
            assert_eq!(refused.condition().name(), condition, "{relative}");
            assert_eq!(refused.param("value").as_deref(), Some(value), "{relative}");
        }
        assert_eq!(partition_of("x.parquet", &[]).ok(), Some(json!([])));
        assert_eq!(partition_of("n=7/x.parquet", &[("n", "int")]).ok(), Some(json!([7])));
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
        let schema = merged.schema(&[("dt", "date")], "memory:///s").unwrap();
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
        let refused = merged.add(&clash).unwrap_err();
        assert_eq!(refused.condition().name(), "COLUMN_TYPE_MISMATCH");
        assert_eq!(refused.param("given_type").as_deref(), Some("Utf8"));
    }
}
