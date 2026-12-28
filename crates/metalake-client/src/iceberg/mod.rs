mod duckdb;
mod flink;
mod jars;
mod profile;
mod pyiceberg;
mod spark;
mod trino;

use std::collections::BTreeMap;

use metalake::{ICEBERG_METADATA, Ref, Table};
use serde::Serialize;
use serde_json::json;
use uuid::Uuid;

use metalake_errors::{InternalErrorTask, MissingTableList, TableNotFound};
pub use profile::{Artifact, Engine, FLINK, HADOOP, ICEBERG_JAVA, Profile, SCALA, SPARK, Store, Target, profile};

use crate::server::{self, Runtime};
use crate::{Error, Lake, Result};

const ON_COMMIT: &str = "on-commit";
const LOOKED_AT: i64 = 1000;

#[derive(Debug, Clone, Copy)]
pub struct Iceberg<'a> {
    lake: &'a Lake,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct IcebergTable {
    pub table: String,
    pub head: Option<i64>,
    pub written: Option<i64>,
    pub behind: i64,
    pub since: Option<String>,
    pub metadata: Option<String>,
}

impl Lake {
    pub fn iceberg(&self) -> Iceberg<'_> {
        Iceberg { lake: self }
    }
}

impl Iceberg<'_> {
    pub async fn ensure(&self) -> Result<Runtime> {
        let (identity, schema) = (self.lake.identity(), self.lake.schema().to_string());
        let postgres = self.lake.catalog_postgres()?;
        let auth = self.lake.catalog_auth()?.name();
        blocking(move || server::ensure(&identity, &postgres, &schema, auth)).await
    }

    pub async fn uri(&self) -> Result<String> {
        Ok(self.ensure().await?.url)
    }

    pub async fn stop(&self) -> Result<bool> {
        let (identity, schema) = (self.lake.identity(), self.lake.schema().to_string());
        blocking(move || server::stop(&identity, &schema)).await
    }

    pub async fn on_commit(&self, on: &str, tables: &[&str]) -> Result<Option<i64>> {
        self.set(on, tables, Some(ON_COMMIT)).await
    }

    pub async fn on_load(&self, on: &str, tables: &[&str]) -> Result<Option<i64>> {
        self.set(on, tables, None).await
    }

    async fn set(&self, on: &str, tables: &[&str], value: Option<&str>) -> Result<Option<i64>> {
        if tables.is_empty() {
            return Err(Error::new(MissingTableList::new(on)));
        }
        let on = self.lake.find_ref(on).await?;
        let mut found: BTreeMap<Uuid, (String, Table)> = BTreeMap::new();
        let mut missing = Vec::new();
        for name in tables {
            let path = crate::TablePath::parse_on(name, on.name())?;
            let namespace: Vec<&str> = path.namespace.iter().map(String::as_str).collect();
            match on.table(&namespace, &path.name).await {
                Ok(t) => {
                    found.insert(t.id(), (name.to_string(), t));
                }
                Err(e) if e.is("TABLE_NOT_FOUND") => missing.push(name.to_string()),
                Err(e) => return Err(e),
            }
        }
        if !missing.is_empty() {
            return Err(Error::new(
                TableNotFound::new((missing.join(", ")).to_string())
                    .r#ref(on.name())
                    .in_table_list(),
            ));
        }
        let mut changed = Vec::new();
        let mut transaction = on.transaction();
        for (id, (name, t)) in &found {
            let current = on.definition(t, None).await?;
            let now = current["properties"][ICEBERG_METADATA].as_str();
            let already = match value {
                Some(value) => now == Some(value),
                None => now.is_none(),
            };
            if !already {
                transaction = transaction.define(*id, json!({"properties": {ICEBERG_METADATA: value}}));
                changed.push(name.as_str());
            }
        }
        if changed.is_empty() {
            return Ok(None);
        }
        let when = value.unwrap_or("on-load");
        let message = format!("iceberg metadata {when}: {}", changed.join(", "));
        Ok(Some(transaction.message(message).commit().await?.seq()))
    }

    pub(crate) async fn state(&self, on: &Ref, t: &Table) -> Result<IcebergTable> {
        let storage = self.lake.storage()?;
        let (written, metadata) = latest_metadata(&storage, t.location()).await?;
        let snapshots = on.snapshots(t, LOOKED_AT).await?;
        let unwritten: Vec<_> = snapshots
            .iter()
            .filter(|s| written.is_none_or(|w| s.snapshot_id > w))
            .collect();
        Ok(IcebergTable {
            table: format!("{}.{}", t.namespace().join("."), t.name()),
            head: t.snapshot_id(),
            written,
            behind: unwritten.len() as i64,
            since: unwritten.last().and_then(|s| s.committed_at.clone()),
            metadata,
        })
    }

    pub async fn status(&self, on: &str) -> Result<Vec<IcebergTable>> {
        let on = self.lake.find_ref(on).await?;
        let marked = self
            .lake
            .catalog
            .tables_with_property(ICEBERG_METADATA, ON_COMMIT)
            .await?;
        let mut tables = Vec::new();
        for (_, id) in marked.into_iter().filter(|(ref_id, _)| *ref_id == on.id()) {
            let t = on.table_with_id(id).await?;
            tables.push(self.state(&on, &t).await?);
        }
        tables.sort_by(|a, b| a.table.cmp(&b.table));
        Ok(tables)
    }
}

async fn latest_metadata(storage: &metalake::Storage, location: &str) -> Result<(Option<i64>, Option<String>)> {
    let dir = format!("{}/metalake-metadata", location.trim_end_matches('/'));
    let found = storage.list(&dir).await?;
    let latest = found
        .into_iter()
        .filter_map(|(path, _)| {
            let name = path.rsplit('/').next()?;
            let seq = name.strip_prefix('v')?.split('-').next()?.parse::<i64>().ok()?;
            Some((seq, path))
        })
        .max_by_key(|(seq, _)| *seq);
    Ok(latest.map_or((None, None), |(seq, path)| (Some(seq), Some(path))))
}

async fn blocking<T: Send + 'static>(work: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| Error::new(InternalErrorTask::client()))?
}
