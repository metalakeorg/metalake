use arrow_schema::Schema;
use futures_util::TryStreamExt;
use metalake_errors::{ColumnNotFound, InvalidNewTableId, UnsupportedPartitionedWriteOnCreate};
use metalake_pg::Commit;
use metalake_pg::records::{FileAdd, FileRef, TableExpect};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::catalog::Ref;
use crate::error::{Error, Result};
use crate::partition::Transform;
use crate::recovery::{lost, repeat};
use crate::scan::Scan;
use crate::schema::{spec_fields, spec_fields_keeping_ids};
use crate::storage::Storage;
use crate::table::{Field, Table};
use crate::vectors::Deletes;
use crate::write::alter::{self, TableChange};
use crate::write::delete::{self, TableDeletes};

pub(crate) const ATTEMPTS: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Committed(i64),
    AlreadyApplied(i64),
}

impl Outcome {
    pub fn seq(self) -> i64 {
        match self {
            Self::Committed(s) | Self::AlreadyApplied(s) => s,
        }
    }
}

#[derive(Debug, Clone)]
pub struct NewTable<'a> {
    pub namespace: &'a [&'a str],
    pub name: &'a str,
    pub schema: &'a Schema,
    pub location: Option<String>,
    pub cluster_key: Vec<&'a str>,
    pub partitioning: Vec<(&'a str, &'a str)>,
    pub properties: Vec<(&'a str, &'a str)>,
}

#[derive(Debug, Clone)]
pub struct Transaction {
    on: Ref,
    files: Vec<FileAdd>,
    removed: Vec<FileRef>,
    deletes: Vec<TableDeletes>,
    expected: Vec<TableExpect>,
    changes: Map<String, Value>,
    namespaces: Vec<Value>,
    summaries: Map<String, Value>,
    replace: bool,
    app: Option<(String, i64)>,
    author: Option<String>,
    message: Option<String>,
}

impl Transaction {
    pub(crate) fn new(on: Ref) -> Self {
        Self {
            on,
            files: Vec::new(),
            removed: Vec::new(),
            deletes: Vec::new(),
            expected: Vec::new(),
            changes: Map::new(),
            namespaces: Vec::new(),
            summaries: Map::new(),
            replace: false,
            app: None,
            author: None,
            message: None,
        }
    }

    pub fn append(mut self, files: impl IntoIterator<Item = FileAdd>) -> Self {
        self.files.extend(files);
        self
    }

    pub fn remove(mut self, table: &Table, file_ids: impl IntoIterator<Item = i64>) -> Self {
        let table_id = table.id();
        self.removed
            .extend(file_ids.into_iter().map(|file_id| FileRef { table_id, file_id }));
        self
    }

    pub async fn replaces(self, table: &Table) -> Result<Self> {
        let tasks = Scan::new(self.on.catalog(), table).plan().await?;
        let ids: Vec<i64> = tasks.map_ok(|task| task.file_id).try_collect().await?;
        Ok(self.remove(table, ids).expect_unchanged(table))
    }

    pub fn delete(mut self, table: &Table, storage: &Storage, deletes: Deletes) -> Self {
        if !deletes.is_empty() {
            self.deletes.push(TableDeletes {
                table: table.clone(),
                storage: storage.clone(),
                deletes,
            });
        }
        self
    }

    pub fn replace(mut self) -> Self {
        self.replace = true;
        self
    }

    pub fn expect_unchanged(mut self, table: &Table) -> Self {
        self.expected.push(TableExpect {
            table_id: table.id(),
            snapshot_id: table.snapshot_id(),
        });
        self
    }

    pub fn expect_snapshot(mut self, table_id: Uuid, snapshot_id: Option<i64>) -> Self {
        self.expected.push(TableExpect { table_id, snapshot_id });
        self
    }

    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
            && self.removed.is_empty()
            && self.deletes.is_empty()
            && self.changes.is_empty()
            && self.namespaces.is_empty()
    }

    pub fn create_namespace(mut self, namespace: &[&str]) -> Self {
        self.namespaces.push(json!({"namespace": namespace, "create": true}));
        self
    }

    pub fn create_table(self, new: NewTable<'_>) -> Result<(Self, Uuid)> {
        let fields = spec_fields(new.schema)?;
        self.create_table_of(new, fields)
    }

    pub fn create_table_keeping_field_ids(self, new: NewTable<'_>) -> Result<(Self, Uuid)> {
        let fields = spec_fields_keeping_ids(new.schema)?;
        self.create_table_of(new, fields)
    }

    fn create_table_of(mut self, new: NewTable<'_>, fields: Vec<Field>) -> Result<(Self, Uuid)> {
        let id = Uuid::new_v4();
        let column = |name: &str, what: &str| {
            fields
                .iter()
                .find(|f| f.parent_field_id.is_none() && f.name == name)
                .map(|f| f.field_id)
                .ok_or_else(|| {
                    Error::new(
                        ColumnNotFound::new(name)
                            .table(format!("{}.{}", new.namespace.join("."), new.name))
                            .usage(what),
                    )
                })
        };
        let cluster_key = new
            .cluster_key
            .iter()
            .map(|name| column(name, "cluster key"))
            .collect::<Result<Vec<_>>>()?;
        let partition_spec = new
            .partitioning
            .iter()
            .enumerate()
            .map(|(i, (name, transform))| {
                let parsed = Transform::parse(transform, name)?;
                Ok(
                    json!({"source_ids": [column(name, "partition spec")?], "field_id": 1000 + i,
                          "name": parsed.field_name(name), "transform": transform}),
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let location = match new.location {
            Some(l) => l,
            None => self.on.catalog().default_location(new.namespace, new.name, id)?,
        };
        let fields: Vec<Value> = fields
            .iter()
            .map(|f| {
                json!({"field_id": f.field_id, "new": true, "parent_field_id": f.parent_field_id,
                       "position": f.position, "name": f.name, "type": f.ty, "required": f.required})
            })
            .collect();
        let properties: Map<String, Value> = new.properties.iter().map(|(k, v)| (k.to_string(), json!(v))).collect();
        let mut definition = json!({
            "create": {"namespace": new.namespace, "name": new.name, "location": location},
            "fields": fields,
        });
        if !cluster_key.is_empty() {
            definition["cluster_key"] = json!(cluster_key);
        }
        if !partition_spec.is_empty() {
            definition["partition_spec"] = Value::Array(partition_spec);
        }
        if !properties.is_empty() {
            definition["properties"] = Value::Object(properties);
        }
        self.changes.insert(id.to_string(), definition);
        Ok((self, id))
    }

    pub fn created(&self, id: Uuid) -> Result<Table> {
        let definition = self
            .changes
            .get(&id.to_string())
            .filter(|d| d.get("create").is_some())
            .ok_or_else(|| Error::new(InvalidNewTableId::new(id.to_string())))?;
        if definition.get("partition_spec").is_some() {
            return Err(Error::new(UnsupportedPartitionedWriteOnCreate::new(id.to_string())));
        }
        let create = &definition["create"];
        let fields: Vec<Value> = definition["fields"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|field| {
                let mut field = field.clone();
                if let Some(f) = field.as_object_mut() {
                    f.remove("new");
                }
                field
            })
            .collect();
        let described = json!({
            "table_id": id.to_string(),
            "namespace": create["namespace"],
            "name": create["name"],
            "location": create["location"],
            "fields": fields,
            "cluster_key": definition.get("cluster_key").cloned().unwrap_or_else(|| json!([])),
            "properties": definition.get("properties").cloned().unwrap_or_else(|| json!({})),
        });
        Table::from_definition(self.on.id(), 0, &described)
    }

    pub async fn alter(mut self, table: &Table, changes: &[TableChange]) -> Result<Self> {
        let catalog = self.on.catalog().clone();
        let definition = alter::definition(table, changes, |kind| {
            let catalog = catalog.clone();
            async move { repeat!(catalog, session => catalog.protocol().next_id(&session, table.id(), kind).await) }
        })
        .await?;
        let Value::Object(definition) = definition else {
            unreachable!("a definition is an object")
        };
        if definition.is_empty() {
            return Ok(self);
        }
        if definition.contains_key("partition_spec") {
            self = self.expect_unchanged(table);
        }
        let entry = self.changes.entry(table.id().to_string()).or_insert_with(|| json!({}));
        if let Value::Object(entry) = entry {
            entry.extend(definition);
        }
        Ok(self)
    }

    pub fn change_namespace(mut self, change: Value) -> Self {
        self.namespaces.push(change);
        self
    }

    pub fn own<S: AsRef<str>>(mut self, table_id: Uuid, prefixes: &[S]) -> Self {
        let entry = self.changes.entry(table_id.to_string()).or_insert_with(|| json!({}));
        let own = entry["own"].as_array().cloned().unwrap_or_default();
        let added = prefixes.iter().map(|p| json!(p.as_ref()));
        entry["own"] = Value::Array(own.into_iter().chain(added).collect());
        self
    }

    pub fn define(mut self, table_id: Uuid, definition: Value) -> Self {
        self.changes.insert(table_id.to_string(), definition);
        self
    }

    pub fn summary(mut self, table_id: Uuid, keys: impl IntoIterator<Item = (String, String)>) -> Self {
        let keys = keys.into_iter().map(|(key, value)| (key, Value::String(value)));
        self.summaries
            .insert(table_id.to_string(), Value::Object(keys.collect()));
        self
    }

    pub fn idempotent(mut self, app_id: impl Into<String>, version: i64) -> Self {
        self.app = Some((app_id.into(), version));
        self
    }

    pub fn author(mut self, author: impl Into<String>) -> Self {
        self.author = Some(author.into());
        self
    }

    pub fn message(mut self, message: impl Into<String>) -> Self {
        self.message = Some(message.into());
        self
    }

    fn operation(&self) -> &'static str {
        let keeps = self.removed.is_empty() && self.deletes.is_empty();
        match (self.replace, self.files.is_empty(), keeps) {
            (true, _, _) => "replace",
            (false, false, true) => "append",
            (false, false, false) => "overwrite",
            (false, true, false) => "delete",
            (false, true, true) => "update",
        }
    }

    pub async fn commit(self) -> Result<Outcome> {
        self.on.committable()?;
        let (app_id, app_version) = self.app.clone().unzip();
        let mut call = Commit {
            ref_id: self.on.id(),
            operation: self.operation().into(),
            files: self.files,
            removed: self.removed,
            vectors: Vec::new(),
            expected: self.expected,
            changes: (!self.changes.is_empty()).then_some(Value::Object(self.changes)),
            author: self.author,
            actor: Some("metalake".into()),
            app_id,
            app_version,
            message: self.message,
            definition: None,
            namespaces: (!self.namespaces.is_empty()).then_some(Value::Array(self.namespaces)),
            summaries: (!self.summaries.is_empty()).then_some(Value::Object(self.summaries)),
        };
        let catalog = self.on.catalog();
        let (mut attempt, mut rebase, mut window) = (1, false, catalog.window());
        let mut in_doubt = None;
        loop {
            if !self.deletes.is_empty() {
                call.vectors.clear();
                for d in &self.deletes {
                    let at = if rebase { None } else { Some(d.table.seq()) };
                    call.vectors.extend(d.vectors(catalog, at, &call.files).await?);
                }
            }
            let session = match catalog.session_within(&window).await {
                Ok(session) => session,
                Err(e) => return Err(in_doubt.unwrap_or(e)),
            };
            let result = catalog.protocol().commit(&session, &call).await;
            drop(session);
            match result {
                Ok(r) if r.applied => return Ok(Outcome::Committed(r.commit_seq)),
                Ok(r) => return Ok(Outcome::AlreadyApplied(r.commit_seq)),
                Err(e) if attempt < ATTEMPTS && unserialized(&e) => attempt += 1,
                Err(e) if call.app_id.is_some() && lost(&e) && window.again().await => in_doubt = Some(e),
                Err(e)
                    if attempt < ATTEMPTS
                        && !self.deletes.is_empty()
                        && call.files.is_empty()
                        && delete::rebases(&e) =>
                {
                    (attempt, rebase) = (attempt + 1, true)
                }
                Err(e) => return Err(e),
            }
        }
    }
}

pub(crate) fn unserialized(e: &Error) -> bool {
    e.is("POSTGRES_SERIALIZATION_FAILED") && e.rule().is_none()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unserialized_conditions() {
        use metalake_errors::{Cause, PostgresConnectionLost, PostgresSerializationFailed};
        use metalake_errors_transport::generado::concept::Concept;
        use metalake_errors_transport::report::FrameKind;
        let serialization = Error::new(PostgresSerializationFailed::new("40001", Cause::foreign("x")));
        assert!(unserialized(&serialization) && !lost(&serialization));
        let refused = Error::new(PostgresSerializationFailed::new("40001", Cause::foreign("x")))
            .attach(FrameKind::object(Concept::Rule, "DV-4"));
        assert!(!unserialized(&refused) && !lost(&refused));
        let cut = Error::new(PostgresConnectionLost::new(Cause::foreign("x")));
        assert!(lost(&cut) && !unserialized(&cut));
    }
}
