//! `updateTable` and `transactions/commit` as one commit of the protocol (ICE-6, REST-9), on what `update` and `files`
//! established.

use std::collections::{BTreeMap, HashMap};

use metalake::{FileAdd, PartitionSource, PartitionTerm, Ref, Table, TableChange};
use serde_json::{Value as Json, json};
use uuid::Uuid;

use super::files::{self, ManifestFile};
use super::update::{Change, DefaultSpec, one_ref};
use super::{ApplyError, Refused, create, schema};
use crate::footers::Job;
use crate::project::metadata::{definition_ids, is_empty_creation};
use crate::state::State;

/// The version of every Iceberg idempotency key: a key names one proposed snapshot (REST-3).
const APP_VERSION: i64 = 1;

/// The type of each field of a definition.
fn field_types(definition: &Json) -> HashMap<i32, String> {
    let fields = definition["fields"].as_array().map_or(&[][..], Vec::as_slice);
    let typed = |f: &Json| Some((f["field_id"].as_i64()? as i32, f["type"].as_str()?.to_string()));
    fields.iter().filter_map(typed).collect()
}

fn file_adds(table_id: Uuid, definition: &Json, files: &[ManifestFile]) -> Result<Vec<FileAdd>, Refused> {
    let types = field_types(definition);
    let add = |file: &ManifestFile| {
        let spec = definition["specs"][file.spec_id.to_string()].as_array();
        let spec = spec.ok_or_else(|| {
            Refused::new(
                metalake_errors::IcebergRequestInvalid::new()
                    .part("partition-spec")
                    .partition_spec(file.spec_id)
                    .not_found(),
            )
        })?;
        files::file_add(table_id, file, spec, &types)
    };
    files.iter().map(add).collect()
}

/// The id in a path the projection serves for an inline file (ICE-5).
fn inline_id(location: &str, path: &str) -> Option<i64> {
    let served = path.strip_prefix(location.trim_end_matches('/'))?;
    served
        .strip_prefix("/metalake-inline/")?
        .strip_suffix(".parquet")?
        .parse()
        .ok()
}

/// Splits removed paths into those the catalog holds as paths, and the ids of inline files.
fn by_kind(location: &str, removed: &[String]) -> (Vec<String>, Vec<i64>) {
    let (mut paths, mut ids) = (Vec::new(), Vec::new());
    for path in removed {
        match inline_id(location, path) {
            Some(id) => ids.push(id),
            None => paths.push(path.clone()),
        }
    }
    (paths, ids)
}

/// The ids of the files named, or `None` if one is not visible.
fn resolved(paths: &[String], ids: &[i64], found: &[(Option<String>, i64)]) -> Option<Vec<i64>> {
    let at: HashMap<&str, i64> = found.iter().filter_map(|(p, id)| Some((p.as_deref()?, *id))).collect();
    let mut resolved = Vec::with_capacity(paths.len() + ids.len());
    for path in paths {
        resolved.push(*at.get(path.as_str())?);
    }
    for id in ids {
        found.iter().find(|(_, f)| f == id)?;
        resolved.push(*id);
    }
    Some(resolved)
}

/// A table a commit changes, as a client names it.
#[derive(Debug)]
pub struct Target {
    pub namespace: Vec<String>,
    pub name: String,
    pub change: Change,
}

impl Target {
    fn levels(&self) -> Vec<&str> {
        self.namespace.iter().map(String::as_str).collect()
    }
}

/// What one table adds to a commit.
#[derive(Debug)]
struct Prepared {
    table_id: Uuid,
    table: Option<Table>,
    adds: Vec<FileAdd>,
    removed: Vec<i64>,
    definition: Option<Json>,
    /// The table's new default partition spec, whole, when it evolves.
    partitioning: Option<Vec<PartitionTerm>>,
    /// The changes of its columns that make the client's schema current (TYP-2, TYP-3).
    columns: Vec<TableChange>,
    expected: Option<Option<i64>>,
    summary: BTreeMap<String, String>,
    replace: bool,
}

/// The table a change names, or the id a stage-create gave it.
async fn resolve(on: &Ref, target: &Target) -> Result<(Uuid, Option<Table>), ApplyError> {
    if let Some(creation) = &target.change.creation {
        let id = Uuid::parse_str(&creation.table_id).map_err(|e| {
            metalake_errors_transport::report::Report::new(
                metalake_errors::IcebergRequestInvalid::new()
                    .part("table-uuid")
                    .value(creation.table_id.as_str())
                    .cause(metalake_errors::Cause::of(e))
                    .malformed(),
            )
        })?;
        return Ok((id, None));
    }
    let table = on.table(&target.levels(), &target.name).await?;
    target.change.check_table(&table.id().to_string())?;
    Ok((table.id(), Some(table)))
}

/// Holds what a change asserts of the table's definition to the table on the ref, as a load would serve it (REST-12).
/// The definition is that of the ref the client is connected to, `served`, as a load serves it whatever the ref a client
/// writes to (ICE-1, I6). Answers the snapshot of `served` it was held at, which a commit to `served` then expects, so
/// that a definition changed in between conflicts under the commit's lock rather than slipping past the check.
async fn check_asserted(
    served: &Ref,
    state: &State,
    change: &Change,
    table: &Table,
) -> Result<Option<i64>, ApplyError> {
    if change.asserted.is_empty() {
        return Ok(None);
    }
    let definition = served.definition(table, None).await?;
    let head = definition["snapshot_id"].as_i64();
    let heads: Vec<i64> = head.into_iter().collect();
    let found = state.catalog().ancestors(table, &heads, 1, None).await?;
    // The current snapshot's schema, as the load finds it among the snapshots it serves.
    let current = found.iter().find(|s| Some(s.snapshot_id) == head);
    let ids = definition_ids(&definition, current.map(|s| s.schema_seq));
    for asserted in &change.asserted {
        asserted.check(&ids)?;
    }
    Ok(head)
}

/// What a client that saw a table with no snapshot expects: the snapshot its creation wrote, which it is not served
/// (ICE-1). A table that has been written since keeps `None`, so the commit conflicts.
async fn base_of_unwritten(state: &State, table: &Table) -> Result<Option<i64>, ApplyError> {
    let heads: Vec<i64> = table.snapshot_id().into_iter().collect();
    let snapshots = state.catalog().ancestors(table, &heads, 1, None).await?;
    let unwritten = snapshots.iter().find(|s| is_empty_creation(s));
    Ok(unwritten.map(|s| s.snapshot_id))
}

/// The files of a change, and its definition: what a stage-create sends back, or the properties it changes.
async fn prepare(
    state: &State,
    served: &Ref,
    on: &Ref,
    target: &Target,
    table_id: Uuid,
    table: Option<Table>,
) -> Result<Prepared, ApplyError> {
    let change = &target.change;
    let held = match &table {
        Some(table) => check_asserted(served, state, change, table).await?,
        None => None,
    };
    let definition = match &change.creation {
        Some(creation) => Some(create::definition(
            &target.levels(),
            &target.name,
            creation,
            &change.properties,
        )?),
        None if change.properties.is_empty() => None,
        None => Some(json!({"properties": create::properties(&change.properties)?})),
    };
    let (mut adds, mut removed) = (Vec::new(), Vec::new());
    if !change.snapshots.is_empty() {
        let storage = state.storage()?;
        let proposed = files::proposed(&storage, &change.snapshots).await?;
        let described = match (&table, &definition) {
            (Some(table), _) => on.definition(table, None).await?,
            (None, Some(new)) => create::described(new),
            (None, None) => unreachable!("a change without a table creates one"),
        };
        if let Some(table) = &table {
            let (paths, ids) = by_kind(table.location(), &proposed.removed);
            let found = match proposed.removed.is_empty() {
                true => Vec::new(),
                false => on.files_at_paths(table, &paths, &ids).await?,
            };
            let conflict = || {
                let gone = paths
                    .iter()
                    .find(|p| !found.iter().any(|(f, _)| f.as_deref() == Some(p.as_str())))
                    .cloned()
                    .or_else(|| {
                        ids.iter()
                            .find(|id| !found.iter().any(|(_, f)| f == *id))
                            .map(i64::to_string)
                    });
                Refused::new(metalake_errors::ConcurrentFileRemove::new(gone.unwrap_or_default()).table(table.name()))
            };
            removed = resolved(&paths, &ids, &found).ok_or_else(conflict)?;
        } else if !proposed.removed.is_empty() {
            return Err(Refused::new(
                metalake_errors::IcebergRequestInvalid::new().create_removes_files(),
            ));
        }
        adds = file_adds(table_id, &described, &proposed.added)?;
    }
    let expected = match (&table, change.expected) {
        (None, _) => None,
        (Some(table), Some(None)) => Some(base_of_unwritten(state, table).await?),
        // What the requirements were held at, when the client expects nothing of the ref (REST-12).
        (Some(_), None) if on.name() == served.name() => held.map(Some),
        (Some(_), expected) => expected,
    };
    let partitioning = match (&table, &change.default_spec) {
        (Some(table), Some(spec)) => evolved_spec(table, spec)?,
        _ => None,
    };
    let columns = match (&table, &change.current_schema) {
        (Some(table), Some(schema)) => schema::schema_changes(table.fields(), schema)?,
        _ => Vec::new(),
    };
    // A column this commit adds takes the id the core draws, which may not be the one the client's spec names.
    if let (Some(table), Some(terms)) = (&table, &partitioning) {
        let added = |term: &PartitionTerm| match term.source {
            PartitionSource::FieldId(id) => !table.fields().iter().any(|f| f.field_id == id),
            PartitionSource::Column(_) => false,
        };
        if !columns.is_empty() && terms.iter().any(added) {
            return Err(Refused::new(
                metalake_errors::IcebergRequestInvalid::new().partition_over_new_column(),
            ));
        }
    }
    Ok(Prepared {
        table_id,
        table,
        adds,
        removed,
        definition,
        partitioning,
        columns,
        expected,
        summary: change.client_summary(),
        replace: change.operation() == Some("replace"),
    })
}

/// The fields of a partition spec as terms the core evolves a table's spec by (TBL-3): from Iceberg's shape, with
/// `source-id` (or, from format 3, `source-ids`), or from the catalog's, with `source_ids`.
fn terms(fields: &[Json]) -> Result<Vec<PartitionTerm>, Refused> {
    let term = |field: &Json| {
        let source = field["source-id"]
            .as_i64()
            .or_else(|| field["source-ids"][0].as_i64())
            .or_else(|| field["source_ids"][0].as_i64());
        let (Some(source), Some(transform), Some(name)) = (source, field["transform"].as_str(), field["name"].as_str())
        else {
            return Err(Refused::new(
                metalake_errors::IcebergRequestInvalid::new()
                    .part("partition-field")
                    .value(field.to_string())
                    .missing_part(),
            ));
        };
        let source = i32::try_from(source).map_err(|_| {
            Refused::new(
                metalake_errors::IcebergRequestInvalid::new()
                    .part("field")
                    .field(source.to_string())
                    .not_found(),
            )
        })?;
        Ok(PartitionTerm {
            source: PartitionSource::FieldId(source),
            transform: transform.to_string(),
            name: Some(name.to_string()),
        })
    };
    fields.iter().map(term).collect()
}

/// The terms of the spec a commit makes the default, or `None` if it is the default already: what the core evolves
/// the table's spec to, keeping the ids of terms the table had and drawing the others (ID-5), whatever ids the client
/// proposed. A client reads them back from the commit's answer, as it reads any id the catalog assigns.
fn evolved_spec(table: &Table, spec: &DefaultSpec) -> Result<Option<Vec<PartitionTerm>>, Refused> {
    let catalog_fields = |id: i64| {
        let id = i32::try_from(id).ok();
        let fields = id.and_then(|id| table.specs().get(&id)).and_then(Json::as_array);
        fields.ok_or_else(|| {
            Refused::new(
                metalake_errors::IcebergRequestInvalid::new()
                    .part("partition-spec")
                    .partition_spec(id.unwrap_or(-1))
                    .not_found(),
            )
        })
    };
    let wanted = match spec {
        DefaultSpec::Existing(id) if Some(*id) == table.spec_id().map(i64::from) => return Ok(None),
        DefaultSpec::Existing(id) => terms(catalog_fields(*id)?)?,
        DefaultSpec::Added(spec) => {
            let fields = spec["fields"].as_array();
            terms(fields.ok_or_else(|| {
                Refused::new(
                    metalake_errors::IcebergRequestInvalid::new()
                        .action("add-spec")
                        .part("fields")
                        .missing_part(),
                )
            })?)?
        }
    };
    let current = terms(catalog_fields(table.spec_id().unwrap_or(0).into())?)?;
    Ok((wanted != current).then_some(wanted))
}

/// The commit's one key: a client keeps its snapshot ids across attempts, so the least of them is the same each time, and
/// any of them names the commit (REST-3).
fn commit_key(targets: &[Target], ids: &[Uuid]) -> Option<String> {
    let keys = targets
        .iter()
        .zip(ids)
        .filter_map(|(t, id)| t.change.app_id(&id.to_string()));
    keys.min()
}

/// Commits the changes of several tables as one commit on one ref (ICE-6, REST-9), for a client connected to `served`.
/// A key already applied answers at once, whatever the client has since done with its files (REST-3).
///
/// Iceberg's `main`, which a client writes to unless told another branch, is `served` (I6); any other name, the lake's
/// ref of that name.
pub async fn apply(state: &State, served: &Ref, targets: &[Target]) -> Result<Vec<Table>, ApplyError> {
    let ref_name = one_ref(targets.iter().map(|t| &t.change))?;
    let on = match ref_name {
        "main" => served.clone(),
        other => state.named(other).await.map_err(|e| match e {
            e if e.is("REF_NOT_FOUND") => ApplyError::from(Refused::new(
                metalake_errors::RefNotFound::new(other.to_string()).iceberg_server(),
            )),
            other => other,
        })?,
    };
    super::writable(&on)?;
    let mut resolved = Vec::with_capacity(targets.len());
    for target in targets {
        resolved.push(resolve(&on, target).await?);
    }
    let ids: Vec<Uuid> = resolved.iter().map(|(id, _)| *id).collect();
    let key = commit_key(targets, &ids);
    if !was_applied(&on, key.as_deref()).await? {
        let mut prepared = Vec::with_capacity(targets.len());
        for (target, (id, table)) in targets.iter().zip(resolved) {
            match prepare(state, served, &on, target, id, table).await {
                Ok(one) => prepared.push(one),
                // The files may be gone because a first attempt of this commit took them, after the check above.
                Err(e) if e.is("ICEBERG_COMMIT_CONFLICT") && was_applied(&on, key.as_deref()).await? => {
                    return tables(&on, targets).await;
                }
                Err(failure) => return Err(failure),
            }
        }
        let jobs = match commit(&on, prepared, key).await {
            Err(failure) if is_conflict(&failure) => return Err(taken(&on, targets).await.unwrap_or(failure)),
            done => done?,
        };
        for job in jobs {
            state.footers().queue(job);
        }
        if targets.iter().any(|t| t.change.changes_materialize()) {
            state.wake_materializer();
        }
    }
    tables(&on, targets).await
}

/// A commit that conflicted: one the state moved under, or a name another took first (TBL-1).
fn is_conflict(failure: &ApplyError) -> bool {
    failure.condition().kind() == metalake_errors::Kind::Conflict || failure.is("TABLE_ALREADY_EXISTS")
}

/// Why a commit that creates a table conflicted, when another took its name first: as Iceberg's catalogs word the
/// failed `assert-create`, which a client reads.
async fn taken(on: &Ref, targets: &[Target]) -> Option<ApplyError> {
    for target in targets.iter().filter(|t| t.change.creation.is_some()) {
        if on.table(&target.levels(), &target.name).await.is_ok() {
            // As the client named it: its namespace past the lake's catalog, which the client does not say (I7).
            let shown = target.namespace.get(1..).unwrap_or(&target.namespace);
            let name = format!("{}.{}", shown.join("."), target.name);
            let message = format!("Requirement failed: table already exists: {name}");
            return Some(Refused::new(metalake_errors::IcebergCommitConflict::new(message)));
        }
    }
    None
}

async fn was_applied(on: &Ref, key: Option<&str>) -> Result<bool, ApplyError> {
    match key {
        Some(key) => Ok(on.commit_of_key(key).await?.is_some()),
        None => Ok(false),
    }
}

async fn tables(on: &Ref, targets: &[Target]) -> Result<Vec<Table>, ApplyError> {
    let mut found = Vec::with_capacity(targets.len());
    for target in targets {
        found.push(on.table(&target.levels(), &target.name).await?);
    }
    Ok(found)
}

/// Commits, and answers the files it added with no footer, for the worker to keep theirs (FTR-1).
async fn commit(on: &Ref, prepared: Vec<Prepared>, key: Option<String>) -> Result<Vec<Job>, ApplyError> {
    let idle = |p: &Prepared| {
        p.adds.is_empty()
            && p.removed.is_empty()
            && p.definition.is_none()
            && p.partitioning.is_none()
            && p.columns.is_empty()
    };
    if key.is_none() && prepared.iter().all(idle) {
        return Ok(Vec::new());
    }
    let jobs: Vec<Job> = prepared
        .iter()
        .map(|p| Job {
            table_id: p.table_id,
            files: p
                .adds
                .iter()
                .filter(|f| f.footer_size == 0 && f.footer.is_none())
                .filter_map(|f| Some((f.path.clone()?, u64::try_from(f.file_size).ok()?)))
                .collect(),
        })
        .collect();
    let replaces = prepared.iter().all(|p| p.replace);
    let mut transaction = on.transaction().author("iceberg");
    for one in prepared {
        transaction = transaction.append(one.adds);
        if let Some(table) = &one.table {
            transaction = transaction.remove(table, one.removed);
        }
        if let Some(definition) = one.definition {
            transaction = transaction.define(one.table_id, definition);
        }
        let mut changes = one.columns;
        changes.extend(one.partitioning.map(TableChange::SetPartitioning));
        if let (Some(table), false) = (&one.table, changes.is_empty()) {
            // A schema is sent whole, built on the definition the client read: a table changed since conflicts (CMT-7).
            if changes.iter().any(|c| !matches!(c, TableChange::SetPartitioning(_))) {
                transaction = transaction.expect_unchanged(table);
            }
            // What the format does not allow of a schema or a spec is the client's to correct, as a 400 (REST-2).
            // A condition that is a wrong use answers 400 by its kind, through the boundary's codec.
            transaction = transaction.alter(table, &changes).await?;
        }
        if let Some(expected) = one.expected {
            transaction = transaction.expect_snapshot(one.table_id, expected);
        }
        if !one.summary.is_empty() {
            transaction = transaction.summary(one.table_id, one.summary);
        }
    }
    if replaces {
        transaction = transaction.replace();
    }
    if let Some(key) = key {
        transaction = transaction.idempotent(key, APP_VERSION);
    }
    transaction.commit().await?;
    Ok(jobs)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::wire::commit::ProposedSnapshot;

    fn target(snapshot: i64) -> Target {
        let proposed = ProposedSnapshot {
            snapshot_id: snapshot,
            parent_snapshot_id: None,
            manifest_list: String::new(),
            summary: BTreeMap::new(),
        };
        Target {
            namespace: vec!["db".to_string()],
            name: "t".to_string(),
            change: Change {
                ref_name: "main".to_string(),
                expected: None,
                table_uuid: None,
                creation: None,
                snapshots: vec![proposed],
                properties: BTreeMap::new(),
                asserted: Vec::new(),
                default_spec: None,
                current_schema: None,
            },
        }
    }

    #[test]
    fn rest9_commit_key_independent_of_order() {
        let (a, b) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let one = commit_key(&[target(5), target(9)], &[a, b]);
        let other = commit_key(&[target(9), target(5)], &[b, a]);
        assert_eq!(one, other);
        assert_eq!(one, Some(format!("iceberg:{a}:5")));
    }

    #[test]
    fn properties_only_commit_has_no_key() {
        let mut only = target(1);
        only.change.snapshots.clear();
        assert_eq!(commit_key(&[only], &[Uuid::from_u128(1)]), None);
    }

    #[test]
    fn field_types_of_definition() {
        let definition = json!({"fields": [{"field_id": 1, "type": "long"}, {"field_id": 4, "type": "list"}]});
        let types = field_types(&definition);
        assert_eq!(types.len(), 2);
        assert_eq!(types[&4], "list");
        assert!(field_types(&json!({})).is_empty());
    }

    #[test]
    fn ice5_inline_path_by_kind() {
        let location = "s3://b/t/";
        let removed = [
            "s3://b/t/metalake-inline/42.parquet".to_string(),
            "s3://b/t/data/a.parquet".to_string(),
            "s3://b/other/metalake-inline/7.parquet".to_string(),
            "s3://b/t/metalake-inline/x.parquet".to_string(),
        ];
        let (paths, ids) = by_kind(location, &removed);
        assert_eq!(ids, [42]);
        assert_eq!(paths, removed[1..]);
    }

    #[test]
    fn ice6_removed_paths_resolved() {
        let paths = ["a".to_string(), "b".to_string()];
        let found = [(Some("b".to_string()), 2), (Some("a".to_string()), 1), (None, 9)];
        assert_eq!(resolved(&paths, &[9], &found), Some(vec![1, 2, 9]));
    }

    #[test]
    fn cmt7_invisible_path_unresolved() {
        let found = [(Some("a".to_string()), 1)];
        assert_eq!(resolved(&["a".to_string(), "gone".to_string()], &[], &found), None);
        assert_eq!(resolved(&[], &[9], &found), None);
        assert_eq!(resolved(&[], &[], &[]), Some(Vec::new()));
    }
}
