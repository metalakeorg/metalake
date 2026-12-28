use std::collections::btree_map::Entry;
use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::hash::{Hash, Hasher};

use bytes::Bytes;
use futures_util::future::try_join_all;
use futures_util::{StreamExt, TryStreamExt, stream};
use metalake::{Error, ListedFile, Ref, Result, Scan, Storage, Table, TableSnapshot, listed_vector};
use metalake_errors::{Cause, InternalErrorIcebergServer, RefNotFound};

use crate::project::deletes::position_deletes;
use crate::project::manifest::{
    Context, Delete, Inherited, Listed, data_manifest, delete_manifest, listed_manifests, manifest_list, roll_up_due,
    rolled_manifest, rolled_up, served_path, taken,
};
use crate::project::metadata::{
    Expiry, Rows, adds_only, expiry, manifest_target_size, metadata, previous_versions, schema,
};
use crate::state::State;

const MAIN: &str = "main";
use crate::wire::metadata::{LoadTableResult, TableMetadata};

const PUTS: usize = 16;
const ASKED: usize = 1_000;

pub(crate) fn generated(location: &str) -> String {
    format!("{}/metalake-manifests", location.trim_end_matches('/'))
}

fn metadata_files(location: &str) -> String {
    format!("{}/metalake-metadata", location.trim_end_matches('/'))
}

pub(crate) fn list_path(location: &str, snapshot: i64) -> String {
    format!("{}/snap-{snapshot}.avro", generated(location))
}

fn delete_path(location: &str, file: &ListedFile, sequence: i64) -> String {
    format!(
        "{}/metalake-deletes/{}-{sequence}.parquet",
        location.trim_end_matches('/'),
        file.file_id
    )
}

fn known<'a>(refs: &'a [Ref], name: &str) -> Result<&'a Ref> {
    refs.iter()
        .find(|r| r.name() == name)
        .ok_or_else(|| Error::new(RefNotFound::new(name).iceberg_server()))
}

async fn rows(state: &State, served: &Ref, table: &Table) -> Result<Rows> {
    let definition = served.definition(table, None).await?;
    let mut refs = Vec::new();
    let mut heads = Vec::new();
    let live = state.catalog().refs().await?;
    for on in &live {
        let seen = on.definition(table, None).await.ok();
        let current = seen.and_then(|d| d["snapshot_id"].as_i64());
        heads.extend(current);
        if on.name() == served.name() {
            refs.push((MAIN.to_string(), "branch".to_string(), current));
        } else if on.name() != MAIN {
            refs.push((on.name().to_string(), on.kind().to_string(), current));
        }
    }
    let Expiry { keep, max_age_ms } = expiry(&definition);
    let snapshots = state.catalog().ancestors(table, &heads, keep, Some(max_age_ms)).await?;
    let mut schemas = BTreeMap::new();
    for snapshot in &snapshots {
        if let Entry::Vacant(schema) = schemas.entry(snapshot.schema_seq) {
            let on = known(&live, &snapshot.ref_name)?;
            let at = on.definition(table, Some(snapshot.snapshot_id)).await?;
            schema.insert(at["fields"].clone());
        }
    }
    Ok(Rows {
        table_id: table.id().to_string(),
        definition,
        schemas,
        snapshots,
        refs,
    })
}

fn listed(path: String, length: usize, spec_id: i32, deletes: bool, entries: &[(bool, i64, i64)]) -> Listed {
    let (added, existing): (Vec<_>, Vec<_>) = entries.iter().partition(|(added, ..)| *added);
    Listed {
        path,
        length: length as i64,
        spec_id,
        deletes,
        added_files: added.len() as i32,
        existing_files: existing.len() as i32,
        added_rows: added.iter().map(|(_, rows, _)| rows).sum(),
        existing_rows: existing.iter().map(|(_, rows, _)| rows).sum(),
        min_sequence: entries.iter().map(|(.., sequence)| *sequence).min().unwrap_or(0),
        added_snapshot: entries.iter().map(|(.., sequence)| *sequence).max().unwrap_or(0),
    }
}

async fn materialize<'f>(
    files: &'f [ListedFile],
    location: &str,
    storage: &Storage,
    since: Option<i64>,
) -> Result<Vec<Delete<'f>>> {
    let new = |seq: i64| since.is_none_or(|parent| seq > parent);
    let mut deletes = Vec::new();
    let mut puts: Vec<(String, Bytes)> = Vec::new();
    for file in files {
        if file.path.is_none() && new(file.begin_seq) {
            let held = || {
                Error::new(InternalErrorIcebergServer::missing_file_content(
                    file.file_id.to_string(),
                ))
            };
            let bytes = file.content.clone().ok_or_else(held)?;
            puts.push((served_path(location, file), bytes.into()));
        }
        if let (Some(at), Some(vector)) = (&file.vector, listed_vector(file, storage).await?) {
            let path = delete_path(location, file, at.begin_seq);
            let bytes = position_deletes(&served_path(location, file), vector.positions())?;
            let size = bytes.len() as i64;
            if new(at.begin_seq) {
                puts.push((path.clone(), bytes.into()));
            }
            deletes.push(Delete { file, path, size });
        }
    }
    stream::iter(puts)
        .map(|(path, bytes)| async move { storage.put(&path, bytes).await })
        .buffer_unordered(PUTS)
        .try_collect::<Vec<()>>()
        .await?;
    Ok(deletes)
}

struct Base {
    since: Option<i64>,
    carried: Option<Vec<Inherited>>,
}

#[derive(Default)]
struct Pending {
    objects: Vec<(String, Bytes)>,
    lists: Vec<(i64, Bytes)>,
    held: HashMap<i64, Bytes>,
    manifests: HashMap<String, Bytes>,
    named: HashSet<String>,
}

impl Pending {
    fn object(&mut self, path: String, bytes: Bytes) {
        self.manifests.insert(path.clone(), bytes.clone());
        self.objects.push((path, bytes));
    }

    async fn write<Put, Done>(&mut self, location: &str, put: Put) -> Result<()>
    where
        Put: Fn(String, Bytes) -> Done,
        Done: Future<Output = Result<()>>,
    {
        stream::iter(std::mem::take(&mut self.objects))
            .map(|(path, bytes)| put(path, bytes))
            .buffer_unordered(PUTS)
            .try_collect::<Vec<()>>()
            .await?;
        let lists = std::mem::take(&mut self.lists);
        for (at, list) in &lists {
            put(list_path(location, *at), list.clone()).await?;
        }
        if let Some((last, _)) = lists.last() {
            self.held.retain(|at, _| at == last);
        }
        let named = &self.named;
        self.manifests.retain(|path, _| named.contains(path));
        Ok(())
    }
}

async fn base(storage: &Storage, table: &Table, snapshot: &TableSnapshot, held: &HashMap<i64, Bytes>) -> Result<Base> {
    let none = Base {
        since: None,
        carried: None,
    };
    let Some(parent) = snapshot.parent_snapshot_id else {
        return Ok(none);
    };
    let list = match held.get(&parent).cloned() {
        Some(list) => Some(list),
        None => {
            let path = list_path(table.location(), parent);
            match storage.exists(&path).await? {
                true => None,
                false => return Ok(none),
            }
        }
    };
    let carried = match (adds_only(snapshot), list) {
        (false, _) => None,
        (true, Some(list)) => Some(listed_manifests(&list)?),
        (true, None) => Some(listed_manifests(
            &storage.get(&list_path(table.location(), parent)).await?,
        )?),
    };
    Ok(Base {
        since: Some(parent),
        carried,
    })
}

#[allow(clippy::too_many_arguments)]
async fn roll_up<'c>(
    storage: &Storage,
    pending: &mut Pending,
    location: &str,
    snapshot: i64,
    manifests: &mut Vec<Inherited>,
    target: i64,
    context_of: impl Fn(i32) -> Context<'c>,
) -> Result<()> {
    while let Some((spec_id, level)) = roll_up_due(manifests, target) {
        let parts = taken(manifests, spec_id, level, target);
        let held = &pending.manifests;
        let bytes = try_join_all(parts.iter().map(|m| async move {
            match held.get(&m.path) {
                Some(bytes) => Ok(bytes.clone()),
                None => storage.get(&m.path).await,
            }
        }))
        .await?;
        let written = rolled_manifest(&bytes, &context_of(spec_id))?;
        let lo = parts.iter().map(|m| m.min_sequence).min().unwrap_or(0);
        let hi = parts.iter().map(|m| m.added_snapshot).max().unwrap_or(0);
        let path = format!("{}/r{}-{lo}-{hi}-{spec_id}.avro", generated(location), level + 1);
        manifests.push(rolled_up(&parts, path.clone(), written.len(), spec_id, snapshot)?);
        pending.object(path, written.into());
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn generate(
    on: &Ref,
    state: &State,
    storage: &Storage,
    table: &Table,
    rows: &Rows,
    snapshot: &TableSnapshot,
    added: &mut HashMap<i64, Vec<ListedFile>>,
    pending: &mut Pending,
) -> Result<()> {
    let (location, at) = (table.location(), snapshot.snapshot_id);
    let base = base(storage, table, snapshot, &pending.held).await?;
    let files: Vec<ListedFile> = match base.carried {
        Some(_) => match added.remove(&at) {
            Some(files) => files,
            None => on.added_files(table, at).await?,
        },
        None => {
            let namespace: Vec<&str> = table.namespace().iter().map(String::as_str).collect();
            let read = on.at(at).table(&namespace, table.name()).await?;
            Scan::new(state.catalog(), &read).list().await?.try_collect().await?
        }
    };
    let deletes = materialize(&files, location, storage, base.since).await?;

    let definition = &rows.definition;
    let unread = || {
        Error::new(InternalErrorIcebergServer::snapshot_definition_not_found(
            snapshot.schema_seq,
        ))
    };
    let fields = rows.schemas.get(&snapshot.schema_seq).ok_or_else(unread)?;
    let types: HashMap<i32, String> = fields
        .as_array()
        .map_or(&[][..], Vec::as_slice)
        .iter()
        .filter_map(|f| Some((f["field_id"].as_i64()? as i32, f["type"].as_str()?.to_string())))
        .collect();
    let rendered = schema(snapshot.schema_seq, fields);
    let mut spec_ids: Vec<i32> = files.iter().map(|f| f.spec_id).collect();
    spec_ids.sort_unstable();
    spec_ids.dedup();

    let empty = Vec::new();
    let context_of = |spec_id: i32| Context {
        location,
        snapshot: at,
        types: &types,
        schema: &rendered,
        schema_id: snapshot.schema_seq,
        spec_id,
        spec: definition["specs"][spec_id.to_string()].as_array().unwrap_or(&empty),
    };
    let mut manifests = Vec::new();
    for spec_id in spec_ids {
        let context = context_of(spec_id);
        for (added, name) in [(true, "a"), (false, "m")] {
            let of_spec = files.iter().filter(|f| f.spec_id == spec_id);
            let here: Vec<&ListedFile> = of_spec.filter(|f| (f.begin_seq == at) == added).collect();
            if here.is_empty() {
                continue;
            }
            let bytes = data_manifest(&here, &context)?;
            let path = format!("{}/{name}-{at}-{spec_id}.avro", generated(location));
            let shown: Vec<_> = here.iter().map(|f| (added, f.record_count, f.begin_seq)).collect();
            manifests.push(listed(path.clone(), bytes.len(), spec_id, false, &shown));
            pending.object(path, bytes.into());
        }

        let here: Vec<Delete<'_>> = deletes
            .iter()
            .filter(|d| d.file.spec_id == spec_id)
            .map(|d| Delete {
                file: d.file,
                path: d.path.clone(),
                size: d.size,
            })
            .collect();
        if !here.is_empty() {
            let bytes = delete_manifest(&here, &context)?;
            let path = format!("{}/d-{at}-{spec_id}.avro", generated(location));
            let vectors = here.iter().filter_map(|d| d.file.vector.as_ref());
            let shown: Vec<_> = vectors
                .map(|v| (v.begin_seq == at, v.cardinality, v.begin_seq))
                .collect();
            manifests.push(listed(path.clone(), bytes.len(), spec_id, true, &shown));
            pending.object(path, bytes.into());
        }
    }
    let mut carried = base.carried.unwrap_or_default();
    let target = manifest_target_size(definition);
    roll_up(storage, pending, location, at, &mut carried, target, context_of).await?;
    pending.named = manifests
        .iter()
        .map(|m| m.path.clone())
        .chain(carried.iter().map(|m| m.path.clone()))
        .collect();
    let list = Bytes::from(manifest_list(at, snapshot.parent_snapshot_id, &manifests, carried)?);
    pending.held.insert(at, list.clone());
    pending.lists.push((at, list));
    Ok(())
}

async fn added_at_once(
    live: &[Ref],
    table: &Table,
    snapshots: &[&TableSnapshot],
) -> Result<HashMap<i64, Vec<ListedFile>>> {
    let mut by_ref: BTreeMap<&str, Vec<i64>> = BTreeMap::new();
    for snapshot in snapshots.iter().filter(|s| adds_only(s)) {
        by_ref.entry(&snapshot.ref_name).or_default().push(snapshot.snapshot_id);
    }
    let mut added: HashMap<i64, Vec<ListedFile>> = HashMap::new();
    for (name, ats) in by_ref {
        for file in known(live, name)?.added_files_of(table, &ats).await? {
            added.entry(file.begin_seq).or_default().push(file);
        }
        for at in ats {
            added.entry(at).or_default();
        }
    }
    Ok(added)
}

fn rendered(location: &str, served: &TableMetadata) -> Result<(String, Bytes)> {
    let body = serde_json::to_vec(served).map_err(|e| {
        Error::new(InternalErrorIcebergServer::table_metadata_serialize_failed(
            location,
            Cause::of(e),
        ))
    })?;
    let mut hasher = DefaultHasher::new();
    body.hash(&mut hasher);
    let (sequence, content) = (served.last_sequence_number, hasher.finish());
    let path = format!("{}/v{sequence}-{content:016x}.metadata.json", metadata_files(location));
    Ok((path, Bytes::from(body)))
}

fn stale_versions(found: Vec<(String, i64)>, keep: usize) -> Vec<String> {
    let sequence = |path: &str| -> i64 {
        let name = path.rsplit('/').next().unwrap_or_default();
        let digits = name.strip_prefix('v').and_then(|rest| rest.split('-').next());
        digits.and_then(|digits| digits.parse().ok()).unwrap_or(0)
    };
    let mut versions = found;
    versions.sort_by_key(|(path, age)| (std::cmp::Reverse(sequence(path)), *age));
    versions.into_iter().skip(keep).map(|(path, _)| path).collect()
}

async fn listed_once<Found>(id: i64, asked: &mut HashMap<i64, bool>, exists: impl Fn(i64) -> Found) -> Result<bool>
where
    Found: Future<Output = Result<bool>>,
{
    if let Some(there) = asked.get(&id) {
        return Ok(*there);
    }
    let there = exists(id).await?;
    asked.insert(id, there);
    Ok(there)
}

async fn unlisted<'a, Found, Listed>(
    snapshots: &'a [TableSnapshot],
    heads: &[i64],
    exists: impl Fn(i64) -> Found,
    listed: impl FnOnce() -> Listed,
) -> Result<Vec<&'a TableSnapshot>>
where
    Found: Future<Output = Result<bool>>,
    Listed: Future<Output = Result<HashSet<i64>>>,
{
    let by_id: HashMap<i64, &TableSnapshot> = snapshots.iter().map(|s| (s.snapshot_id, s)).collect();
    let mut asked = HashMap::new();
    let mut listed = Some(listed);
    let mut missing = BTreeMap::new();
    for head in heads {
        let mut chain = Vec::new();
        let mut at = by_id.get(head).copied();
        while let Some(snapshot) = at {
            chain.push(snapshot);
            at = snapshot.parent_snapshot_id.and_then(|id| by_id.get(&id).copied());
        }
        let Some(oldest) = chain.last() else {
            continue;
        };
        let every_one = !listed_once(oldest.snapshot_id, &mut asked, &exists).await?;
        if let Some(listed) = listed.take_if(|_| every_one) {
            let there = listed().await?;
            for id in by_id.keys() {
                asked.insert(*id, there.contains(id));
            }
        }
        for snapshot in chain {
            let there = listed_once(snapshot.snapshot_id, &mut asked, &exists).await?;
            if there && !every_one {
                break;
            }
            if !there {
                missing.insert(snapshot.snapshot_id, snapshot);
            }
        }
    }
    Ok(missing.into_values().collect())
}

async fn write(
    state: &State,
    table: &Table,
    rows: &Rows,
    storage: &Storage,
    metadata_location: &str,
    body: Bytes,
) -> Result<()> {
    let location = table.location();
    let heads: Vec<i64> = rows.refs.iter().filter_map(|(.., current)| *current).collect();
    let live = state.catalog().refs().await?;
    let exists = |id| {
        let path = list_path(location, id);
        async move { storage.exists(&path).await }
    };
    let listed = || async {
        let found = storage.list(&generated(location)).await?;
        let ids = found.into_iter().filter_map(|(path, _)| {
            let name = path.rsplit('/').next()?;
            name.strip_prefix("snap-")?.strip_suffix(".avro")?.parse().ok()
        });
        Ok(ids.collect())
    };
    let missing = unlisted(&rows.snapshots, &heads, exists, listed).await?;
    let mut pending = Pending::default();
    for asked in missing.chunks(ASKED) {
        let mut added = added_at_once(&live, table, asked).await?;
        for few in asked.chunks(PUTS) {
            for snapshot in few {
                let on = known(&live, &snapshot.ref_name)?;
                generate(on, state, storage, table, rows, snapshot, &mut added, &mut pending).await?;
            }
            let put = |path: String, bytes: Bytes| async move { storage.put(&path, bytes).await };
            pending.write(location, put).await?;
        }
    }
    storage.put(metadata_location, body).await?;
    let found = storage.list(&metadata_files(location)).await?;
    for stale in stale_versions(found, previous_versions(&rows.definition) + 1) {
        storage.delete(&stale).await?;
    }
    let kept: Vec<i64> = rows.snapshots.iter().map(|s| s.snapshot_id).collect();
    state.prune_later(table, kept);
    Ok(())
}

fn writable_by_clients(location: &str) {
    let local = url::Url::parse(location)
        .ok()
        .filter(|url| url.scheme() == "file")
        .and_then(|url| url.to_file_path().ok());
    if let Some(directory) = local {
        let _ = std::fs::create_dir_all(directory.join("metadata"));
    }
}

pub(crate) async fn load(state: &State, served: &Ref, table: &Table) -> Result<LoadTableResult> {
    let rows = rows(state, served, table).await?;
    let storage = state.storage()?;
    let location = table.location();
    writable_by_clients(location);
    let served = metadata(&rows, |at| list_path(location, at));
    let (metadata_location, body) = rendered(location, &served)?;
    if !storage.exists(&metadata_location).await? {
        let _turn = state.generations().turn(table.id()).await;
        if !storage.exists(&metadata_location).await? {
            write(state, table, &rows, &storage, &metadata_location, body).await?;
        }
    }
    Ok(LoadTableResult {
        metadata_location: Some(metadata_location),
        metadata: served,
        config: BTreeMap::new(),
        storage_credentials: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::collections::HashSet;

    use apache_avro::types::Value as AvroValue;
    use serde_json::json;

    use super::*;
    use crate::project::manifest::ROLL_UP;

    const TARGET: i64 = 1024;

    #[test]
    fn local_table_has_metadata_directory() {
        let directory = std::env::temp_dir().join(format!("metalake-load-{}", uuid::Uuid::new_v4().simple()));
        let location = url::Url::from_directory_path(&directory).unwrap();
        writable_by_clients(location.as_str().trim_end_matches('/'));
        assert!(
            directory.join("metadata").is_dir(),
            "made where DuckDB writes its manifests"
        );
        writable_by_clients(location.as_str());
        writable_by_clients("s3://bucket/lake/db/t");
        let blocked = directory.join("blocked");
        std::fs::create_dir_all(&blocked).unwrap();
        std::fs::write(blocked.join("metadata"), b"").unwrap();
        writable_by_clients(url::Url::from_directory_path(&blocked).unwrap().as_str());
        assert!(blocked.join("metadata").is_file());
        std::fs::remove_dir_all(&directory).unwrap();
    }

    fn snapshot(id: i64, parent: Option<i64>) -> TableSnapshot {
        TableSnapshot {
            snapshot_id: id,
            parent_snapshot_id: parent,
            ref_name: "main".into(),
            schema_seq: 1,
            summary: json!({}),
            timestamp_ms: None,
        }
    }

    fn chain(ids: std::ops::RangeInclusive<i64>) -> Vec<TableSnapshot> {
        let first = *ids.start();
        ids.map(|id| snapshot(id, (id > first).then_some(id - 1))).collect()
    }

    async fn found(snapshots: &[TableSnapshot], heads: &[i64], lists: &[i64]) -> (Vec<i64>, usize) {
        let there: HashSet<i64> = lists.iter().copied().collect();
        let (requests, there) = (Cell::new(0), RefCell::new(there));
        let exists = |id: i64| {
            requests.set(requests.get() + 1);
            let found = there.borrow().contains(&id);
            async move { Ok(found) }
        };
        let listed = || {
            requests.set(requests.get() + 1);
            let found = there.borrow().clone();
            async move { Ok(found) }
        };
        let missing = unlisted(snapshots, heads, exists, listed)
            .await
            .expect("no storage to fail");
        (missing.iter().map(|s| s.snapshot_id).collect(), requests.get())
    }

    fn manifest(name: &str, spec_id: i32, deletes: bool) -> Inherited {
        Inherited {
            row: AvroValue::Null,
            path: format!("gs://t/metalake-manifests/{name}"),
            length: 1,
            spec_id,
            deletes,
            files: 1,
            rows: 1,
            min_sequence: 1,
            added_snapshot: 1,
        }
    }

    fn many(prefix: &str, count: usize, spec_id: i32) -> Vec<Inherited> {
        (0..count)
            .map(|i| manifest(&format!("{prefix}{i}-{spec_id}.avro"), spec_id, false))
            .collect()
    }

    #[test]
    fn ice2_roll_up_due_by_spec_and_level() {
        assert_eq!(roll_up_due(&many("a-", ROLL_UP - 1, 0), TARGET), None);
        assert_eq!(roll_up_due(&many("a-", ROLL_UP, 0), TARGET), Some((0, 0)));
        assert_eq!(roll_up_due(&many("a-", ROLL_UP, 3), TARGET), Some((3, 0)));
        assert_eq!(roll_up_due(&many("r2-", ROLL_UP, 0), TARGET), Some((0, 2)));
        let mut split = many("a-", ROLL_UP - 1, 0);
        split.extend(many("a-", 1, 1));
        split.extend(many("r1-", ROLL_UP - 1, 0));
        assert_eq!(roll_up_due(&split, TARGET), None, "a spec and a level at a time");
    }

    #[test]
    fn ice2_roll_up_leaves_what_has_no_level() {
        let whole = many("m-", ROLL_UP, 0);
        assert_eq!(roll_up_due(&whole, TARGET), None, "all a snapshot saw");
        let deletes: Vec<Inherited> = (0..ROLL_UP)
            .map(|i| manifest(&format!("a-{i}-0.avro"), 0, true))
            .collect();
        assert_eq!(roll_up_due(&deletes, TARGET), None, "deletes stay apart");
        assert_eq!(
            roll_up_due(&many("r1-", ROLL_UP, 0), 1),
            None,
            "they reached the target"
        );
    }

    #[test]
    fn ice2_taken_leaves_the_rest() {
        let mut manifests = many("a-", 2, 0);
        manifests.extend(many("r1-", 1, 0));
        manifests.extend(many("a-", 1, 1));
        let parts = taken(&mut manifests, 0, 0, TARGET);
        assert_eq!((parts.len(), manifests.len()), (2, 2));
    }

    #[test]
    fn rest6_metadata_files_keep_the_latest() {
        let file = |name: &str, age| (format!("gs://t/metalake-metadata/{name}.metadata.json"), age);
        let found = vec![file("v9-a", 5), file("v10-b", 1), file("v10-c", 9), file("v2-d", 50)];
        let stale = stale_versions(found, 2);
        assert_eq!(stale.len(), 2);
        assert!(
            stale[0].contains("v9-a") && stale[1].contains("v2-d"),
            "by number, not by name: {stale:?}"
        );
        assert_eq!(stale_versions(vec![file("v1-a", 1)], 2), Vec::<String>::new());
    }

    #[tokio::test]
    async fn rest6_lists_there_cost_the_same_at_any_length() {
        let lists: Vec<i64> = (1..=1000).collect();
        let (short, long) = (chain(991..=1000), chain(1..=1000));
        let at_ten = found(&short, &[1000], &lists).await;
        let at_a_thousand = found(&long, &[1000], &lists).await;
        assert_eq!(at_ten, (vec![], 2));
        assert_eq!(at_a_thousand, at_ten);
    }

    #[tokio::test]
    async fn rest6_only_new_snapshots_generated() {
        let lists: Vec<i64> = (1..=8).collect();
        let (missing, requests) = found(&chain(1..=10), &[10], &lists).await;
        assert_eq!(missing, [9, 10]);
        assert_eq!(requests, 4, "the oldest, the two new ones and the first there");
    }

    #[tokio::test]
    async fn rest6_widened_window_finds_older_lists() {
        let lists: Vec<i64> = (91..=100).collect();
        let (missing, requests) = found(&chain(1..=100), &[100], &lists).await;
        assert_eq!(missing, (1..=90).collect::<Vec<_>>());
        assert_eq!(requests, 2, "the oldest, and then one listing for all");
    }

    #[tokio::test]
    async fn rest6_first_load_single_listing() {
        let mut snapshots = chain(1..=1000);
        snapshots.push(snapshot(1001, Some(500)));
        let (missing, requests) = found(&snapshots, &[1000, 1001], &[]).await;
        assert_eq!(missing, (1..=1001).collect::<Vec<_>>());
        assert_eq!(
            requests, 2,
            "the oldest, and one listing, whatever the window and its heads"
        );
    }

    #[tokio::test]
    async fn rest6_heads_share_their_chain() {
        let mut snapshots = chain(1..=5);
        snapshots.push(snapshot(6, Some(3)));
        let lists = [1, 2, 3, 4, 5];
        let (missing, requests) = found(&snapshots, &[5, 6, 7], &lists).await;
        assert_eq!(missing, [6]);
        assert_eq!(
            requests, 4,
            "a list is asked for once, and a head with no snapshot for none"
        );
    }

    fn pending() -> Pending {
        let mut pending = Pending::default();
        for at in 1..=3 {
            for name in ["a", "r"] {
                pending.object(format!("{name}-{at}"), Bytes::new());
            }
            pending.lists.push((at, Bytes::new()));
        }
        pending
    }

    #[tokio::test]
    async fn rest6_interrupted_write_preserves_list_order() {
        let total = pending().objects.len() + pending().lists.len();
        for cut in 0..=total {
            let written = RefCell::new(Vec::new());
            let put = |path: String, _: Bytes| {
                let written = &written;
                async move {
                    if written.borrow().len() == cut {
                        return Err(Error::new(metalake_errors::StorageWriteFailed::new(
                            metalake_errors::Cause::foreign("cut"),
                        )));
                    }
                    written.borrow_mut().push(path);
                    Ok(())
                }
            };
            let _ = pending().write("t", put).await;
            let written: HashSet<String> = written.into_inner().into_iter().collect();
            for at in 1..=3i64 {
                if !written.contains(&list_path("t", at)) {
                    continue;
                }
                let before = (1..at).map(|parent| list_path("t", parent));
                let objects = (1..=3).flat_map(|of| [format!("a-{of}"), format!("r-{of}")]);
                for needed in before.chain(objects) {
                    assert!(written.contains(&needed), "cut at {cut}: list {at} before {needed}");
                }
            }
        }
    }
}
