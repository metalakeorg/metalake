//! The objects in S3, whatever system they belong to: a table's live files and a run's orphans uploaded, and the audit of
//! what a cleanup left. Nothing here asks the system under test.

use std::collections::HashSet;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use serde_json::{Value, json};

use crate::Error;
use crate::names::{Cell, ORPHANS, PARTITIONS, checksum};

const UPLOADS: usize = 256;
/// The slices one directory is listed in, side by side, by the first two hexadecimal digits of its names.
const SLICES: u64 = 64;
static BODY: [u8; 1024] = [0; 1024];

pub fn at(cell: &Cell, relative: &str) -> Path {
    Path::from(format!("{}/{relative}", cell.root_path))
}

pub async fn upload(store: &Arc<dyn ObjectStore>, cell: &Cell, names: impl Iterator<Item = String>) -> Result<u64, Error> {
    let uploads = names.map(|name| {
        let (store, path) = (store.clone(), at(cell, &name));
        async move { store.put(&path, PutPayload::from_static(&BODY)).await }
    });
    let mut done = 0;
    let mut uploads = stream::iter(uploads).buffer_unordered(UPLOADS);
    while uploads.try_next().await?.is_some() {
        done += 1;
    }
    Ok(done)
}

pub async fn delete(store: &Arc<dyn ObjectStore>, cell: &Cell, names: Vec<String>) -> Result<u64, Error> {
    let paths: Vec<_> = names.iter().map(|n| Ok(at(cell, n))).collect();
    let gone: Vec<Path> = store.delete_stream(stream::iter(paths).boxed()).try_collect().await?;
    Ok(gone.len() as u64)
}

/// One listing: a directory, or the names of it after `from` and up to `to`.
struct Slice {
    dir: String,
    from: Option<String>,
    to: Option<String>,
}

async fn list_slice(store: Arc<dyn ObjectStore>, cell: Cell, slice: Slice) -> Result<Vec<String>, Error> {
    let dir = Path::from(slice.dir);
    let mut listed = match slice.from {
        Some(from) => store.list_with_offset(Some(&dir), &Path::from(from)),
        None => store.list(Some(&dir)),
    };
    let prefix = format!("{}/", cell.root_path);
    let mut names = Vec::new();
    while let Some(object) = listed.try_next().await? {
        let path = object.location.to_string();
        if slice.to.as_ref().is_some_and(|to| path > *to) {
            break;
        }
        if let Some(name) = path.strip_prefix(&prefix).filter(|n| cell.is_data(n)) {
            names.push(name.to_string());
        }
    }
    Ok(names)
}

/// Every data file under the table's root, relative to it.
pub async fn list(store: &Arc<dyn ObjectStore>, cell: &Cell) -> Result<HashSet<String>, Error> {
    let base = format!("{}/{}", cell.root_path, cell.data()).trim_end_matches('/').to_string();
    let slices: Vec<Slice> = if cell.partitioned() {
        (0..PARTITIONS).map(|p| Slice { dir: format!("{base}/p={p}"), from: None, to: None }).collect()
    } else {
        let mark = |i: u64| format!("{base}/{:02x}", i * 256 / SLICES);
        (0..SLICES)
            .map(|i| Slice { dir: base.clone(), from: Some(mark(i)), to: (i + 1 < SLICES).then(|| mark(i + 1)) })
            .collect()
    };
    let mut parts = stream::iter(slices.into_iter().map(|s| list_slice(store.clone(), cell.clone(), s)))
        .buffer_unordered(SLICES as usize);
    let mut names = HashSet::new();
    while let Some(part) = parts.try_next().await? {
        names.extend(part);
    }
    Ok(names)
}

fn live(cell: &Cell) -> HashSet<String> {
    (0..cell.files).map(|i| cell.live(i)).collect()
}

/// The table's live objects in place and nothing else: what is missing uploaded, what is not the table's deleted.
pub async fn place(store: &Arc<dyn ObjectStore>, cell: &Cell) -> Result<Value, Error> {
    let (found, live) = (list(store, cell).await?, live(cell));
    let extra: Vec<String> = found.difference(&live).cloned().collect();
    let missing: Vec<String> = live.difference(&found).cloned().collect();
    let removed = if extra.is_empty() { 0 } else { delete(store, cell, extra).await? };
    let uploaded = upload(store, cell, missing.into_iter()).await?;
    let now = list(store, cell).await?;
    Ok(json!({"objects": now.len(), "uploaded": uploaded, "removed": removed, "ok": now == live,
              "sha256": checksum(now.iter().map(String::as_str))}))
}

/// What the cleanup of `run` left in S3 against the design: orphans still there, live files gone, files of neither.
pub async fn audit(store: &Arc<dyn ObjectStore>, cell: &Cell, run: u64) -> Result<Value, Error> {
    let (found, live) = (list(store, cell).await?, live(cell));
    let orphans: HashSet<String> = (0..ORPHANS).map(|i| cell.orphan(run, i)).collect();
    let left = found.intersection(&orphans).count();
    let deleted: Vec<&String> = live.difference(&found).collect();
    let strangers = found.iter().filter(|n| !live.contains(*n) && !orphans.contains(*n)).count();
    Ok(json!({"objects": found.len(), "orphans_left": left, "live_deleted": deleted.len(), "strangers": strangers,
              "examples": deleted.iter().take(5).collect::<Vec<_>>(),
              "ok": left == 0 && deleted.is_empty() && strangers == 0}))
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;

    use super::*;

    async fn table(system: &str, layout: &str) -> (Arc<dyn ObjectStore>, Cell) {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let cell = Cell::new("s3://b/q6", system, layout, 2000, 1).unwrap();
        for other in ["_delta_log/00000000000000000000.json", "metadata/v1.metadata.json"] {
            store.put(&at(&cell, other), PutPayload::from_static(b"{}")).await.unwrap();
        }
        let placed = place(&store, &cell).await.unwrap();
        assert_eq!((&placed["ok"], &placed["uploaded"]), (&json!(true), &json!(2000)), "{placed}");
        (store, cell)
    }

    #[tokio::test]
    async fn audit_catches_every_wrong_cleanup() {
        for (system, layout) in [("M", "flat"), ("M", "partitioned"), ("D", "flat"), ("D", "partitioned"), ("I", "flat")] {
            let (store, cell) = table(system, layout).await;
            let orphans: Vec<String> = (0..ORPHANS).map(|i| cell.orphan(4, i)).collect();
            upload(&store, &cell, orphans.clone().into_iter()).await.unwrap();

            let untouched = audit(&store, &cell, 4).await.unwrap();
            assert_eq!((&untouched["orphans_left"], &untouched["ok"]), (&json!(1000), &json!(false)));
            delete(&store, &cell, orphans[1..].to_vec()).await.unwrap();
            assert_eq!(audit(&store, &cell, 4).await.unwrap()["orphans_left"], 1);
            delete(&store, &cell, orphans[..1].to_vec()).await.unwrap();
            assert_eq!(audit(&store, &cell, 4).await.unwrap()["ok"], true, "{system} {layout}");

            delete(&store, &cell, vec![cell.live(1234)]).await.unwrap();
            let wrong = audit(&store, &cell, 4).await.unwrap();
            assert_eq!((&wrong["live_deleted"], &wrong["ok"]), (&json!(1), &json!(false)));
            assert_eq!(wrong["examples"][0], cell.live(1234));
            upload(&store, &cell, std::iter::once(cell.orphan(9, 0))).await.unwrap();
            assert_eq!(audit(&store, &cell, 4).await.unwrap()["strangers"], 1);

            // Placed again: the missing file back, the stranger gone.
            let placed = place(&store, &cell).await.unwrap();
            assert_eq!((&placed["uploaded"], &placed["removed"], &placed["ok"]), (&json!(1), &json!(1), &json!(true)));
        }
    }
}
