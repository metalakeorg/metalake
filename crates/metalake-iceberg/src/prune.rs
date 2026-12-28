use std::collections::HashSet;
use std::time::Duration;

use futures_util::{StreamExt, TryStreamExt, stream};
use metalake::{Result, Storage};

use crate::load::{generated, list_path};
use crate::project::manifest::{listed_manifests, manifest_files};

pub(crate) const PRUNE_EVERY: Duration = Duration::from_secs(3600);
const GETS: usize = 16;
const PRUNED: [&str; 3] = ["metalake-manifests", "metalake-deletes", "metalake-inline"];

fn key(url: &str) -> Option<&str> {
    let at = url.rfind("/metalake-")? + 1;
    let key = &url[at..];
    PRUNED
        .iter()
        .any(|dir| key.starts_with(&format!("{dir}/")))
        .then_some(key)
}

async fn reachable(storage: &Storage, location: &str, kept: &[i64]) -> Result<HashSet<String>> {
    let lists: Vec<String> = kept.iter().map(|id| list_path(location, *id)).collect();
    let lists = read_all(storage, lists).await?;
    let mut live: HashSet<String> = HashSet::new();
    let mut manifests: HashSet<String> = HashSet::new();
    for (path, bytes) in lists {
        live.extend(key(&path).map(str::to_string));
        for manifest in listed_manifests(&bytes)? {
            manifests.insert(manifest.path);
        }
    }
    for (path, bytes) in read_all(storage, manifests.into_iter().collect()).await? {
        live.extend(key(&path).map(str::to_string));
        for file in manifest_files(&bytes)? {
            live.extend(key(&file).map(str::to_string));
        }
    }
    Ok(live)
}

async fn read_all(storage: &Storage, paths: Vec<String>) -> Result<Vec<(String, bytes::Bytes)>> {
    let read: Vec<Option<(String, bytes::Bytes)>> = stream::iter(paths)
        .map(|path| {
            let storage = storage.clone();
            async move {
                match storage.get(&path).await {
                    Ok(bytes) => Ok(Some((path, bytes))),
                    Err(e) if e.is("STORAGE_OBJECT_NOT_FOUND") => Ok(None),
                    Err(e) => Err(e),
                }
            }
        })
        .buffer_unordered(GETS)
        .try_collect()
        .await?;
    Ok(read.into_iter().flatten().collect())
}

fn doomed(found: Vec<(String, i64)>, live: &HashSet<String>, grace: Duration) -> Vec<String> {
    found
        .into_iter()
        .filter(|(url, age)| {
            let old = u64::try_from(*age).is_ok_and(|age| age >= grace.as_secs());
            old && key(url).is_some_and(|key| !live.contains(key))
        })
        .map(|(url, _)| url)
        .collect()
}

pub(crate) async fn prune(storage: &Storage, location: &str, kept: &[i64], grace: Duration) -> Result<usize> {
    let live = reachable(storage, location, kept).await?;
    let root = generated(location);
    let base = root.trim_end_matches("/metalake-manifests");
    let mut deleted = 0;
    for dir in PRUNED {
        let found = storage.list(&format!("{base}/{dir}")).await?;
        for url in doomed(found, &live, grace) {
            storage.delete(&url).await?;
            deleted += 1;
        }
    }
    Ok(deleted)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rest6_prune_key_ignores_spelling() {
        let load = "file:///C:/lake/db/t-1/metalake-manifests/snap-7.avro";
        let listed = "file:///C:/lake/db/t-1/metalake-manifests/snap-7.avro";
        assert_eq!(key(load), Some("metalake-manifests/snap-7.avro"));
        assert_eq!(key(load), key(listed));
        assert_eq!(
            key("gs://lake/t/metalake-deletes/5-9.parquet"),
            Some("metalake-deletes/5-9.parquet")
        );
        assert_eq!(
            key("gs://lake/t/data/f.parquet"),
            None,
            "a data file is not the projection's"
        );
        assert_eq!(
            key("gs://lake/t/metalake-metadata/v1-a.metadata.json"),
            None,
            "a load prunes those"
        );
    }

    #[test]
    fn rest6_prune_doomed_unreached_past_grace() {
        let live: HashSet<String> = ["metalake-manifests/snap-2.avro", "metalake-manifests/a-1-0.avro"]
            .map(str::to_string)
            .into();
        let at = |name: &str| format!("gs://lake/t/{name}");
        let found = vec![
            (at("metalake-manifests/snap-1.avro"), 100),
            (at("metalake-manifests/snap-2.avro"), 100),
            (at("metalake-manifests/a-1-0.avro"), 100),
            (at("metalake-manifests/a-0-0.avro"), 100),
            (at("metalake-manifests/a-3-0.avro"), 5),
            (at("metalake-deletes/4-1.parquet"), 100),
        ];
        let grace = Duration::from_secs(60);
        assert_eq!(
            doomed(found, &live, grace),
            [
                at("metalake-manifests/snap-1.avro"),
                at("metalake-manifests/a-0-0.avro"),
                at("metalake-deletes/4-1.parquet")
            ],
            "what nothing reaches and is past its grace; a-3, unreached but recent, stays"
        );
    }
}
