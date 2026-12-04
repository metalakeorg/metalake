use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::SystemTime;

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

use crate::error::{Error, Result};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    pub url: String,
    pub size: u64,
    pub age: i64,
}

#[derive(Debug, Clone)]
pub struct Storage {
    store: Arc<dyn ObjectStore>,
    base: String,
}

impl Storage {
    pub fn new<I, K, V>(location: &str, options: I) -> Result<Self>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        let url = url::Url::parse(location).map_err(|e| Error::Location(format!("{location}: {e}")))?;
        let base = format!("{}://{}", url.scheme(), url.authority());
        let store = match url.scheme() {
            "hdfs" | "viewfs" => hdfs(&base)?,
            _ => Arc::from(object_store::parse_url_opts(&url, options)?.0),
        };
        Ok(Self { store, base })
    }

    pub fn from_store(location: &str, store: Arc<dyn ObjectStore>) -> Result<Self> {
        let url = url::Url::parse(location).map_err(|e| Error::Location(format!("{location}: {e}")))?;
        Ok(Self {
            store,
            base: format!("{}://{}", url.scheme(), url.authority()),
        })
    }

    pub fn in_memory() -> Self {
        Self {
            store: Arc::new(object_store::memory::InMemory::new()),
            base: "memory://".into(),
        }
    }

    pub fn url_of(&self, given: &str) -> Result<String> {
        let given = given.trim_end_matches('/');
        let url = if given.contains("://") {
            given.to_string()
        } else {
            format!("{}/{}", self.base, given.trim_start_matches('/'))
        };
        if self.path(&url).is_err() {
            return Err(Error::Location(format!(
                "{url} is not on the lake's store, {}: give a path in it, or a URL spelled as the warehouse is",
                self.base
            )));
        }
        Ok(url)
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    pub fn path(&self, url: &str) -> Result<Path> {
        let parsed = url::Url::parse(url).map_err(|e| Error::Location(format!("{url}: {e}")))?;
        if format!("{}://{}", parsed.scheme(), parsed.authority()) != self.base {
            return Err(Error::Location(format!("{url} is not in {}", self.base)));
        }
        Path::from_url_path(parsed.path()).map_err(|e| Error::Location(format!("{url}: {e}")))
    }

    pub async fn put(&self, url: &str, bytes: Bytes) -> Result<()> {
        self.store.put(&self.path(url)?, PutPayload::from(bytes)).await?;
        Ok(())
    }

    pub async fn get(&self, url: &str) -> Result<Bytes> {
        Ok(self.store.get(&self.path(url)?).await?.bytes().await?)
    }

    pub async fn tail(&self, url: &str, size: u64, length: u64) -> Result<Bytes> {
        let range = size.saturating_sub(length)..size;
        Ok(self.store.get_range(&self.path(url)?, range).await?)
    }

    pub async fn exists(&self, url: &str) -> Result<bool> {
        match self.store.head(&self.path(url)?).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn list(&self, location: &str) -> Result<Vec<(String, i64)>> {
        Ok(self
            .listed(location)
            .await?
            .into_iter()
            .map(|o| (o.url, o.age))
            .collect())
    }

    pub async fn listed(&self, location: &str) -> Result<Vec<Listed>> {
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs() as i64);
        let prefix = self.path(location)?;
        let found: Vec<_> = self.store.list(Some(&prefix)).try_collect().await?;
        Ok(found
            .into_iter()
            .map(|o| Listed {
                url: format!("{}/{}", self.base, o.location),
                size: o.size,
                age: now - o.last_modified.timestamp(),
            })
            .collect())
    }

    pub async fn delete(&self, url: &str) -> Result<()> {
        match self.store.delete(&self.path(url)?).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    pub(crate) async fn delete_all(&self, urls: &[String]) -> (Vec<String>, Option<Error>) {
        let mut pending = BTreeMap::new();
        let mut failed = None;
        for url in urls {
            match self.path(url) {
                Ok(path) => {
                    pending.insert(path, url);
                }
                Err(e) => {
                    failed.get_or_insert(e);
                }
            }
        }
        let paths: Vec<_> = pending.keys().cloned().map(Ok).collect();
        let mut results = self.store.delete_stream(stream::iter(paths).boxed());
        let mut gone = Vec::new();
        while let Some(result) = results.next().await {
            if let Some(url) = result.ok().and_then(|path| pending.remove(&path)) {
                gone.push(url.clone());
            }
        }
        for url in pending.into_values() {
            match self.delete(url).await {
                Ok(()) => gone.push(url.clone()),
                Err(e) => {
                    failed.get_or_insert(e);
                    break;
                }
            }
        }
        (gone, failed)
    }
}

#[cfg(feature = "hdfs")]
fn hdfs(base: &str) -> Result<Arc<dyn ObjectStore>> {
    let built = hdfs_native_object_store::HdfsObjectStoreBuilder::new()
        .with_url(base)
        .build();
    match built {
        Ok(store) => Ok(Arc::new(store)),
        Err(e) if base.starts_with("viewfs://") && e.to_string().contains("No viewfs fallback mount found") => {
            let cluster = base.trim_start_matches("viewfs://");
            Err(Error::Location(format!(
                "{base}: its mount table has no fs.viewfs.mounttable.{cluster}.linkFallback, which MetaLake's HDFS \
                 client needs even when a link covers the warehouse: add one, or name the warehouse by the hdfs:// \
                 of the namespace its link leads to"
            )))
        }
        Err(e) => Err(e.into()),
    }
}

#[cfg(not(feature = "hdfs"))]
fn hdfs(base: &str) -> Result<Arc<dyn ObjectStore>> {
    Err(Error::Location(format!(
        "{base}: HDFS is reached with the feature `hdfs` of metalake, which this build does not have"
    )))
}

#[cfg(test)]
mod listing {
    use super::*;

    #[tokio::test]
    async fn listed_with_sizes_under_the_prefix() {
        let storage = Storage::in_memory();
        for (url, bytes) in [
            ("memory:///hive/t/dt=1/a.parquet", &b"0123"[..]),
            ("memory:///hive/t/dt=2/b.parquet", &b"01"[..]),
            ("memory:///hive/u/c.parquet", &b"0"[..]),
        ] {
            storage.put(url, Bytes::from(bytes.to_vec())).await.unwrap();
        }
        let mut found = storage.listed("memory:///hive/t").await.unwrap();
        found.sort_by(|a, b| a.url.cmp(&b.url));
        let sizes: Vec<(&str, u64)> = found.iter().map(|o| (o.url.as_str(), o.size)).collect();
        assert_eq!(
            sizes,
            [
                ("memory:///hive/t/dt=1/a.parquet", 4),
                ("memory:///hive/t/dt=2/b.parquet", 2)
            ]
        );
        assert!(found.iter().all(|o| o.age >= 0 && o.age < 60));
    }
}

#[cfg(all(test, not(feature = "hdfs")))]
mod tests {
    use super::*;

    #[test]
    fn hdfs_needs_its_feature() {
        for location in ["hdfs://nn:8020/lake", "viewfs://cluster/lake"] {
            let error = Storage::new(location, Vec::<(String, String)>::new()).unwrap_err();
            assert!(error.to_string().contains("feature `hdfs`"), "{error}");
        }
    }
}
