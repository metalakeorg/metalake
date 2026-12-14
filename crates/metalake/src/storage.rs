//! Object storage, behind one handle per location (`object_store`). The catalog stores locations and paths as URLs
//! (`gs://lake/t/a.parquet`); a handle reaches every path under its location's store. Local disk and memory are
//! always there; S3, GCS and Azure come with the crate's features of the same names, and HDFS (`hdfs://`, `viewfs://`)
//! with `hdfs`, configured by Hadoop's own files (`HADOOP_CONF_DIR`) and the process's Kerberos ticket.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::SystemTime;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::{StreamExt, TryStreamExt, stream};
#[cfg(not(feature = "hdfs"))]
use metalake_errors::BuildFeatureNotEnabled;
#[cfg(feature = "hdfs")]
use metalake_errors::MissingViewfsFallback;
use metalake_errors::{
    Cause, RemotePathCredentialUnresolved, RemotePathReadOnly, StoragePathParseFailed, UrlParseFailed,
    WarehousePathMismatch,
};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use tokio::sync::Mutex;

use crate::error::{Error, Result};

/// An object under a location, as a listing finds it: its URL as the catalog spells it, its size, and its age.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    pub url: String,
    pub size: u64,
    /// Seconds since it was last written.
    pub age: i64,
}

/// A prefix of a store outside the warehouse whose files tables may reference and read, never write (a remote path):
/// `s3://acme/datos/`. Its credential is a reference the lake's host resolves, never a secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemotePath {
    pub id: uuid::Uuid,
    pub name: String,
    /// Scheme, authority and prefix, ending in `/`.
    pub url: String,
    pub credential: String,
}

/// What a store under a remote path is opened with: `object_store`'s options (`aws_access_key_id`, `region`…), and
/// when they stop being valid.
#[derive(Clone, PartialEq, Eq)]
pub struct StoreCredential {
    pub options: Vec<(String, String)>,
    /// None: they do not expire.
    pub expires_at: Option<SystemTime>,
}

impl std::fmt::Debug for StoreCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let keys: Vec<&str> = self.options.iter().map(|(k, _)| k.as_str()).collect();
        f.debug_struct("StoreCredential")
            .field("options", &keys)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// Resolves a remote path's credential, a reference the catalog keeps, into what opens its store. The lake's host
/// implements it: a client from its own configuration, a service from where it keeps its credentials. A credential it
/// does not know is `REMOTE_PATH_CREDENTIAL_UNRESOLVED.NOT_FOUND`; one it knows and cannot obtain, `.FAILED`.
pub trait CredentialResolver: Send + Sync + std::fmt::Debug {
    fn resolve<'a>(&'a self, credential: &'a str, url: &'a str) -> BoxFuture<'a, Result<StoreCredential>>;
}

/// The store of a location, and the URL prefix of every path in it; and, when the host gives them, the remote paths
/// whose files it reads, each in a store of its own.
#[derive(Debug, Clone)]
pub struct Storage {
    store: Arc<dyn ObjectStore>,
    /// The scheme and authority of the location, `gs://lake` or `file://`, which every path it holds starts with.
    base: String,
    remote: RemotePaths,
}

/// A remote path's store, opened the first time a path under it is asked for.
type Opened = Arc<Mutex<Option<OpenStore>>>;

/// A remote path's store as opened, and when the credential it was opened with expires: none, never.
type OpenStore = (Arc<dyn ObjectStore>, Option<SystemTime>);

/// How long before its credential expires a remote path's store is opened again: a read begun then ends in time.
const RENEW_BEFORE: std::time::Duration = std::time::Duration::from_secs(5 * 60);

/// Whether a store opened with a credential that expires at `expires` serves a read begun now.
fn fresh(expires: Option<SystemTime>) -> bool {
    expires.is_none_or(|at| {
        at.duration_since(SystemTime::now())
            .is_ok_and(|left| left > RENEW_BEFORE)
    })
}

/// The remote paths a host gives its storages, with the resolver of their credentials: one registry, shared by every
/// storage given it and their clones, which a host sets again when the catalog's remote paths change.
#[derive(Debug, Clone, Default)]
pub struct RemotePaths {
    inner: Arc<RemoteInner>,
}

#[derive(Debug, Default)]
struct RemoteInner {
    resolver: Option<Arc<dyn CredentialResolver>>,
    /// Each remote path with its store; the longest first.
    paths: std::sync::RwLock<Vec<(RemotePath, Opened)>>,
}

impl RemotePaths {
    /// None yet, their credentials resolved by `resolver`.
    pub fn new(resolver: Arc<dyn CredentialResolver>) -> Self {
        Self {
            inner: Arc::new(RemoteInner {
                resolver: Some(resolver),
                paths: Default::default(),
            }),
        }
    }

    /// These remote paths from now on: a store already opened stays for a remote path that is the same.
    pub fn set(&self, paths: Vec<RemotePath>) {
        let mut held = self.inner.paths.write().expect("remote paths' lock");
        let mut next: Vec<(RemotePath, Opened)> = paths
            .into_iter()
            .map(|p| {
                let opened = held
                    .iter()
                    .find(|(q, _)| *q == p)
                    .map(|(_, o)| o.clone())
                    .unwrap_or_default();
                (p, opened)
            })
            .collect();
        next.sort_by_key(|(p, _)| std::cmp::Reverse(p.url.len()));
        *held = next;
    }

    /// The remote path a URL lies under, the longest that holds it, if any.
    pub fn holding(&self, url: &str) -> Option<RemotePath> {
        self.held()
            .into_iter()
            .map(|(p, _)| p)
            .find(|p| url.starts_with(&p.url) || url == p.url.trim_end_matches('/'))
    }

    /// What `path`'s credential resolves into, by this registry's resolver.
    pub async fn resolve(&self, path: &RemotePath) -> Result<StoreCredential> {
        let Some(resolver) = &self.inner.resolver else {
            return Err(Error::new(
                RemotePathCredentialUnresolved::new(path.credential.as_str(), path.url.as_str()).not_found(),
            ));
        };
        resolver.resolve(&path.credential, &path.url).await
    }

    /// The remote paths, the longest first.
    pub fn get(&self) -> Vec<RemotePath> {
        self.held().into_iter().map(|(p, _)| p).collect()
    }

    fn held(&self) -> Vec<(RemotePath, Opened)> {
        self.inner.paths.read().expect("remote paths' lock").clone()
    }
}

/// Where a URL lies: in the warehouse's store, or under a remote path.
enum Place {
    Warehouse,
    Remote(RemotePath, Opened),
}

impl Storage {
    /// The store of `location`, a URL, with the options of its service (credentials, region…), which stay with the
    /// caller and are never stored in the catalog.
    pub fn new<I, K, V>(location: &str, options: I) -> Result<Self>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        let url = url::Url::parse(location).map_err(|e| Error::new(UrlParseFailed::new(Cause::of(e))))?;
        let base = format!("{}://{}", url.scheme(), url.authority());
        let store = match url.scheme() {
            // The whole file system is the store, as a bucket is: its keys are absolute paths from its root. The
            // options of the clouds do not apply to it.
            "hdfs" | "viewfs" => hdfs(&base)?,
            _ => Arc::from(
                object_store::parse_url_opts(&url, options)
                    .map_err(|e| {
                        metalake_errors_transport::report::Report::new(metalake_errors::StoragePathParseFailed::new(
                            url.as_str(),
                            metalake_errors::Cause::of(e),
                        ))
                    })?
                    .0,
            ),
        };
        Ok(Self {
            store,
            base,
            remote: RemotePaths::default(),
        })
    }

    /// A store the engine already has, for the paths under `location`, a URL.
    pub fn from_store(location: &str, store: Arc<dyn ObjectStore>) -> Result<Self> {
        let url = url::Url::parse(location).map_err(|e| Error::new(UrlParseFailed::new(Cause::of(e))))?;
        Ok(Self {
            store,
            base: format!("{}://{}", url.scheme(), url.authority()),
            remote: RemotePaths::default(),
        })
    }

    /// A store in memory, for tests and for files that never leave the process.
    pub fn in_memory() -> Self {
        Self {
            store: Arc::new(object_store::memory::InMemory::new()),
            base: "memory://".into(),
            remote: RemotePaths::default(),
        }
    }

    /// This storage, reading also the files under `paths`, each in a store opened with what `resolver` resolves its
    /// credential into, the first time a path under it is asked for.
    pub fn with_remote_paths(self, paths: Vec<RemotePath>, resolver: Arc<dyn CredentialResolver>) -> Self {
        let remote = RemotePaths::new(resolver);
        remote.set(paths);
        self.with_remote(remote)
    }

    /// This storage, reading also the files under the remote paths of `remote`, as they are when each is asked for:
    /// what the host sets in it later, this storage and its clones see.
    pub fn with_remote(self, remote: RemotePaths) -> Self {
        Self { remote, ..self }
    }

    /// This storage, reading also the files under `path` in `store`, a store the host already has, rooted as
    /// `object_store` roots the store of its URL. The remote paths it had stay.
    pub fn with_remote_store(self, path: RemotePath, store: Arc<dyn ObjectStore>) -> Self {
        let mut paths = self.remote.held();
        paths.push((path, Arc::new(Mutex::new(Some((store, None))))));
        paths.sort_by_key(|(p, _)| std::cmp::Reverse(p.url.len()));
        let remote = RemotePaths {
            inner: Arc::new(RemoteInner {
                resolver: self.remote.inner.resolver.clone(),
                paths: std::sync::RwLock::new(paths),
            }),
        };
        self.with_remote(remote)
    }

    /// Where `url` lies: under the longest remote path that holds it, a prefix ending at a `/` of it or the whole of
    /// it; else in the warehouse's store, if it is on its scheme and authority.
    fn place(&self, url: &str) -> Result<Place> {
        let held = self.remote.held();
        for (path, store) in &held {
            if url.starts_with(&path.url) || url == path.url.trim_end_matches('/') {
                return Ok(Place::Remote(path.clone(), store.clone()));
            }
        }
        let parsed = url::Url::parse(url).map_err(|e| Error::new(UrlParseFailed::new(Cause::of(e))))?;
        if format!("{}://{}", parsed.scheme(), parsed.authority()) != self.base {
            // Where it was looked for: the warehouse, and each remote path.
            let expected: Vec<&str> = std::iter::once(self.base.as_str())
                .chain(held.iter().map(|(p, _)| p.url.as_str()))
                .collect();
            return Err(Error::new(WarehousePathMismatch::new(url, expected.join(", "))));
        }
        Ok(Place::Warehouse)
    }

    /// The store `url` lies in, and its path there: the warehouse's, or a remote path's, opened if it is not yet.
    pub async fn store_for(&self, url: &str) -> Result<(Arc<dyn ObjectStore>, Path)> {
        let path = self.path(url)?;
        match self.place(url)? {
            Place::Warehouse => Ok((self.store.clone(), path)),
            Place::Remote(remote, cell) => {
                // One read at a time opens it, or opens it again when its credential is about to expire.
                let mut held = cell.lock().await;
                if let Some((store, expires)) = held.as_ref()
                    && fresh(*expires)
                {
                    return Ok((store.clone(), path));
                }
                let opened = self.open(&remote).await?;
                let store = opened.0.clone();
                *held = Some(opened);
                Ok((store, path))
            }
        }
    }

    /// The store of a remote path, with the options its credential resolves into, and when they expire.
    async fn open(&self, remote: &RemotePath) -> Result<OpenStore> {
        let unresolved = || RemotePathCredentialUnresolved::new(remote.credential.as_str(), remote.url.as_str());
        let Some(resolver) = &self.remote.inner.resolver else {
            return Err(Error::new(unresolved().not_found()));
        };
        let credential = resolver.resolve(&remote.credential, &remote.url).await?;
        let url = url::Url::parse(&remote.url).map_err(|e| Error::new(UrlParseFailed::new(Cause::of(e))))?;
        let (store, _) = object_store::parse_url_opts(&url, credential.options)
            .map_err(|e| Error::new(unresolved().cause(Cause::of(e)).failed()))?;
        Ok((Arc::from(store), credential.expires_at))
    }

    /// Refuses to write or delete under a remote path: the lake only reads there.
    fn writable(&self, url: &str) -> Result<()> {
        match self.place(url)? {
            Place::Warehouse => Ok(()),
            Place::Remote(..) => Err(Error::new(RemotePathReadOnly::new(url))),
        }
    }

    /// The URL of a place in this store as a user gives it: a path in it, `/user/hive/…` or `raw/orders`, after the
    /// store's scheme and authority; a URL, as it is, refused unless it is on the store, so that one spelling holds.
    /// No `/` at its end.
    pub fn url_of(&self, given: &str) -> Result<String> {
        let given = given.trim_end_matches('/');
        let url = if given.contains("://") {
            given.to_string()
        } else {
            format!("{}/{}", self.base, given.trim_start_matches('/'))
        };
        if self.path(&url).is_err() {
            return Err(Error::new(
                WarehousePathMismatch::new(given, given)
                    .url(url)
                    .warehouse(self.base.to_string()),
            ));
        }
        Ok(url)
    }

    /// The scheme and authority every path of this store starts with.
    pub fn base(&self) -> &str {
        &self.base
    }

    /// The store, for an engine that reads through `object_store` itself.
    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    /// The path in its store of `url`, which must be on the warehouse's scheme and authority or under a remote path.
    pub fn path(&self, url: &str) -> Result<Path> {
        self.place(url)?;
        let parsed = url::Url::parse(url).map_err(|e| Error::new(UrlParseFailed::new(Cause::of(e))))?;
        Path::from_url_path(parsed.path()).map_err(|e| Error::new(StoragePathParseFailed::new(url, Cause::of(e))))
    }

    pub async fn put(&self, url: &str, bytes: Bytes) -> Result<()> {
        self.writable(url)?;
        self.store
            .put(&self.path(url)?, PutPayload::from(bytes))
            .await
            .map_err(|e| {
                metalake_errors_transport::report::Report::new(metalake_errors::StorageWriteFailed::new(
                    metalake_errors::Cause::of(e),
                ))
            })?;
        Ok(())
    }

    pub async fn get(&self, url: &str) -> Result<Bytes> {
        let (store, path) = self.store_for(url).await?;
        store
            .get(&path)
            .await
            .map_err(crate::storage::read_failed)?
            .bytes()
            .await
            .map_err(crate::storage::read_failed)
    }

    /// The last `length` bytes of an object of `size` bytes.
    pub async fn tail(&self, url: &str, size: u64, length: u64) -> Result<Bytes> {
        let range = size.saturating_sub(length)..size;
        let (store, path) = self.store_for(url).await?;
        store.get_range(&path, range).await.map_err(crate::storage::read_failed)
    }

    /// Whether an object is there.
    pub async fn exists(&self, url: &str) -> Result<bool> {
        let (store, path) = self.store_for(url).await?;
        match store.head(&path).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(metalake_errors_transport::report::Report::new(
                metalake_errors::StorageListFailed::new(metalake_errors::Cause::of(e)),
            )),
        }
    }

    /// The objects under `location`, each with its age in seconds, as the catalog would spell its URL.
    pub async fn list(&self, location: &str) -> Result<Vec<(String, i64)>> {
        Ok(self
            .listed(location)
            .await?
            .into_iter()
            .map(|o| (o.url, o.age))
            .collect())
    }

    /// The objects under `location`, with their sizes, as the catalog would spell their URLs: what registering files
    /// that are already there needs to read their footers, a request each.
    pub async fn listed(&self, location: &str) -> Result<Vec<Listed>> {
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs() as i64);
        let (store, prefix) = self.store_for(location).await?;
        let parsed = url::Url::parse(location).map_err(|e| Error::new(UrlParseFailed::new(Cause::of(e))))?;
        let base = format!("{}://{}", parsed.scheme(), parsed.authority());
        let found: Vec<_> = store.list(Some(&prefix)).try_collect().await.map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::StorageListFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })?;
        Ok(found
            .into_iter()
            .map(|o| Listed {
                url: format!("{base}/{}", o.location),
                size: o.size,
                age: now - o.last_modified.timestamp(),
            })
            .collect())
    }

    /// Deletes an object; deleting one that is not there is not an error, since sweeping may be repeated (RET-4).
    pub async fn delete(&self, url: &str) -> Result<()> {
        self.writable(url)?;
        match self.store.delete(&self.path(url)?).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(crate::storage::read_failed(e)),
        }
    }

    /// Deletes objects through the store's batches, and answers those that are gone and the error that stopped it, if
    /// any. A batch may report an object already gone as a failure, without saying which: what it leaves goes one at
    /// a time, up to the first that truly fails.
    pub(crate) async fn delete_all(&self, urls: &[String]) -> (Vec<String>, Option<Error>) {
        let mut pending = BTreeMap::new();
        let mut failed = None;
        for url in urls {
            match self.writable(url).and_then(|()| self.path(url)) {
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

/// The store of a NameNode or a nameservice, `hdfs://nn:8020` or `viewfs://cluster`.
///
/// `hdfs-native` builds a ViewFS mount table only with a `linkFallback`, which Hadoop does not require: a table of
/// explicit links alone is refused as the store is made, whatever path the warehouse is under. That is said with what
/// to do, rather than as the client's own words. No fallback is made up here: it would change where the cluster's
/// paths lead.
#[cfg(feature = "hdfs")]
fn hdfs(base: &str) -> Result<Arc<dyn ObjectStore>> {
    let built = hdfs_native_object_store::HdfsObjectStoreBuilder::new()
        .with_url(base)
        .build();
    match built {
        Ok(store) => Ok(Arc::new(store)),
        Err(e) if base.starts_with("viewfs://") && e.to_string().contains("No viewfs fallback mount found") => {
            let cluster = base.trim_start_matches("viewfs://");
            Err(Error::new(MissingViewfsFallback::new(
                base,
                format!("fs.viewfs.mounttable.{cluster}.linkFallback"),
                cluster,
            )))
        }
        Err(e) => Err(Error::new(StoragePathParseFailed::new(base, Cause::of(e)))),
    }
}

#[cfg(all(test, not(feature = "hdfs")))]
mod tests {
    use super::*;

    #[test]
    fn hdfs_needs_its_feature() {
        for location in ["hdfs://nn:8020/lake", "viewfs://cluster/lake"] {
            let error = Storage::new(location, Vec::<(String, String)>::new()).unwrap_err();
            let report = &error;
            assert_eq!(
                report.condition().name(),
                "BUILD_FEATURE_NOT_ENABLED.HDFS",
                "{location}"
            );
            assert_eq!(report.param("feature").as_deref(), Some("hdfs"));
        }
    }
}

/// A failed read of the store into the capsule: an object that is not there is STORAGE_OBJECT_NOT_FOUND, any other
/// failure STORAGE_READ_FAILED, with the store's error as its cause.
pub(crate) fn read_failed(e: object_store::Error) -> crate::Error {
    match e {
        object_store::Error::NotFound { path, .. } => {
            crate::Error::new(metalake_errors::StorageObjectNotFound::new(path))
        }
        other => crate::Error::new(metalake_errors::StorageReadFailed::new(Cause::of(other))),
    }
}

#[cfg(not(feature = "hdfs"))]
fn hdfs(base: &str) -> Result<Arc<dyn ObjectStore>> {
    Err(Error::new(BuildFeatureNotEnabled::new("hdfs").path(base).hdfs()))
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

#[cfg(test)]
mod remote {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures_util::FutureExt;
    use object_store::memory::InMemory;

    use super::*;

    fn remote(name: &str, url: &str) -> RemotePath {
        RemotePath {
            id: uuid::Uuid::new_v4(),
            name: name.into(),
            url: url.into(),
            credential: name.into(),
        }
    }

    /// Resolves `known` into `options`, counting its calls; any other credential is not found.
    #[derive(Debug)]
    struct Counting {
        known: &'static str,
        options: Vec<(String, String)>,
        calls: AtomicUsize,
        /// How long what it resolves lasts: forever when none.
        lasting: Option<std::time::Duration>,
    }

    impl CredentialResolver for Counting {
        fn resolve<'a>(&'a self, credential: &'a str, url: &'a str) -> BoxFuture<'a, Result<StoreCredential>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let found = (credential == self.known).then(|| StoreCredential {
                options: self.options.clone(),
                expires_at: self.lasting.map(|d| SystemTime::now() + d),
            });
            async move {
                found.ok_or_else(|| Error::new(RemotePathCredentialUnresolved::new(credential, url).not_found()))
            }
            .boxed()
        }
    }

    fn condition(e: &Error) -> String {
        e.condition().name().to_string()
    }

    #[tokio::test]
    async fn a_url_under_a_remote_path_reads_from_its_store() {
        let store = Arc::new(InMemory::new());
        store
            .put(&Path::from("datos/ventas/a.parquet"), PutPayload::from_static(b"0123"))
            .await
            .unwrap();
        let storage = Storage::in_memory().with_remote_store(remote("acme", "memory://acme/datos/"), store);
        storage
            .put("memory:///wh/t/b.parquet", Bytes::from_static(b"01"))
            .await
            .unwrap();

        assert_eq!(
            storage.get("memory://acme/datos/ventas/a.parquet").await.unwrap(),
            &b"0123"[..]
        );
        assert_eq!(
            storage
                .tail("memory://acme/datos/ventas/a.parquet", 4, 2)
                .await
                .unwrap(),
            &b"23"[..]
        );
        assert!(storage.exists("memory://acme/datos/ventas/a.parquet").await.unwrap());
        let listed = storage.listed("memory://acme/datos/ventas").await.unwrap();
        assert_eq!(listed[0].url, "memory://acme/datos/ventas/a.parquet");
        assert_eq!(
            storage.url_of("memory://acme/datos/ventas/").unwrap(),
            "memory://acme/datos/ventas"
        );
        // The warehouse is where it was.
        assert_eq!(storage.get("memory:///wh/t/b.parquet").await.unwrap(), &b"01"[..]);
    }

    #[tokio::test]
    async fn a_remote_path_holds_what_lies_under_it_at_a_slash_and_is_never_written() {
        let storage =
            Storage::in_memory().with_remote_store(remote("acme", "memory://acme/datos/"), Arc::new(InMemory::new()));
        // A sibling that shares its text is not under it, nor is another bucket.
        for outside in ["memory://acme/datos2/a.parquet", "memory://other/datos/a.parquet"] {
            let refused = storage.path(outside).unwrap_err();
            assert_eq!(condition(&refused), "WAREHOUSE_PATH_MISMATCH", "{outside}");
            assert_eq!(
                refused.param("expected").as_deref(),
                Some("memory://, memory://acme/datos/")
            );
        }
        let url = "memory://acme/datos/a.parquet";
        let refused = storage.put(url, Bytes::from_static(b"x")).await.unwrap_err();
        assert_eq!(condition(&refused), "REMOTE_PATH_READ_ONLY");
        assert_eq!(
            condition(&storage.delete(url).await.unwrap_err()),
            "REMOTE_PATH_READ_ONLY"
        );
        let (gone, failed) = storage.delete_all(&[url.to_string()]).await;
        assert!(gone.is_empty());
        assert_eq!(failed.map(|e| condition(&e)).as_deref(), Some("REMOTE_PATH_READ_ONLY"));
    }

    #[tokio::test]
    async fn the_longest_remote_path_holding_a_url_is_its() {
        let (outer, inner) = (Arc::new(InMemory::new()), Arc::new(InMemory::new()));
        inner
            .put(&Path::from("datos/hot/a"), PutPayload::from_static(b"inner"))
            .await
            .unwrap();
        let storage = Storage::in_memory()
            .with_remote_store(remote("outer", "memory://acme/datos/"), outer)
            .with_remote_store(remote("inner", "memory://acme/datos/hot/"), inner);
        assert_eq!(storage.get("memory://acme/datos/hot/a").await.unwrap(), &b"inner"[..]);
    }

    #[tokio::test]
    async fn a_remote_store_is_opened_once_with_what_its_credential_resolves_into() {
        let resolver = Arc::new(Counting {
            known: "acme",
            options: vec![],
            calls: AtomicUsize::new(0),
            lasting: None,
        });
        let storage =
            Storage::in_memory().with_remote_paths(vec![remote("acme", "memory:///acme/datos/")], resolver.clone());
        for _ in 0..3 {
            assert!(!storage.clone().exists("memory:///acme/datos/a").await.unwrap());
        }
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);

        // A credential the resolver does not know.
        let unknown =
            Storage::in_memory().with_remote_paths(vec![remote("other", "memory:///other/x/")], resolver.clone());
        let refused = unknown.get("memory:///other/x/a").await.unwrap_err();
        assert_eq!(condition(&refused), "REMOTE_PATH_CREDENTIAL_UNRESOLVED.NOT_FOUND");

        // A store object_store cannot open: the credential failed.
        let unopened = Storage::in_memory().with_remote_paths(vec![remote("acme", "ftp://acme/x/")], resolver);
        let refused = unopened.get("ftp://acme/x/a").await.unwrap_err();
        assert_eq!(condition(&refused), "REMOTE_PATH_CREDENTIAL_UNRESOLVED.FAILED");
    }

    #[tokio::test]
    async fn a_remote_store_is_opened_again_as_its_credential_is_about_to_expire() {
        let reads = |minutes: u64| async move {
            let resolver = Arc::new(Counting {
                known: "acme",
                options: vec![],
                calls: AtomicUsize::new(0),
                lasting: Some(std::time::Duration::from_secs(minutes * 60)),
            });
            let storage =
                Storage::in_memory().with_remote_paths(vec![remote("acme", "memory:///acme/datos/")], resolver.clone());
            for _ in 0..3 {
                assert!(!storage.clone().exists("memory:///acme/datos/a").await.unwrap());
            }
            resolver.calls.load(Ordering::SeqCst)
        };
        // A credential of an hour serves each read; one of a minute is resolved again for each.
        assert_eq!(reads(60).await, 1);
        assert_eq!(reads(1).await, 3);
    }

    #[cfg(feature = "s3")]
    #[tokio::test]
    async fn an_s3_remote_path_opens_with_its_options() {
        let options = [
            ("aws_access_key_id", "AKIA"),
            ("aws_secret_access_key", "s"),
            ("aws_region", "eu-west-1"),
        ];
        let resolver = Arc::new(Counting {
            known: "acme",
            options: options.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            calls: AtomicUsize::new(0),
            lasting: None,
        });
        let storage = Storage::in_memory().with_remote_paths(vec![remote("acme", "s3://acme/datos/")], resolver);
        let (store, path) = storage.store_for("s3://acme/datos/ventas/a.parquet").await.unwrap();
        assert_eq!(path.as_ref(), "datos/ventas/a.parquet");
        assert_eq!(store.to_string(), "AmazonS3(acme)");
    }
}
