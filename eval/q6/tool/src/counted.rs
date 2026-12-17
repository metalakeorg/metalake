//! An object store that counts the requests made through it, with those before the first delete apart.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions,
    PutOptions, PutPayload, PutResult,
};
use serde_json::{Value, json};

/// The objects of one DeleteObjects request: object_store's S3 client groups a stream of deletes by it.
const DELETE_GROUP: u64 = 1000;

#[derive(Debug, Default)]
pub struct Counts {
    list: AtomicU64,
    get: AtomicU64,
    head: AtomicU64,
    put: AtomicU64,
    /// Objects handed to delete streams.
    deleted: Arc<AtomicU64>,
    first_delete: Mutex<Option<(Instant, Value)>>,
}

impl Counts {
    fn before(&self) -> Value {
        json!({"list": self.list.load(SeqCst), "get": self.get.load(SeqCst), "head": self.head.load(SeqCst),
               "put": self.put.load(SeqCst)})
    }

    fn delete(&self) {
        let mut first = self.first_delete.lock().expect("no holder panics");
        if first.is_none() {
            *first = Some((Instant::now(), self.before()));
        }
    }

    pub fn reset(&self) {
        for n in [&self.list, &self.get, &self.head, &self.put, &*self.deleted] {
            n.store(0, SeqCst);
        }
        *self.first_delete.lock().expect("no holder panics") = None;
    }

    /// When the first delete was sent, and the requests before it: neither when nothing was deleted.
    pub fn first_delete(&self) -> Option<(Instant, Value)> {
        self.first_delete.lock().expect("no holder panics").clone()
    }

    pub fn all(&self) -> Value {
        let mut all = self.before();
        all["delete"] = json!(self.deleted.load(SeqCst).div_ceil(DELETE_GROUP));
        all
    }
}

#[derive(Debug)]
pub struct Counted {
    pub inner: Arc<dyn ObjectStore>,
    pub counts: Arc<Counts>,
}

impl fmt::Display for Counted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Counted({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for Counted {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> object_store::Result<PutResult> {
        self.counts.put.fetch_add(1, SeqCst);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.counts.put.fetch_add(1, SeqCst);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        let count = if options.head { &self.counts.head } else { &self.counts.get };
        count.fetch_add(1, SeqCst);
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.counts.delete();
        let deleted = self.counts.deleted.clone();
        let counted = locations.inspect(move |_| {
            deleted.fetch_add(1, SeqCst);
        });
        self.inner.delete_stream(counted.boxed())
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.counts.list.fetch_add(1, SeqCst);
        self.inner.list(prefix)
    }

    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.counts.list.fetch_add(1, SeqCst);
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.counts.list.fetch_add(1, SeqCst);
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use futures::{TryStreamExt, stream};
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;

    use super::*;

    #[tokio::test]
    async fn requests_before_first_delete_apart() {
        let counts = Arc::new(Counts::default());
        let store = Counted { inner: Arc::new(InMemory::new()), counts: counts.clone() };
        for i in 0..1001 {
            store.put(&Path::from(format!("a/{i}")), PutPayload::from_static(b"x")).await.unwrap();
        }
        counts.reset();
        assert!(counts.first_delete().is_none());
        let paths: Vec<Path> = store.list(None).map_ok(|o| o.location).try_collect().await.unwrap();
        store.head(&paths[0]).await.unwrap();
        let gone: Vec<Path> = store.delete_stream(stream::iter(paths.into_iter().map(Ok)).boxed()).try_collect().await.unwrap();
        assert_eq!(gone.len(), 1001);
        store.list(None).try_collect::<Vec<_>>().await.unwrap();
        let (_, before) = counts.first_delete().unwrap();
        assert_eq!(before, json!({"list": 1, "get": 0, "head": 1, "put": 0}));
        assert_eq!(counts.all(), json!({"list": 2, "get": 0, "head": 1, "put": 0, "delete": 2}));
    }
}
