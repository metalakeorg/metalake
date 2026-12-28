use std::future::Future;
use std::time::{SystemTime, UNIX_EPOCH};

use metalake::Storage;
use metalake_errors::{
    Cause, InternalErrorPipeline, InvalidPipelineName, PipelineAlreadyExists, PipelineLockNotAvailable,
    PipelineNotFound, PipelineRecordWriteFailed,
};
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Desired {
    Running,
    Suspended,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RunnerKind {
    Process,
    Docker,
    Remote,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Handle {
    pub kind: RunnerKind,
    pub id: String,
    pub host: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub name: String,
    pub query: String,
    pub parallelism: u32,
    pub desired: Desired,
    pub created_at: u64,
    pub reads: Vec<String>,
    pub writes: Vec<String>,
    #[serde(default = "main")]
    pub on: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner: Option<Handle>,
}

fn main() -> String {
    metalake::path::MAIN.to_string()
}

impl Record {
    pub fn new(name: &str, query: &str, parallelism: u32, reads: Vec<String>, writes: Vec<String>, on: &str) -> Self {
        Self {
            name: name.to_string(),
            query: query.to_string(),
            parallelism,
            desired: Desired::Running,
            created_at: SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs()),
            reads,
            writes,
            on: on.to_string(),
            runner: None,
        }
    }
}

pub fn check_name(name: &str) -> Result<()> {
    let mut chars = name.chars();
    let first = chars.next().is_some_and(|c| c.is_ascii_lowercase());
    let rest = chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-');
    if first && rest && name.len() <= 63 {
        return Ok(());
    }
    Err(Error::new(InvalidPipelineName::new(name)))
}

pub struct Records {
    storage: Storage,
    base: String,
}

const RECORD: &str = "pipeline.json";
const LOCK: &str = "lock";
const LOCK_TTL: std::time::Duration = std::time::Duration::from_secs(300);

impl Records {
    pub fn new(storage: Storage, warehouse: &str) -> Self {
        let base = format!("{}/_pipelines", warehouse.trim_end_matches('/'));
        Self { storage, base }
    }

    fn dir(&self, name: &str) -> String {
        format!("{}/{name}", self.base)
    }

    fn url(&self, name: &str) -> String {
        format!("{}/{RECORD}", self.dir(name))
    }

    pub fn state(&self, name: &str) -> String {
        format!("{}/state", self.dir(name))
    }

    pub async fn create(&self, record: &Record) -> Result<()> {
        let path = self.storage.path(&self.url(&record.name))?;
        let options = PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };
        match self.storage.store().put_opts(&path, payload(record)?, options).await {
            Ok(_) => Ok(()),
            Err(object_store::Error::AlreadyExists { .. }) => {
                Err(Error::new(PipelineAlreadyExists::new(record.name.to_string())))
            }
            Err(e) => Err(Error::new(PipelineRecordWriteFailed::new(
                record.name.to_string(),
                Cause::of(e),
            ))),
        }
    }

    pub async fn put(&self, record: &Record) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(record)
            .map_err(|_| Error::new(InternalErrorPipeline::record_serialize_failed()))?;
        self.storage.put(&self.url(&record.name), bytes.into()).await
    }

    pub async fn has(&self, name: &str) -> Result<bool> {
        self.storage.exists(&self.url(name)).await
    }

    pub async fn get(&self, name: &str) -> Result<Record> {
        let url = self.url(name);
        if !self.storage.exists(&url).await? {
            return Err(Error::new(PipelineNotFound::new(name)));
        }
        let bytes = self.storage.get(&url).await?;
        serde_json::from_slice(&bytes)
            .map_err(|e| Error::new(InternalErrorPipeline::malformed_record_with(|s| s.cause(Cause::of(e)))))
    }

    pub async fn list(&self) -> Result<Vec<Record>> {
        let mut names: Vec<String> = self
            .storage
            .list(&self.base)
            .await?
            .into_iter()
            .filter_map(|(url, _)| {
                let (_, rest) = url.rsplit_once("/_pipelines/")?;
                let name = rest.strip_suffix(&format!("/{RECORD}"))?;
                (!name.contains('/')).then(|| name.to_string())
            })
            .collect();
        names.sort();
        let mut records = Vec::with_capacity(names.len());
        for name in names {
            records.push(self.get(&name).await?);
        }
        Ok(records)
    }

    pub async fn locked<T>(&self, name: &str, work: impl Future<Output = Result<T>>) -> Result<T> {
        let lock = self.lock(name).await?;
        let done = work.await;
        lock.release().await;
        done
    }

    async fn lock(&self, name: &str) -> Result<Lock> {
        let url = format!("{}/{LOCK}", self.dir(name));
        let path = self.storage.path(&url)?;
        let store = self.storage.store().clone();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
        let token = format!("{} {} {now}", uuid::Uuid::new_v4().simple(), super::runner::host());
        let taken = |mode| {
            let store = store.clone();
            let path = path.clone();
            let token = token.clone();
            async move {
                let options = PutOptions {
                    mode,
                    ..Default::default()
                };
                store.put_opts(&path, PutPayload::from(token), options).await
            }
        };
        let busy = |held: &str| {
            let parts: Vec<&str> = held.split(' ').collect();
            let unavailable = metalake_errors::PipelineLockNotAvailable::new(name);
            Error::new(match parts.as_slice() {
                [_, host, _] | [host, _] if !host.is_empty() => unavailable.host(*host),
                _ => unavailable,
            })
        };
        let failed = |e: object_store::Error| Error::new(PipelineLockNotAvailable::new(name).cause(Cause::of(e)));
        let lock = Lock {
            store: store.clone(),
            path: path.clone(),
            token: token.clone(),
            released: false,
        };
        match taken(PutMode::Create).await {
            Ok(_) => return Ok(lock),
            Err(object_store::Error::AlreadyExists { .. }) => {}
            Err(e) => return Err(failed(e)),
        }
        let held = match store.get(&path).await {
            Ok(held) => held,
            Err(object_store::Error::NotFound { .. }) => {
                return match taken(PutMode::Create).await {
                    Ok(_) => Ok(lock),
                    Err(object_store::Error::AlreadyExists { .. }) => Err(busy("")),
                    Err(e) => Err(failed(e)),
                };
            }
            Err(e) => return Err(failed(e)),
        };
        let version = UpdateVersion {
            e_tag: held.meta.e_tag.clone(),
            version: held.meta.version.clone(),
        };
        let text = String::from_utf8_lossy(&held.bytes().await.map_err(failed)?).to_string();
        let since: u64 = text.rsplit(' ').next().and_then(|s| s.parse().ok()).unwrap_or(0);
        if now.saturating_sub(since) < LOCK_TTL.as_secs() {
            return Err(busy(&text));
        }
        match taken(PutMode::Update(version)).await {
            Ok(_) => Ok(lock),
            Err(object_store::Error::Precondition { .. }) => Err(busy("")),
            Err(object_store::Error::NotImplemented { .. }) => {
                let _ = store.delete(&path).await;
                match taken(PutMode::Create).await {
                    Ok(_) => Ok(lock),
                    Err(object_store::Error::AlreadyExists { .. }) => Err(busy("")),
                    Err(e) => Err(failed(e)),
                }
            }
            Err(e) => Err(failed(e)),
        }
    }

    pub async fn delete(&self, name: &str) -> Result<()> {
        for (url, _) in self.storage.list(&self.dir(name)).await? {
            if url.ends_with(&format!("/{LOCK}")) {
                continue;
            }
            self.storage.delete(&url).await?;
        }
        Ok(())
    }
}

pub struct Lock {
    store: std::sync::Arc<dyn ObjectStore>,
    path: object_store::path::Path,
    token: String,
    released: bool,
}

impl Lock {
    async fn release(mut self) {
        self.released = true;
        release(self.store.clone(), self.path.clone(), self.token.clone()).await;
    }
}

impl Drop for Lock {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(release(self.store.clone(), self.path.clone(), self.token.clone()));
        }
    }
}

async fn release(store: std::sync::Arc<dyn ObjectStore>, path: object_store::path::Path, token: String) {
    let Ok(held) = store.get(&path).await else {
        return;
    };
    if held.bytes().await.is_ok_and(|held| held.as_ref() == token.as_bytes()) {
        let _ = store.delete(&path).await;
    }
}

fn payload(record: &Record) -> Result<PutPayload> {
    let bytes =
        serde_json::to_vec_pretty(record).map_err(|_| Error::new(InternalErrorPipeline::record_serialize_failed()))?;
    Ok(PutPayload::from(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(name: &str) -> Record {
        Record::new(
            name,
            "INSERT INTO t SELECT * FROM s",
            1,
            vec!["s".into()],
            vec!["t".into()],
            "main",
        )
    }

    #[tokio::test]
    async fn a_name_is_taken_once() {
        let records = Records::new(Storage::in_memory(), "memory:///wh");
        records.create(&record("totals")).await.unwrap();
        let again = records.create(&record("totals")).await.unwrap_err();
        let r = &again;
        assert_eq!(r.condition().name(), "PIPELINE_ALREADY_EXISTS");
        assert_eq!(r.param("pipeline").as_deref(), Some("totals"));

        let mut changed = records.get("totals").await.unwrap();
        changed.desired = Desired::Suspended;
        records.put(&changed).await.unwrap();
        assert_eq!(records.get("totals").await.unwrap(), changed);
    }

    #[tokio::test]
    async fn listed_and_dropped() {
        let records = Records::new(Storage::in_memory(), "memory:///wh");
        for name in ["b", "a"] {
            records.create(&record(name)).await.unwrap();
        }
        let state = format!("{}/checkpoint-1", records.state("a"));
        records.storage.put(&state, Vec::new().into()).await.unwrap();
        let names: Vec<String> = records.list().await.unwrap().into_iter().map(|r| r.name).collect();
        assert_eq!(names, ["a", "b"], "a checkpoint is not a pipeline");

        records.delete("a").await.unwrap();
        assert!(!records.storage.exists(&state).await.unwrap(), "its state goes with it");
        let names: Vec<String> = records.list().await.unwrap().into_iter().map(|r| r.name).collect();
        assert_eq!(names, ["b"]);
        let missing = records.get("a").await.unwrap_err();
        let r = &missing;
        assert_eq!(r.condition().name(), "PIPELINE_NOT_FOUND");
        assert_eq!(r.param("pipeline").as_deref(), Some("a"));
    }

    #[tokio::test]
    async fn dropping_one_leaves_another_of_a_longer_name() {
        let records = Records::new(Storage::in_memory(), "memory:///wh");
        for name in ["a", "ab"] {
            records.create(&record(name)).await.unwrap();
            let state = format!("{}/checkpoint-1", records.state(name));
            records.storage.put(&state, Vec::new().into()).await.unwrap();
        }
        records.delete("a").await.unwrap();
        assert!(records.has("ab").await.unwrap());
        let state = format!("{}/checkpoint-1", records.state("ab"));
        assert!(records.storage.exists(&state).await.unwrap(), "its state stays");
    }

    #[tokio::test]
    async fn one_caller_at_a_time() {
        let records = Records::new(Storage::in_memory(), "memory:///wh");
        records.create(&record("t")).await.unwrap();
        let held = records
            .locked("t", async {
                let other = records.locked("t", async { Ok(()) }).await.unwrap_err();
                assert!(other.is("PIPELINE_LOCK_NOT_AVAILABLE"), "{other}");
                assert!(
                    other.to_string().contains(&super::super::runner::host()),
                    "says who: {other}"
                );
                Ok(1)
            })
            .await
            .unwrap();
        assert_eq!(held, 1);
        let failed: Result<()> = records
            .locked("t", async {
                Err(Error::new(metalake_errors::PipelineRunnerCommandFailed::new(
                    metalake_errors::Cause::foreign("x"),
                )))
            })
            .await;
        assert!(failed.is_err());
        records
            .locked("t", async { Ok(()) })
            .await
            .expect("released however the work ended");

        let lock = format!("{}/{LOCK}", records.dir("t"));
        records
            .storage
            .put(&lock, "gone 1".as_bytes().to_vec().into())
            .await
            .unwrap();
        records
            .locked("t", async { Ok(()) })
            .await
            .expect("a stale lock is taken over");
        assert_eq!(records.list().await.unwrap().len(), 1, "a lock is not a pipeline");
    }

    #[tokio::test]
    async fn a_lock_outlives_the_drop_it_guards() {
        let records = Records::new(Storage::in_memory(), "memory:///wh");
        records.create(&record("t")).await.unwrap();
        records
            .locked("t", async {
                records.delete("t").await?;
                let other = records.locked("t", async { Ok(()) }).await.unwrap_err();
                assert!(other.is("PIPELINE_LOCK_NOT_AVAILABLE"), "{other}");
                Ok(())
            })
            .await
            .unwrap();
        records
            .locked("t", async { Ok(()) })
            .await
            .expect("released by its holder");
    }

    #[tokio::test]
    async fn a_lock_is_released_by_its_holder_alone() {
        let records = Records::new(Storage::in_memory(), "memory:///wh");
        let lock = format!("{}/{LOCK}", records.dir("t"));
        let mine = records.lock("t").await.unwrap();
        records
            .storage
            .put(&lock, "theirs host 9999999999".as_bytes().to_vec().into())
            .await
            .unwrap();
        mine.release().await;
        assert!(records.storage.exists(&lock).await.unwrap());
    }

    #[tokio::test]
    async fn an_interrupted_change_releases_its_lock() {
        let records = Records::new(Storage::in_memory(), "memory:///wh");
        let interrupted = records.locked("t", std::future::pending::<Result<()>>());
        let _ = tokio::time::timeout(std::time::Duration::from_millis(50), interrupted).await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        records
            .locked("t", async { Ok(()) })
            .await
            .expect("released in the background");
    }

    #[test]
    fn names() {
        for good in ["totals", "a", "orders-by_day2"] {
            check_name(good).unwrap();
        }
        for bad in ["", "Totals", "1x", "a b", "a/b", "_x"] {
            assert!(check_name(bad).is_err(), "{bad:?}");
        }
    }
}
