use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use futures_util::TryStreamExt;
use metalake_pg::records::{CommitEntry, ListedFile, NamespaceRow, RefRow, SnapshotEntry, TableName, TableSnapshot};
use metalake_pg::{CreateRef, Credential, Pool, PooledSession, Protocol, Retention, Roles, Session, Versions};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::credential::Auth;
use crate::error::{Error, Result};
use crate::table::Table;

#[derive(Debug, Clone)]
pub struct CatalogConfig {
    pub postgres: String,
    pub schema: String,
    pub connections: usize,
    pub warehouse: Option<String>,
    pub auth: Auth,
}

impl CatalogConfig {
    pub fn new(postgres: impl Into<String>, schema: impl Into<String>) -> Self {
        Self {
            postgres: postgres.into(),
            schema: schema.into(),
            connections: 8,
            warehouse: None,
            auth: Auth::Password,
        }
    }

    pub fn warehouse(mut self, url: impl Into<String>) -> Self {
        self.warehouse = Some(url.into());
        self
    }

    pub fn auth(mut self, auth: Auth) -> Self {
        self.auth = auth;
        self
    }

    fn reach(&self) -> Result<Reach> {
        let (postgres, credential) = self.auth.prepared(&self.postgres)?;
        Ok(Reach { postgres, credential })
    }
}

#[derive(Clone)]
struct Reach {
    postgres: String,
    credential: Option<Arc<dyn Credential>>,
}

impl std::fmt::Debug for Reach {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reach")
            .field("postgres", &crate::environment::without_password(&self.postgres))
            .field("credential", &self.credential)
            .finish()
    }
}

impl Reach {
    fn pool(&self, size: usize, wait: Duration) -> Result<Pool> {
        Ok(Pool::connecting(&self.postgres, size, wait, self.credential.clone())?)
    }
}

const WAIT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LatestPoints(HashMap<(i32, Uuid), i64>);

impl LatestPoints {
    pub fn seq(&self, table: &Table) -> Option<i64> {
        self.0.get(&(table.ref_id(), table.id())).copied()
    }
}

#[derive(Debug, Clone)]
pub struct Catalog {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    pool: Pool,
    reach: Reach,
    protocol: Protocol,
    schema: String,
    versions: Versions,
    warehouse: Option<String>,
    commit_time: bool,
}

impl Catalog {
    pub async fn connect(config: CatalogConfig) -> Result<Self> {
        let reach = config.reach()?;
        let pool = reach.pool(config.connections, WAIT)?;
        let session = pool.get().await?;
        let versions = metalake_pg::check_versions(&session, &config.schema).await?;
        let commit_time = metalake_pg::requirements::commit_time_kept(session.client()).await?;
        let warehouse = match config.warehouse {
            Some(w) => Some(w),
            None => metalake_pg::warehouse(&session, &config.schema).await?,
        };
        drop(session);
        Ok(Self {
            inner: Arc::new(Inner {
                pool,
                reach,
                protocol: Protocol::new(&config.schema),
                schema: config.schema.clone(),
                versions,
                warehouse,
                commit_time,
            }),
        })
    }

    pub async fn init(config: CatalogConfig, roles: Option<&Roles>) -> Result<Self> {
        let pool = config.reach()?.pool(1, WAIT)?;
        let mut session = pool.get().await?;
        metalake_pg::init(&mut session, &config.schema, config.warehouse.as_deref(), roles).await?;
        Self::connect(config).await
    }

    pub fn close(&self) {
        self.inner.pool.close();
    }

    pub async fn migrate(config: &CatalogConfig) -> Result<Option<i64>> {
        let pool = config.reach()?.pool(1, WAIT)?;
        let mut session = pool.get().await?;
        Ok(metalake_pg::migrate(&mut session, &config.schema).await?)
    }

    pub fn keeps_commit_time(&self) -> bool {
        self.inner.commit_time
    }

    pub fn versions(&self) -> &Versions {
        &self.inner.versions
    }

    pub fn maintenance(&self) -> crate::Maintenance {
        crate::Maintenance::new(self.clone())
    }

    pub async fn collect_grace(&self) -> Result<Duration> {
        let session = self.session().await?;
        Ok(self.inner.protocol.collect_grace(&session).await?)
    }

    pub async fn set_collect_grace(&self, grace: Duration) -> Result<()> {
        let session = self.session().await?;
        Ok(self.inner.protocol.set_collect_grace(&session, grace).await?)
    }

    pub async fn latest(&self, refs: &[i32]) -> Result<LatestPoints> {
        let tables = self.inner.protocol.tables_latest(&self.session().await?, refs).await?;
        Ok(LatestPoints(
            tables.into_iter().map(|t| ((t.ref_id, t.table_id), t.seq)).collect(),
        ))
    }

    pub async fn table_snapshots(&self, table: &Table) -> Result<Vec<TableSnapshot>> {
        Ok(self
            .inner
            .protocol
            .table_snapshots(&self.session().await?, table.id())
            .await?)
    }

    pub async fn ancestors(
        &self,
        table: &Table,
        heads: &[i64],
        keep: i32,
        max_age_ms: Option<i64>,
    ) -> Result<Vec<TableSnapshot>> {
        let session = self.session().await?;
        let found = self
            .inner
            .protocol
            .ancestors(&session, table.id(), heads, keep, max_age_ms);
        Ok(found.await?)
    }

    pub async fn branch(&self, name: &str) -> Result<Ref> {
        self.find(name, "branch").await
    }

    pub async fn tag(&self, name: &str) -> Result<Ref> {
        self.find(name, "tag").await
    }

    pub async fn refs(&self) -> Result<Vec<Ref>> {
        let rows = self.inner.protocol.refs(&self.session().await?).await?;
        Ok(rows.into_iter().map(|row| self.handle(row)).collect())
    }

    pub async fn namespaces_of_refs(&self) -> Result<Vec<(String, NamespaceRow)>> {
        Ok(self.inner.protocol.namespaces_of_refs(&self.session().await?).await?)
    }

    pub async fn tables_of_refs(&self, ref_ids: &[i32]) -> Result<Vec<(i32, TableName)>> {
        let rows = self
            .inner
            .protocol
            .tables_latest(&self.session().await?, ref_ids)
            .await?;
        Ok(rows
            .into_iter()
            .map(|t| {
                let name = TableName {
                    table_id: t.table_id,
                    namespace: t.namespace,
                    name: t.name,
                };
                (t.ref_id, name)
            })
            .collect())
    }

    pub async fn commit_tables(&self, seqs: &[i64]) -> Result<Vec<(i64, i32, uuid::Uuid)>> {
        let session = self.session().await?;
        Ok(self.inner.protocol.commit_tables(&session, seqs).await?)
    }

    pub async fn tables_with_property(&self, key: &str, value: &str) -> Result<Vec<(i32, uuid::Uuid)>> {
        let session = self.session().await?;
        Ok(self.inner.protocol.tables_with_property(&session, key, value).await?)
    }

    pub async fn describe_refs(&self) -> Result<Vec<RefRow>> {
        Ok(self.inner.protocol.refs(&self.session().await?).await?)
    }

    async fn find(&self, name: &str, kind: &str) -> Result<Ref> {
        self.refs()
            .await?
            .into_iter()
            .find(|r| r.name == name && r.kind == kind)
            .ok_or_else(|| Error::NotFound(format!("{kind} {name}")))
    }

    fn handle(&self, row: RefRow) -> Ref {
        Ref {
            catalog: self.clone(),
            id: row.ref_id,
            name: row.name,
            kind: row.kind,
            at: Point::Latest,
        }
    }

    pub(crate) async fn session(&self) -> Result<PooledSession> {
        Ok(self.inner.pool.get().await?)
    }

    pub(crate) async fn pg_session(&self) -> metalake_pg::Result<PooledSession> {
        self.inner.pool.get().await
    }

    pub(crate) fn protocol(&self) -> &Protocol {
        &self.inner.protocol
    }

    pub(crate) fn pool(&self) -> &Pool {
        &self.inner.pool
    }

    pub(crate) fn schema_name(&self) -> &str {
        &self.inner.schema
    }

    pub(crate) fn own_pool(&self, wait: Duration) -> Result<Pool> {
        self.inner.reach.pool(1, wait)
    }

    pub(crate) async fn stable_point(&self) -> Result<(SystemTime, i64)> {
        let session = self.session().await?;
        let p = self.protocol();
        let point = p.stream_point(&session).await?;
        let mut pause = Duration::from_millis(1);
        while !p.is_stable(&session, point.horizon).await? {
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_millis(50));
        }
        Ok((point.at, point.seq))
    }

    pub fn default_location(&self, namespace: &[&str], name: &str, table_id: uuid::Uuid) -> Result<String> {
        let warehouse = self
            .warehouse()
            .ok_or_else(|| Error::Location(format!("{name} needs a location: the catalog has no warehouse")))?;
        let mut location = warehouse.trim_end_matches('/').to_string();
        for part in namespace.iter().chain([&name]) {
            location = format!("{location}/{part}");
        }
        Ok(format!("{location}-{}", table_id.simple()))
    }

    pub fn warehouse(&self) -> Option<&str> {
        self.inner.warehouse.as_deref()
    }
}

#[derive(Debug, Clone)]
pub struct Ref {
    catalog: Catalog,
    id: i32,
    name: String,
    kind: String,
    at: Point,
}

impl Ref {
    pub fn id(&self) -> i32 {
        self.id
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn kind(&self) -> &str {
        &self.kind
    }

    pub fn transaction(&self) -> crate::Transaction {
        crate::Transaction::new(self.clone())
    }

    pub fn merge(&self) -> crate::Merge {
        crate::Merge::new(self.clone())
    }

    pub async fn definition(&self, table: &Table, at: Option<i64>) -> Result<serde_json::Value> {
        let p = self.catalog.protocol();
        let found = p
            .describe(&self.catalog.session().await?, self.id, table.id(), at)
            .await?;
        found.ok_or_else(|| Error::NotFound(format!("table {} on {}", table.name(), self.name)))
    }

    pub async fn added_files(&self, table: &Table, at: i64) -> Result<Vec<ListedFile>> {
        let p = self.catalog.protocol();
        let session = self.catalog.session().await?;
        let files = p.added_files(&session, self.id(), table.id(), at).await?;
        Ok(files.try_collect().await?)
    }

    pub async fn added_files_of(&self, table: &Table, ats: &[i64]) -> Result<Vec<ListedFile>> {
        let p = self.catalog.protocol();
        let session = self.catalog.session().await?;
        let files = p.added_files_of(&session, self.id(), table.id(), ats).await?;
        Ok(files.try_collect().await?)
    }

    pub async fn files_at_paths(
        &self,
        table: &Table,
        paths: &[String],
        file_ids: &[i64],
    ) -> Result<Vec<(Option<String>, i64)>> {
        let p = self.catalog.protocol();
        let session = self.catalog.session().await?;
        Ok(p.files_at_paths(&session, self.id(), table.id(), paths, file_ids)
            .await?)
    }

    pub async fn commit_of_key(&self, app_id: &str) -> Result<Option<i64>> {
        let p = self.catalog.protocol();
        Ok(p.commit_of_key(&self.catalog.session().await?, self.id(), app_id)
            .await?)
    }

    pub async fn key_version(&self, app_id: &str) -> Result<Option<i64>> {
        let p = self.catalog.protocol();
        Ok(p.key_version(&self.catalog.session().await?, self.id(), app_id).await?)
    }

    pub async fn namespaces(&self) -> Result<Vec<NamespaceRow>> {
        let p = self.catalog.protocol();
        let session = self.catalog.session().await?;
        Ok(match self.at {
            Point::Latest => p.namespaces(&session, &self.name).await?,
            Point::Seq(seq) => p.namespaces_at(&session, self.id, seq).await?,
            Point::Time(time) => p.namespaces_as_of(&session, self.id, time).await?,
        })
    }

    pub async fn history(&self, limit: i64) -> Result<Vec<CommitEntry>> {
        let p = self.catalog.protocol();
        Ok(p.history(&self.catalog.session().await?, &self.name, limit).await?)
    }

    pub async fn snapshots(&self, table: &Table, limit: i64) -> Result<Vec<SnapshotEntry>> {
        let p = self.catalog.protocol();
        let session = self.catalog.session().await?;
        Ok(p.snapshots(&session, &self.name, table.id(), limit).await?)
    }

    pub async fn set_retention(&self, retention: &Retention) -> Result<()> {
        let session = self.catalog.session().await?;
        Ok(self
            .catalog
            .protocol()
            .set_retention(&session, self.id, retention)
            .await?)
    }

    pub(crate) fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub fn at(&self, seq: i64) -> Self {
        Self {
            at: Point::Seq(seq),
            ..self.clone()
        }
    }

    pub fn as_of(&self, time: SystemTime) -> Self {
        Self {
            at: Point::Time(time),
            ..self.clone()
        }
    }

    pub async fn read_point(&self) -> Result<i64> {
        match self.at {
            Point::Seq(seq) => Ok(seq),
            Point::Latest => self.stable().await,
            Point::Time(_) => Err(Error::Invalid(format!(
                "a read of {} as of a time reads each table at its own sequence",
                self.name
            ))),
        }
    }

    async fn stable(&self) -> Result<i64> {
        let session = self.catalog.session().await?;
        let p = self.catalog.protocol();
        let point = p.stable_point(&session).await?;
        let mut pause = Duration::from_millis(1);
        while !p.is_stable(&session, point.horizon).await? {
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_millis(50));
        }
        Ok(point.seq)
    }

    async fn tables_seen(&self) -> Result<Vec<(TableName, i64)>> {
        let session = self.catalog.session().await?;
        let p = self.catalog.protocol();
        Ok(match self.at {
            Point::Time(time) => p
                .tables_as_of(&session, self.id, time)
                .await?
                .into_iter()
                .map(|t| {
                    let name = TableName {
                        table_id: t.table_id,
                        namespace: t.namespace,
                        name: t.name,
                    };
                    (name, t.seq)
                })
                .collect(),
            Point::Seq(seq) => {
                let names = p.tables_at(&session, self.id, Some(seq)).await?;
                names.into_iter().map(|t| (t, seq)).collect()
            }
            Point::Latest => p
                .tables_latest(&session, &[self.id])
                .await?
                .into_iter()
                .map(|t| {
                    let name = TableName {
                        table_id: t.table_id,
                        namespace: t.namespace,
                        name: t.name,
                    };
                    (name, t.seq)
                })
                .collect(),
        })
    }

    pub async fn tables(&self) -> Result<Vec<TableName>> {
        Ok(self.tables_seen().await?.into_iter().map(|(t, _)| t).collect())
    }

    pub async fn table(&self, namespace: &[&str], name: &str) -> Result<Table> {
        let missing = || Error::NotFound(format!("table {}.{name} on {}", namespace.join("."), self.name));
        let p = self.catalog.protocol();
        // one session at a time: holding one while acquiring another can exhaust the pool
        let (session, table_id, seq) = match self.at {
            Point::Time(_) => {
                let seen = self.tables_seen().await?;
                let found = seen
                    .into_iter()
                    .find(|(t, _)| t.namespace == namespace && t.name == name);
                let (table_id, seq) = found.map(|(t, seq)| (t.table_id, seq)).ok_or_else(missing)?;
                (self.catalog.session().await?, table_id, seq)
            }
            Point::Latest | Point::Seq(_) => {
                let at = match self.at {
                    Point::Seq(seq) => Some(seq),
                    _ => None,
                };
                let levels: Vec<String> = namespace.iter().map(|level| level.to_string()).collect();
                let session = self.catalog.session().await?;
                let (table_id, seq) = p
                    .table_named(&session, self.id, &levels, name, at)
                    .await?
                    .ok_or_else(missing)?;
                (session, table_id, seq)
            }
        };
        let definition = p
            .describe(&session, self.id, table_id, Some(seq))
            .await?
            .ok_or_else(|| Error::NotFound(format!("table {table_id} on {}", self.name)))?;
        Table::from_definition(self.id, seq, &definition)
    }

    pub async fn table_with_id(&self, id: Uuid) -> Result<Table> {
        let missing = || Error::NotFound(format!("table {id} on {}", self.name));
        let p = self.catalog.protocol();
        let definition = p
            .describe(&self.catalog.session().await?, self.id, id, None)
            .await?
            .ok_or_else(missing)?;
        let namespace: Vec<&str> = definition["namespace"]
            .as_array()
            .ok_or_else(missing)?
            .iter()
            .filter_map(|level| level.as_str())
            .collect();
        let name = definition["name"].as_str().ok_or_else(missing)?;
        let table = self.table(&namespace, name).await?;
        if table.id() != id {
            return Err(missing());
        }
        Ok(table)
    }

    pub async fn table_at(&self, table: &Table, seq: i64) -> Result<Table> {
        let p = self.catalog.protocol();
        let definition = p
            .describe(&self.catalog.session().await?, self.id, table.id(), Some(seq))
            .await?
            .ok_or_else(|| Error::NotFound(format!("table {} on {} at {seq}", table.name(), self.name)))?;
        Table::from_definition(self.id, seq, &definition)
    }

    pub async fn create_branch(&self, name: &str) -> Result<Ref> {
        self.create(name, "branch").await
    }

    pub async fn create_tag(&self, name: &str) -> Result<Ref> {
        self.create(name, "tag").await
    }

    async fn create(&self, name: &str, kind: &str) -> Result<Ref> {
        let at = match self.at {
            Point::Latest => None,
            Point::Seq(seq) => Some(seq),
            Point::Time(_) => {
                return Err(Error::Invalid(format!(
                    "a ref of {} as of a time has no one sequence to start from: give it one with at",
                    self.name
                )));
            }
        };
        let p = self.catalog.protocol();
        let new = CreateRef {
            name: name.into(),
            parent: self.id,
            kind: kind.into(),
            at,
            author: "metalake".into(),
        };
        let id = p.create_ref(&self.catalog.session().await?, &new).await?;
        Ok(Ref {
            catalog: self.catalog.clone(),
            id,
            name: name.into(),
            kind: kind.into(),
            at: Point::Latest,
        })
    }

    pub async fn delete(self) -> Result<()> {
        let p = self.catalog.protocol();
        Ok(p.delete_ref(&self.catalog.session().await?, self.id).await?)
    }

    pub fn value(&self) -> RefValue {
        RefValue {
            id: self.id,
            name: self.name.clone(),
            kind: self.kind.clone(),
            at: self.at,
        }
    }

    pub fn from_value(catalog: &Catalog, value: RefValue) -> Self {
        Self {
            catalog: catalog.clone(),
            id: value.id,
            name: value.name,
            kind: value.kind,
            at: value.at,
        }
    }

    pub fn is_latest(&self) -> bool {
        matches!(self.at, Point::Latest)
    }

    pub(crate) fn time(&self) -> Option<SystemTime> {
        match self.at {
            Point::Time(time) => Some(time),
            _ => None,
        }
    }

    pub(crate) fn latest(&self) -> Self {
        Self {
            at: Point::Latest,
            ..self.clone()
        }
    }

    pub fn committable(&self) -> Result<()> {
        self.writable()?;
        if !self.catalog.keeps_commit_time() {
            return Err(metalake_pg::requirements::no_commit_time().into());
        }
        Ok(())
    }

    pub fn writable(&self) -> Result<()> {
        if self.kind != "branch" {
            return Err(Error::Invalid(format!(
                "{} is a {}, which no commit writes",
                self.name, self.kind
            )));
        }
        if !matches!(self.at, Point::Latest) {
            return Err(Error::Invalid(format!(
                "{} is read in the past here, and a commit writes its latest state",
                self.name
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefValue {
    id: i32,
    name: String,
    kind: String,
    at: Point,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum Point {
    Latest,
    Seq(i64),
    Time(SystemTime),
}
