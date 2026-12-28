use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use futures_util::TryStreamExt;
use metalake_errors::{
    AmbiguousTimePoint, InternalErrorLake, InvalidRefStart, MissingTableLocation, RefNotFound, RefReadOnly,
    TableNotFound,
};
use metalake_pg::records::{CommitEntry, ListedFile, NamespaceRow, RefRow, SnapshotEntry, TableName, TableSnapshot};
use metalake_pg::{CreateRef, Credential, Pool, PooledSession, Protocol, Retention, Roles, Session, Versions, Window};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::credential::Auth;
use crate::error::{Error, Result};
use crate::recovery::repeat;
use crate::table::Table;

#[derive(Debug, Clone)]
pub struct CatalogConfig {
    pub postgres: String,
    pub schema: String,
    pub connections: usize,
    pub warehouse: Option<String>,
    pub auth: Auth,
    pub recovery: Duration,
}

const RECOVERY: Duration = Duration::from_secs(180);

impl CatalogConfig {
    pub fn new(postgres: impl Into<String>, schema: impl Into<String>) -> Self {
        Self {
            postgres: postgres.into(),
            schema: schema.into(),
            connections: 8,
            warehouse: None,
            auth: Auth::Password,
            recovery: RECOVERY,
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

    pub fn recovery(mut self, recovery: Duration) -> Self {
        self.recovery = recovery;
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
        Pool::connecting(&self.postgres, size, wait, self.credential.clone())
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
    recovery: Duration,
    protocol: Protocol,
    schema: String,
    versions: Versions,
    warehouse: Option<String>,
    untimed: Option<String>,
    marks: crate::watch::Shared,
}

impl Catalog {
    pub async fn connect(config: CatalogConfig) -> Result<Self> {
        let reach = config.reach()?;
        let pool = reach.pool(config.connections, WAIT)?;
        let session = pool.get().await?;
        let versions = metalake_pg::check_versions(&session, &config.schema).await?;
        let untimed = match metalake_pg::requirements::commit_time_kept(session.client()).await? {
            true => None,
            false => Some(metalake_pg::requirements::server(session.client()).await?),
        };
        let warehouse = match config.warehouse {
            Some(w) => Some(w),
            None => metalake_pg::warehouse(&session, &config.schema).await?,
        };
        drop(session);
        Ok(Self {
            inner: Arc::new(Inner {
                pool,
                reach,
                recovery: config.recovery,
                protocol: Protocol::new(&config.schema),
                schema: config.schema.clone(),
                versions,
                warehouse,
                untimed,
                marks: crate::watch::Shared::default(),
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
        metalake_pg::migrate(&mut session, &config.schema).await
    }

    pub fn keeps_commit_time(&self) -> bool {
        self.inner.untimed.is_none()
    }

    pub fn versions(&self) -> &Versions {
        &self.inner.versions
    }

    pub fn maintenance(&self) -> crate::Maintenance {
        crate::Maintenance::new(self.clone())
    }

    pub async fn collect_grace(&self) -> Result<Duration> {
        repeat!(self, session => self.inner.protocol.collect_grace(&session).await)
    }

    pub async fn set_collect_grace(&self, grace: Duration) -> Result<()> {
        let session = self.session().await?;
        self.inner.protocol.set_collect_grace(&session, grace).await
    }

    pub async fn latest(&self, refs: &[i32]) -> Result<LatestPoints> {
        let tables = repeat!(self, session => self.inner.protocol.tables_latest(&session, refs).await)?;
        Ok(LatestPoints(
            tables.into_iter().map(|t| ((t.ref_id, t.table_id), t.seq)).collect(),
        ))
    }

    pub async fn table_snapshots(&self, table: &Table) -> Result<Vec<TableSnapshot>> {
        repeat!(self, session => self.inner.protocol.table_snapshots(&session, table.id()).await)
    }

    pub async fn ancestors(
        &self,
        table: &Table,
        heads: &[i64],
        keep: i32,
        max_age_ms: Option<i64>,
    ) -> Result<Vec<TableSnapshot>> {
        repeat!(self, session => {
            let protocol = &self.inner.protocol;
            protocol.ancestors(&session, table.id(), heads, keep, max_age_ms).await
        })
    }

    pub async fn branch(&self, name: &str) -> Result<Ref> {
        self.find(name, "branch").await
    }

    pub async fn tag(&self, name: &str) -> Result<Ref> {
        self.find(name, "tag").await
    }

    pub async fn refs(&self) -> Result<Vec<Ref>> {
        let rows = self.describe_refs().await?;
        Ok(rows.into_iter().map(|row| self.handle(row)).collect())
    }

    pub async fn namespaces_of_refs(&self) -> Result<Vec<(String, NamespaceRow)>> {
        repeat!(self, session => self.inner.protocol.namespaces_of_refs(&session).await)
    }

    pub async fn tables_of_refs(&self, ref_ids: &[i32]) -> Result<Vec<(i32, TableName)>> {
        let rows = repeat!(self, session => self.inner.protocol.tables_latest(&session, ref_ids).await)?;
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
        repeat!(self, session => self.inner.protocol.commit_tables(&session, seqs).await)
    }

    pub async fn tables_with_property(&self, key: &str, value: &str) -> Result<Vec<(i32, uuid::Uuid)>> {
        repeat!(self, session => self.inner.protocol.tables_with_property(&session, key, value).await)
    }

    pub async fn describe_refs(&self) -> Result<Vec<RefRow>> {
        repeat!(self, session => self.inner.protocol.refs(&session).await)
    }

    pub async fn remote_paths(&self) -> Result<Vec<crate::RemotePath>> {
        let rows = repeat!(self, session => self.inner.protocol.remote_paths(&session).await)?;
        Ok(rows
            .into_iter()
            .map(|r| crate::RemotePath {
                id: r.id,
                name: r.name,
                url: r.url,
                credential: r.credential,
            })
            .collect())
    }

    pub async fn remote(&self, resolver: std::sync::Arc<dyn crate::CredentialResolver>) -> Result<crate::RemotePaths> {
        let remote = crate::RemotePaths::new(resolver);
        remote.set(self.remote_paths().await?);
        Ok(remote)
    }

    pub async fn create_remote_path(&self, name: &str, url: &str, credential: &str) -> Result<crate::RemotePath> {
        let session = self.session().await?;
        let id = self
            .inner
            .protocol
            .create_remote_path(&session, name, url, credential, "metalake")
            .await?;
        Ok(crate::RemotePath {
            id,
            name: name.into(),
            url: url.into(),
            credential: credential.into(),
        })
    }

    pub async fn drop_remote_path(&self, name: &str) -> Result<i64> {
        let session = self.session().await?;
        self.inner.protocol.drop_remote_path(&session, name, "metalake").await
    }

    async fn find(&self, name: &str, kind: &str) -> Result<Ref> {
        self.refs()
            .await?
            .into_iter()
            .find(|r| r.name == name && r.kind == kind)
            .ok_or_else(|| Error::new(RefNotFound::new(name).kind(kind)))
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
        self.session_within(&self.window()).await
    }

    pub(crate) async fn session_within(&self, window: &Window) -> Result<PooledSession> {
        self.inner.pool.get_within(window.left()).await
    }

    pub(crate) fn window(&self) -> Window {
        Window::new(self.inner.recovery)
    }

    pub async fn seed(&self) -> Result<bool> {
        metalake_pg::seed(self.protocol(), &self.session().await?).await
    }

    pub(crate) fn protocol(&self) -> &Protocol {
        &self.inner.protocol
    }

    pub fn schema_name(&self) -> &str {
        &self.inner.schema
    }

    pub(crate) fn shared_marks(&self) -> &crate::watch::Shared {
        &self.inner.marks
    }

    pub(crate) fn own_pool(&self, wait: Duration) -> Result<Pool> {
        self.inner.reach.pool(1, wait)
    }

    pub(crate) async fn stable_point(&self) -> Result<(SystemTime, i64)> {
        repeat!(self, session => {
            let p = self.protocol();
            let point = p.stream_point(&session).await?;
            let mut pause = Duration::from_millis(1);
            while !p.is_stable(&session, point.horizon).await? {
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(Duration::from_millis(50));
            }
            Ok((point.at, point.seq))
        })
    }

    pub fn default_location(&self, namespace: &[&str], name: &str, table_id: uuid::Uuid) -> Result<String> {
        let warehouse = self
            .warehouse()
            .ok_or_else(|| Error::new(MissingTableLocation::new(name).table(table_id.to_string())))?;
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
        let found = repeat!(self.catalog, session => p.describe(&session, self.id, table.id(), at).await)?;
        found.ok_or_else(|| Error::new(TableNotFound::new(table.name()).r#ref(&self.name)))
    }

    pub async fn added_files(&self, table: &Table, at: i64) -> Result<Vec<ListedFile>> {
        let p = self.catalog.protocol();
        repeat!(self.catalog, session => {
            let files = p.added_files(&session, self.id(), table.id(), at).await?;
            files.try_collect().await
        })
    }

    pub async fn added_files_of(&self, table: &Table, ats: &[i64]) -> Result<Vec<ListedFile>> {
        let p = self.catalog.protocol();
        repeat!(self.catalog, session => {
            let files = p.added_files_of(&session, self.id(), table.id(), ats).await?;
            files.try_collect().await
        })
    }

    pub async fn files_at_paths(
        &self,
        table: &Table,
        paths: &[String],
        file_ids: &[i64],
    ) -> Result<Vec<(Option<String>, i64)>> {
        let p = self.catalog.protocol();
        repeat!(self.catalog, session => p.files_at_paths(&session, self.id(), table.id(), paths, file_ids).await)
    }

    pub async fn commit_of_key(&self, app_id: &str) -> Result<Option<i64>> {
        let p = self.catalog.protocol();
        repeat!(self.catalog, session => p.commit_of_key(&session, self.id(), app_id).await)
    }

    pub async fn key_version(&self, app_id: &str) -> Result<Option<i64>> {
        let p = self.catalog.protocol();
        repeat!(self.catalog, session => p.key_version(&session, self.id(), app_id).await)
    }

    pub async fn namespaces(&self) -> Result<Vec<NamespaceRow>> {
        let p = self.catalog.protocol();
        repeat!(self.catalog, session => match self.at {
            Point::Latest => p.namespaces(&session, &self.name).await,
            Point::Seq(seq) => p.namespaces_at(&session, self.id, seq).await,
            Point::Time(time) => p.namespaces_as_of(&session, self.id, time).await,
        })
    }

    pub async fn history(&self, limit: i64) -> Result<Vec<CommitEntry>> {
        let p = self.catalog.protocol();
        repeat!(self.catalog, session => p.history(&session, &self.name, limit).await)
    }

    pub async fn snapshots(&self, table: &Table, limit: i64) -> Result<Vec<SnapshotEntry>> {
        let p = self.catalog.protocol();
        repeat!(self.catalog, session => p.snapshots(&session, &self.name, table.id(), limit).await)
    }

    pub async fn set_retention(&self, retention: &Retention) -> Result<()> {
        let session = self.catalog.session().await?;
        self.catalog
            .protocol()
            .set_retention(&session, self.id, retention)
            .await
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
            Point::Time(_) => Err(Error::new(AmbiguousTimePoint::new(self.name.to_string()))),
        }
    }

    async fn stable(&self) -> Result<i64> {
        repeat!(self.catalog, session => {
            let p = self.catalog.protocol();
            let point = p.stable_point(&session).await?;
            let mut pause = Duration::from_millis(1);
            while !p.is_stable(&session, point.horizon).await? {
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(Duration::from_millis(50));
            }
            Ok(point.seq)
        })
    }

    async fn tables_seen(&self) -> Result<Vec<(TableName, i64)>> {
        let p = self.catalog.protocol();
        repeat!(self.catalog, session => Ok(match self.at {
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
        }))
    }

    pub async fn tables(&self) -> Result<Vec<TableName>> {
        Ok(self.tables_seen().await?.into_iter().map(|(t, _)| t).collect())
    }

    pub async fn table(&self, namespace: &[&str], name: &str) -> Result<Table> {
        let missing = || Error::new(TableNotFound::new(format!("{}.{name}", namespace.join("."))).r#ref(&self.name));
        let p = self.catalog.protocol();
        let seen = match self.at {
            Point::Time(_) => {
                let seen = self.tables_seen().await?;
                let found = seen
                    .into_iter()
                    .find(|(t, _)| t.namespace == namespace && t.name == name);
                Some(found.map(|(t, seq)| (t.table_id, seq)).ok_or_else(missing)?)
            }
            Point::Latest | Point::Seq(_) => None,
        };
        let at = match self.at {
            Point::Seq(seq) => Some(seq),
            _ => None,
        };
        let levels: Vec<String> = namespace.iter().map(|level| level.to_string()).collect();
        repeat!(self.catalog, session => {
            let (table_id, seq) = match seen {
                Some(seen) => seen,
                None => p
                    .table_named(&session, self.id, &levels, name, at)
                    .await?
                    .ok_or_else(missing)?,
            };
            let definition = p
                .describe(&session, self.id, table_id, Some(seq))
                .await?
                .ok_or_else(|| Error::new(InternalErrorLake::table_definition_not_found()))?;
            Table::from_definition(self.id, seq, &definition)
        })
    }

    pub async fn table_with_id(&self, id: Uuid) -> Result<Table> {
        let missing = || Error::new(TableNotFound::new(id.to_string()).r#ref(&self.name));
        let p = self.catalog.protocol();
        let definition =
            repeat!(self.catalog, session => p.describe(&session, self.id, id, None).await)?.ok_or_else(missing)?;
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
        let definition = repeat!(self.catalog, session => p.describe(&session, self.id, table.id(), Some(seq)).await)?
            .ok_or_else(|| {
                Error::new(
                    TableNotFound::new(table.name())
                        .r#ref(self.name.to_string())
                        .seq(seq)
                        .at_sequence(),
                )
            })?;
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
                return Err(Error::new(InvalidRefStart::new(self.name.to_string())));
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
        p.delete_ref(&self.catalog.session().await?, self.id).await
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
        if let Some(postgres) = &self.catalog.inner.untimed {
            return Err(metalake_pg::requirements::no_commit_time(postgres));
        }
        Ok(())
    }

    pub fn writable(&self) -> Result<()> {
        if self.kind != "branch" {
            return Err(Error::new(
                RefReadOnly::new(self.name.to_string())
                    .kind(self.kind.to_string())
                    .tag(),
            ));
        }
        if !matches!(self.at, Point::Latest) {
            return Err(Error::new(RefReadOnly::new(self.name.to_string()).past_point()));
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
