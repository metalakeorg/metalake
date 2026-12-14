//! `connect`, `init` and the lake they answer.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use metalake_client::{
    EngineConfig, EngineKind, Error, Lake, MaintainRequest, MergeRequest, PipelineOptions, RefKind, RegisterRequest,
    RegisterSchemaRequest, Retention, Session, Task, duration,
};
use metalake_errors::{CannotMoveToPointWithEngines, MissingRegisterTable, RefNotFound};
use metalake_errors_transport::report::Report;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyTuple};

use crate::engine::PyEngine;
use crate::errors::to_python;
use crate::iceberg::{Following, PyIceberg};
use crate::info::{History, PyDone, PyMerged, PyRef, PyRegistered, PyRegisteredSchema, PyStatus};
use crate::owner::Owner;
use crate::pipeline::PyPipeline;
use crate::result::QueryResult;
use crate::runtime::wait;
use crate::table::PyTable;

/// A length of time: `"30d"`, `"12h"`, `"15m"`, `"45s"`, or a `timedelta`.
#[derive(FromPyObject)]
pub enum Age {
    Text(String),
    Span(Duration),
}

impl Age {
    fn duration(self) -> metalake_client::Result<Duration> {
        match self {
            Age::Text(text) => duration(&text),
            Age::Span(span) => Ok(span),
        }
    }
}

/// A lake, reached, with the session its statements run in.
#[pyclass(name = "Lake", module = "metalake", frozen)]
pub struct PyLake {
    owner: Owner,
    lake: Arc<Lake>,
    session: Arc<Session>,
    /// This `lake` as a session of the lake's Iceberg server, which the engines `lake.iceberg` connects follow.
    following: Arc<Following>,
}

impl PyLake {
    /// Tells the lake's Iceberg server the ref `lake` is on now, once an engine follows it (I6).
    fn tell_iceberg(&self, py: Python<'_>) -> PyResult<()> {
        if !self.following.engaged.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(());
        }
        let (lake, id, name) = (self.lake.clone(), self.following.id.clone(), self.session.current_ref());
        let told = wait(py, async move { lake.iceberg().follow(&id, &name).await })?;
        told.map_err(|e| to_python(py, e))
    }

    /// A new ref, which `information_schema` shows at once.
    fn create_ref(&self, py: Python<'_>, kind: RefKind, name: String, start: Option<String>) -> PyResult<PyRef> {
        let (lake, session) = (self.lake.clone(), self.session.clone());
        let created = wait(py, async move {
            let created = lake.create_ref(kind, &name, start.as_deref()).await?;
            session.refresh().await?;
            Ok::<_, Error>(created)
        })?;
        created.map(PyRef::from).map_err(|e| to_python(py, e))
    }

    fn delete_ref(&self, py: Python<'_>, kind: RefKind, name: String) -> PyResult<()> {
        let (lake, session) = (self.lake.clone(), self.session.clone());
        let deleted = wait(py, async move {
            lake.delete_ref(kind, &name).await?;
            session.refresh().await
        })?;
        deleted.map_err(|e| to_python(py, e))
    }

    fn new(py: Python<'_>, reached: metalake_client::Result<(Lake, Session)>) -> PyResult<Self> {
        let (lake, session) = reached.map_err(|e| to_python(py, e))?;
        // By its directory, or by its schema for a lake its environment names alone: never by its Postgres, which may
        // carry a password.
        let name = lake
            .directory()
            .map_or_else(|| lake.schema().to_owned(), |d| d.display().to_string());
        Ok(Self {
            owner: Owner::here(&name),
            lake: Arc::new(lake),
            session: Arc::new(session),
            following: Arc::new(Following::new()),
        })
    }
}

#[pymethods]
impl PyLake {
    /// Closes the connections of this lake, which with `with` happens by itself. Its tables and results go with it, and
    /// its server stays up: that is the lake's, and `stop` ends it. Closing twice does nothing.
    fn close(&self) {
        if self.owner.close() {
            self.lake.close();
        }
    }

    fn __enter__(slf: pyo3::PyRef<'_, Self>) -> PyResult<pyo3::PyRef<'_, Self>> {
        slf.owner.check(slf.py(), "Lake")?;
        Ok(slf)
    }

    #[pyo3(signature = (*_failure))]
    fn __exit__(&self, _failure: &Bound<'_, PyTuple>) {
        self.close();
    }

    /// Runs statements in order, each committed before the next, and answers the rows of the last. A read waits to be
    /// read, at the point of this call; anything else has happened when this returns.
    /// A `USE BRANCH` or `USE TAG` among them moves `lake`, and the engines `lake.iceberg` connected, as `lake.on` does.
    fn sql(&self, py: Python<'_>, text: String) -> PyResult<QueryResult> {
        self.owner.check(py, "Lake")?;
        let (session, before) = (self.session.clone(), self.session.current_ref());
        let prepared = wait(py, async move { session.run(&text).await })?;
        // Told even when a later statement failed: the session moved all the same.
        if self.session.current_ref() != before {
            self.tell_iceberg(py)?;
        }
        Ok(QueryResult::new(
            prepared.map_err(|e| to_python(py, e))?,
            self.owner.clone(),
        ))
    }

    /// The lake's Iceberg face: when Iceberg clients find each table's metadata written.
    #[getter]
    fn iceberg(&self, py: Python<'_>) -> PyResult<PyIceberg> {
        self.owner.check(py, "Lake")?;
        Ok(PyIceberg::new(
            self.owner.clone(),
            self.lake.clone(),
            self.session.clone(),
            self.following.clone(),
        ))
    }

    /// A table by the name a statement would use: `t`, `schema.t` or `catalog.schema.t`, on the ref `lake` is on (I7).
    fn table(&self, py: Python<'_>, name: &str) -> PyResult<PyTable> {
        self.owner.check(py, "Lake")?;
        PyTable::open(py, self.owner.clone(), self.lake.clone(), self.session.clone(), name)
    }

    /// Takes a new picture of what `information_schema` shows, for what others changed. A table or a ref named in a
    /// statement is found without it.
    fn refresh(&self, py: Python<'_>) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        let session = self.session.clone();
        wait(py, async move { session.refresh().await })?.map_err(|e| to_python(py, e))
    }

    /// What the lake is. Printed, it reads as `metalake status` does.
    fn status(&self, py: Python<'_>) -> PyResult<PyStatus> {
        self.owner.check(py, "Lake")?;
        let lake = self.lake.clone();
        let status = wait(py, async move { lake.status().await })?;
        status.map(PyStatus::from).map_err(|e| to_python(py, e))
    }

    /// Starts a continuous pipeline: `query` is `INSERT INTO t SELECT … FROM s`, over the lake's names, and Arroyo keeps
    /// it running over each commit of what it reads until it is suspended or dropped. A table it writes must have no
    /// commits, unless `empty_target` empties it first.
    #[pyo3(signature = (name, query, *, parallelism=1, empty_target=false))]
    fn create_pipeline(
        &self,
        py: Python<'_>,
        name: String,
        query: String,
        parallelism: u32,
        empty_target: bool,
    ) -> PyResult<PyPipeline> {
        self.owner.check(py, "Lake")?;
        let lake = self.lake.clone();
        let options = PipelineOptions {
            parallelism,
            empty_target,
        };
        // On the ref `lake` is on, as a statement of it would be (I7).
        let on = self.session.current_ref();
        let created = wait(
            py,
            async move { lake.create_pipeline(&name, &query, options, &on).await },
        )?;
        let created = created.map_err(|e| to_python(py, e))?;
        Ok(PyPipeline::new(self.owner.clone(), self.lake.clone(), created))
    }

    /// A pipeline, as it is now.
    fn pipeline(&self, py: Python<'_>, name: String) -> PyResult<PyPipeline> {
        self.owner.check(py, "Lake")?;
        let lake = self.lake.clone();
        let found = wait(py, async move { lake.pipeline(&name).await })?;
        let found = found.map_err(|e| to_python(py, e))?;
        Ok(PyPipeline::new(self.owner.clone(), self.lake.clone(), found))
    }

    /// Names an engine elsewhere in the lake's `metalake.toml`, as a Trino that reaches the lake through its Iceberg
    /// REST server, or a Spark Connect server (`type="spark"`, `url="sc://host:15002"`), or Flink's SQL Gateway (`type="flink"`,
    /// `url="http://host:8083"`, `mode="batch"`). It reaches nothing: neither the engine nor the lake's server need run. A secret is never written:
    /// `token_env` or `password_env` names the variable that holds it.
    #[pyo3(signature = (name, *, url, user=None, token_env=None, password_env=None, catalog=None, r#type="trino", lake_url=None, mode=None, replace=false))]
    #[allow(clippy::too_many_arguments)]
    fn add_engine(
        &self,
        py: Python<'_>,
        name: String,
        url: String,
        user: Option<String>,
        token_env: Option<String>,
        password_env: Option<String>,
        catalog: Option<String>,
        r#type: &str,
        lake_url: Option<String>,
        mode: Option<String>,
        replace: bool,
    ) -> PyResult<PyEngine> {
        self.owner.check(py, "Lake")?;
        let added = (|| {
            let config = EngineConfig {
                kind: EngineKind::parse(r#type)?,
                url,
                user,
                token_env,
                password_env,
                catalog,
                lake_url,
                mode: mode.as_deref().map(metalake_client::RuntimeMode::parse).transpose()?,
            };
            self.lake.add_engine(&name, &config, replace)?;
            Ok::<_, Error>(config)
        })();
        let config = added.map_err(|e| to_python(py, e))?;
        Ok(PyEngine::new(self.owner.clone(), self.lake.clone(), name, config))
    }

    /// An engine the lake's file names.
    fn engine(&self, py: Python<'_>, name: String) -> PyResult<PyEngine> {
        self.owner.check(py, "Lake")?;
        let config = self.lake.engine_config(&name).map_err(|e| to_python(py, e))?;
        Ok(PyEngine::new(self.owner.clone(), self.lake.clone(), name, config))
    }

    /// The engines the lake's file names, by name.
    fn engines(&self, py: Python<'_>) -> PyResult<Vec<PyEngine>> {
        self.owner.check(py, "Lake")?;
        let engines = self.lake.engines().map_err(|e| to_python(py, e))?;
        Ok(engines
            .into_iter()
            .map(|(name, config)| PyEngine::new(self.owner.clone(), self.lake.clone(), name, config))
            .collect())
    }

    /// Forgets an engine the lake's file names. The engine itself is not touched.
    fn remove_engine(&self, py: Python<'_>, name: String) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        self.lake.remove_engine(&name).map_err(|e| to_python(py, e))
    }

    /// Names a credential of remote paths in the lake's `metalake.toml`, which `CREATE REMOTE PATH … CREDENTIAL` names:
    /// `options` as they are, `options_env` as the variables of the environment that hold them, never a secret.
    #[pyo3(signature = (name, *, options=None, options_env=None))]
    fn add_credential(
        &self,
        py: Python<'_>,
        name: String,
        options: Option<std::collections::BTreeMap<String, String>>,
        options_env: Option<std::collections::BTreeMap<String, String>>,
    ) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        let mut credential = metalake_client::Credential::new();
        for (key, value) in options.unwrap_or_default() {
            credential.insert(key, metalake_client::CredentialValue::Given(value));
        }
        for (key, env) in options_env.unwrap_or_default() {
            credential.insert(key, metalake_client::CredentialValue::Env { env });
        }
        self.lake
            .add_credential(&name, &credential)
            .map_err(|e| to_python(py, e))
    }

    /// The credentials of remote paths the lake's file names: each one's options, a variable as `$VARIABLE`.
    fn credentials(
        &self,
        py: Python<'_>,
    ) -> PyResult<std::collections::BTreeMap<String, std::collections::BTreeMap<String, String>>> {
        self.owner.check(py, "Lake")?;
        let credentials = self.lake.credentials().map_err(|e| to_python(py, e))?;
        Ok(credentials
            .into_iter()
            .map(|(name, options)| {
                let said = options
                    .into_iter()
                    .map(|(key, value)| match value {
                        metalake_client::CredentialValue::Given(v) => (key, v),
                        metalake_client::CredentialValue::Env { env } => (key, format!("${env}")),
                    })
                    .collect();
                (name, said)
            })
            .collect())
    }

    /// Forgets a credential the lake's file names.
    fn remove_credential(&self, py: Python<'_>, name: String) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        self.lake.remove_credential(&name).map_err(|e| to_python(py, e))
    }

    /// Every pipeline of the lake, by name.
    fn pipelines(&self, py: Python<'_>) -> PyResult<Vec<PyPipeline>> {
        self.owner.check(py, "Lake")?;
        let lake = self.lake.clone();
        let found = wait(py, async move { lake.pipelines().await })?;
        let found = found.map_err(|e| to_python(py, e))?;
        Ok(found
            .into_iter()
            .map(|p| PyPipeline::new(self.owner.clone(), self.lake.clone(), p))
            .collect())
    }

    /// Names that say no ref read and write on `ref` from now: `default.t` is `ref.default.t`, as it is
    /// `main.default.t` until this is called; a name that says its ref keeps it. On a tag, reads see the lake as it was
    /// when tagged, and writes are refused. At a point, `main@1234` (a commit sequence) or `main@2026-11-04T10:00:00Z`
    /// (a time), every table reads as of that point and writes are refused, as after `USE BRANCH main AS OF 1234`. A ref
    /// that does not exist, or a point that is neither, is refused, and nothing changes. The engines `lake.iceberg`
    /// connected follow it too, from their next statement (I6); they follow a ref, so a point is refused while they do.
    #[pyo3(name = "on")]
    fn on_ref(&self, py: Python<'_>, r#ref: String) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        let (lake, name) = (self.lake.clone(), r#ref.clone());
        // A ref's own name, `@` included, comes first, as in `find_ref`; then a ref and a point.
        let at_point = wait(py, async move {
            if lake.has_ref(&name).await? {
                return Ok::<_, Error>(Some(false));
            }
            let Some((on, _)) = metalake_client::split_point(&name) else {
                return Ok(None);
            };
            if !lake.has_ref(on).await? {
                return Ok(None);
            }
            // The ref is there: what is left to refuse is the point.
            match lake.find_ref(&name).await {
                Ok(_) => Ok(Some(true)),
                Err(e) => Err(e),
            }
        })?
        .map_err(|e| to_python(py, e))?;
        let Some(at_point) = at_point else {
            return Err(to_python(py, Error::new(RefNotFound::new(r#ref).session())));
        };
        if at_point && self.following.engaged.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(to_python(py, Error::new(CannotMoveToPointWithEngines::new(r#ref))));
        }
        if at_point {
            let (session, on) = (self.session.clone(), r#ref.clone());
            wait(py, async move { session.picture_point(&on).await })?;
        }
        self.session.on_ref(&r#ref);
        self.tell_iceberg(py)
    }

    /// The ref names that say none read and write on.
    #[getter]
    #[pyo3(name = "ref")]
    fn current_ref(&self) -> String {
        self.session.current_ref()
    }

    /// Every branch and tag.
    fn refs(&self, py: Python<'_>) -> PyResult<Vec<PyRef>> {
        self.owner.check(py, "Lake")?;
        let lake = self.lake.clone();
        let refs = wait(py, async move { lake.refs(None).await })?.map_err(|e| to_python(py, e))?;
        Ok(refs.into_iter().map(PyRef::from).collect())
    }

    /// A new branch, from `main` or from `start`: a ref, or `ref@sequence`. It copies nothing.
    #[pyo3(signature = (name, start=None))]
    fn branch(&self, py: Python<'_>, name: String, start: Option<String>) -> PyResult<PyRef> {
        self.owner.check(py, "Lake")?;
        self.create_ref(py, RefKind::Branch, name, start)
    }

    /// A new tag, a state that does not change, from `main` or from `start`: a ref, or `ref@sequence`.
    #[pyo3(signature = (name, start=None))]
    fn tag(&self, py: Python<'_>, name: String, start: Option<String>) -> PyResult<PyRef> {
        self.owner.check(py, "Lake")?;
        self.create_ref(py, RefKind::Tag, name, start)
    }

    /// Deletes a branch. Its name is never used again.
    fn delete_branch(&self, py: Python<'_>, name: String) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        self.delete_ref(py, RefKind::Branch, name)
    }

    /// Deletes a tag. Its name is never used again.
    fn delete_tag(&self, py: Python<'_>, name: String) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        self.delete_ref(py, RefKind::Tag, name)
    }

    /// Says what a ref keeps, which `maintain` then acts on: what was committed within `max_age`, at least its latest
    /// `min_snapshots`, and everything from the sequence `min_seq` on. It replaces all the ref said before, so what is
    /// left out stops being kept. With no policy, a ref keeps everything.
    #[pyo3(signature = (on, *, max_age=None, min_snapshots=None, min_seq=None))]
    fn retain(
        &self,
        py: Python<'_>,
        on: String,
        max_age: Option<Age>,
        min_snapshots: Option<i32>,
        min_seq: Option<i64>,
    ) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        let max_age = max_age.map(Age::duration).transpose().map_err(|e| to_python(py, e))?;
        let retention = Retention {
            min_seq,
            max_age,
            min_snapshots,
        };
        let lake = self.lake.clone();
        wait(py, async move { lake.retain(&on, &retention).await })?.map_err(|e| to_python(py, e))
    }

    /// Says how long an expired object waits before it is deleted, for the whole lake. Reads should end within it.
    fn grace(&self, py: Python<'_>, age: Age) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        let age = age.duration().map_err(|e| to_python(py, e))?;
        let lake = self.lake.clone();
        wait(py, async move { lake.set_grace(age).await })?.map_err(|e| to_python(py, e))
    }

    /// The version a writer's idempotency key reached on a ref, or None: where that writer goes on from.
    #[pyo3(signature = (app_id, on="main"))]
    fn key_version(&self, py: Python<'_>, app_id: String, on: &str) -> PyResult<Option<i64>> {
        self.owner.check(py, "Lake")?;
        let (lake, on) = (self.lake.clone(), on.to_string());
        wait(py, async move { lake.key_version(&on, &app_id).await })?.map_err(|e| to_python(py, e))
    }

    /// Runs the core's tasks once, for whatever schedules it, and answers what was done. Every task is safe to repeat and
    /// to run beside commits. In order, they are `times`, `flush`, `compact`, `expire`, `sweep` and `orphans`; `task` runs
    /// one, and `on`, a branch, and `table`, `namespace.table`, narrow a `flush` or a `compact`. `strays`, asked for by
    /// table, is not among them: it lists the table's location, for what an Iceberg client left, for `orphans` to take. If
    /// a task fails, the exception's `done` says what had been done, and running it again goes on from there.
    #[pyo3(signature = (task=None, *, on=None, table=None))]
    fn maintain(
        &self,
        py: Python<'_>,
        task: Option<String>,
        on: Option<String>,
        table: Option<String>,
    ) -> PyResult<Vec<PyDone>> {
        self.owner.check(py, "Lake")?;
        let task = task.as_deref().map(Task::parse).transpose();
        let request = MaintainRequest {
            task: task.map_err(|e| to_python(py, e))?,
            on,
            table,
        };
        let lake = self.lake.clone();
        let run = wait(py, async move { lake.maintain(&request).await })?.map_err(|e| to_python(py, e))?;
        let done: Vec<PyDone> = run.done.into_iter().map(PyDone::from).collect();
        match run.failed {
            None => Ok(done),
            Some(failed) => {
                let raised = to_python(py, failed);
                raised.value(py).setattr("done", done)?;
                Err(raised)
            }
        }
    }

    /// Merges a branch into its parent, every table or those of `tables`, as `namespace.table`. With `check`, says what
    /// that would do and changes nothing. What cannot merge is a `ConflictError`, and leaves both as they were. `split`
    /// allows a selection of tables that one of the branch's commits crossed, by splitting that commit.
    #[pyo3(signature = (branch, *, check=false, tables=None, split=false, message=None, author=None))]
    #[allow(clippy::too_many_arguments, reason = "each is a keyword of Python")]
    fn merge(
        &self,
        py: Python<'_>,
        branch: String,
        check: bool,
        tables: Option<Vec<String>>,
        split: bool,
        message: Option<String>,
        author: Option<String>,
    ) -> PyResult<PyMerged> {
        self.owner.check(py, "Lake")?;
        let request = MergeRequest {
            branch,
            tables: tables.unwrap_or_default(),
            split,
            message,
            author,
            check,
        };
        let (lake, session) = (self.lake.clone(), self.session.clone());
        let merged = wait(py, async move {
            let merged = lake.merge(&request).await?;
            // A table new to the parent shows in `information_schema` at once.
            session.refresh().await?;
            Ok::<_, Error>(merged)
        })?;
        merged.map(PyMerged::from).map_err(|e| to_python(py, e))
    }

    /// Makes each prefix right under `source` a table of `schema`, named as its prefix is: a Hive database's directory,
    /// `/user/hive/warehouse/sales.db`, becomes a schema with its tables, no byte copied. Each table is registered as
    /// `register` does, in commits of its own: one refused or failing leaves the others registered, and the answer says
    /// why. Run again, it registers the tables new under the prefix and adds what is new to each.
    #[pyo3(signature = (source, schema, *, adopt=false, check=false, on=None))]
    fn register_schema(
        &self,
        py: Python<'_>,
        source: String,
        schema: String,
        adopt: bool,
        check: bool,
        on: Option<String>,
    ) -> PyResult<PyRegisteredSchema> {
        self.owner.check(py, "Lake")?;
        let request = RegisterSchemaRequest {
            source,
            schema,
            adopt,
            check,
            on,
        };
        let (lake, session) = (self.lake.clone(), self.session.clone());
        let report = wait(py, async move {
            let report = lake.register_schema(&request).await?;
            // Tables new to the lake show in `information_schema` at once.
            session.refresh().await?;
            Ok::<_, Error>(report)
        })?;
        report.map(PyRegisteredSchema::from).map_err(|e| to_python(py, e))
    }

    /// Makes the Parquet files under `source` the files of `table`, where they are, with no byte copied: a Hive table's
    /// directory, say. `source` is a path in the lake's store, `/user/hive/warehouse/sales`, or a URL of it; left out,
    /// a table registered before registers again from where it was, `lake.register(table="sales")`. `partition` names
    /// the directories' keys that are partition columns, in their order, with their types, `{"dt": "date"}`; left out,
    /// a new table's are found in its `k=v` directories and an existing table's are its own. `adopt` has the table own
    /// the source, so that upkeep may delete what it no longer reads there; `location` is where it writes what is new.
    /// A run again adds only what is new. A refused file, as a check, commits nothing: the answer says what and why.
    #[pyo3(signature = (source=None, table=None, *, partition=None, adopt=false, location=None, check=false, on=None))]
    #[allow(clippy::too_many_arguments, reason = "each is a keyword of Python")]
    fn register(
        &self,
        py: Python<'_>,
        source: Option<String>,
        table: Option<String>,
        partition: Option<Bound<'_, PyDict>>,
        adopt: bool,
        location: Option<String>,
        check: bool,
        on: Option<String>,
    ) -> PyResult<PyRegistered> {
        self.owner.check(py, "Lake")?;
        let table = table.ok_or_else(|| {
            let mut missing = MissingRegisterTable::new();
            missing.r#ref = on.clone().map(Into::into);
            pyo3::PyErr::from(Report::new(missing))
        })?;
        let partition = partition
            .map(|p| {
                p.iter()
                    .map(|(k, v)| Ok((k.extract()?, v.extract()?)))
                    .collect::<PyResult<Vec<_>>>()
            })
            .transpose()?
            .unwrap_or_default();
        let request = RegisterRequest {
            source,
            table,
            partition,
            adopt,
            location,
            check,
            on,
        };
        let (lake, session) = (self.lake.clone(), self.session.clone());
        let report = wait(py, async move {
            let report = lake.register(&request).await?;
            // A table new to the lake shows in `information_schema` at once.
            session.refresh().await?;
            Ok::<_, Error>(report)
        })?;
        report.map(PyRegistered::from).map_err(|e| to_python(py, e))
    }

    /// The commits of a ref, the latest first, or, with `table`, `namespace.table`, the snapshots of that table. The
    /// ref is the one `lake.on` said, `main` until it says another, unless `on` names one.
    #[pyo3(signature = (on=None, *, limit=20, table=None))]
    fn log(&self, py: Python<'_>, on: Option<String>, limit: i64, table: Option<String>) -> PyResult<History> {
        self.owner.check(py, "Lake")?;
        let on = on.unwrap_or_else(|| self.session.current_ref());
        let lake = self.lake.clone();
        let history = wait(py, async move {
            Ok(match table {
                Some(table) => {
                    let snapshots = lake.snapshots(&on, &table, limit).await?;
                    History::Snapshots(snapshots.into_iter().map(Into::into).collect())
                }
                None => History::Commits(lake.commits(&on, limit).await?.into_iter().map(Into::into).collect()),
            })
        })?;
        history.map_err(|e: Error| to_python(py, e))
    }

    fn __repr__(&self) -> String {
        let on = self.session.current_ref();
        match (self.lake.postgres(), self.lake.local()) {
            (Some(postgres), _) => format!("Lake(postgres={postgres:?}, ref={on:?})"),
            (None, Some(local)) => format!("Lake(local={:?}, ref={on:?})", local.display().to_string()),
            (None, None) => format!("Lake(ref={on:?})"),
        }
    }
}

fn text(path: Option<PathBuf>) -> Option<String> {
    path.map(|p| p.to_string_lossy().into_owned())
}

/// Reaches a lake: a directory, a Postgres, or, naming none, what `metalake` would find from here.
#[pyfunction]
#[pyo3(signature = (lake=None, *, schema=None))]
pub fn connect(py: Python<'_>, lake: Option<PathBuf>, schema: Option<String>) -> PyResult<PyLake> {
    let target = text(lake);
    let reached = wait(py, async move {
        let lake = Lake::connect(target.as_deref(), schema.as_deref()).await?;
        let session = Session::new(&lake).await?;
        Ok((lake, session))
    })?;
    PyLake::new(py, reached)
}

/// Brings a lake's catalog to this package's protocol, once per upgrade, by whoever administers the lake, and reaches it.
/// `connect` refuses a catalog that needs it, and nothing does it alone: it holds every ref while it runs.
#[pyfunction]
#[pyo3(signature = (lake=None, *, schema=None))]
pub fn migrate(py: Python<'_>, lake: Option<PathBuf>, schema: Option<String>) -> PyResult<PyLake> {
    let target = text(lake);
    let reached = wait(py, async move {
        let (lake, _) = Lake::migrate_named(target.as_deref(), schema.as_deref()).await?;
        let session = Session::new(&lake).await?;
        Ok((lake, session))
    })?;
    PyLake::new(py, reached)
}

/// Stops a lake's own Postgres, which otherwise stays up, and answers its directory. A `Lake` open on it stops working;
/// `connect` brings the server up again.
#[pyfunction]
#[pyo3(signature = (lake=None))]
pub fn stop(py: Python<'_>, lake: Option<PathBuf>) -> PyResult<PathBuf> {
    let target = text(lake);
    let stopped = wait(py, async move { Lake::stop_named(target.as_deref()) })?;
    stopped.map_err(|e| to_python(py, e))
}

/// Makes a lake: in a directory, with a Postgres of its own and `metalake.toml` beside it, or on a Postgres that exists.
#[pyfunction]
#[pyo3(signature = (catalog, warehouse=None, *, schema=None, auth=None))]
pub fn init(
    py: Python<'_>,
    catalog: PathBuf,
    warehouse: Option<PathBuf>,
    schema: Option<String>,
    auth: Option<String>,
) -> PyResult<PyLake> {
    let catalog = catalog.to_string_lossy().into_owned();
    let warehouse = text(warehouse);
    let made = wait(py, async move {
        let auth = metalake_client::Auth::parse(auth.as_deref().unwrap_or("password"))?;
        let lake = Lake::init_with(&catalog, warehouse.as_deref(), schema.as_deref(), auth).await?;
        let session = Session::new(&lake).await?;
        Ok((lake, session))
    })?;
    PyLake::new(py, made)
}
