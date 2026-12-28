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

/// A connection to a lake, with its session.
#[pyclass(name = "Lake", module = "metalake", frozen)]
pub struct PyLake {
    owner: Owner,
    lake: Arc<Lake>,
    session: Arc<Session>,
    /// Session of the Iceberg REST server. The engines connected with `lake.iceberg` use its current branch or tag.
    following: Arc<Following>,
}

impl PyLake {
    fn tell_iceberg(&self, py: Python<'_>) -> PyResult<()> {
        if !self.following.engaged.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(());
        }
        let (lake, id, name) = (self.lake.clone(), self.following.id.clone(), self.session.current_ref());
        let told = wait(py, async move { lake.iceberg().follow(&id, &name).await })?;
        told.map_err(|e| to_python(py, e))
    }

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
    /// Closes the connection. Its tables, results and writers can no longer be used.
    ///
    /// `Lake` is a context manager, and a `with` block closes the connection. A second call is a no-op. The PostgreSQL
    /// server of a local lake keeps running. To stop it, call `metalake.stop`.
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

    /// Runs one or more SQL statements in the session, and returns the result of the last one.
    ///
    /// Each statement is committed before the next one runs. Queries are lazy, and run when the result is read, on the
    /// snapshot of the lake at the time of the call. The other statements run before the call returns. `USE BRANCH` and
    /// `USE TAG` change the current branch or tag of the session, as `lake.on` does.
    fn sql(&self, py: Python<'_>, text: String) -> PyResult<QueryResult> {
        self.owner.check(py, "Lake")?;
        let (session, before) = (self.session.clone(), self.session.current_ref());
        let prepared = wait(py, async move { session.run(&text).await })?;
        if self.session.current_ref() != before {
            self.tell_iceberg(py)?;
        }
        Ok(QueryResult::new(
            prepared.map_err(|e| to_python(py, e))?,
            self.owner.clone(),
        ))
    }

    /// Connects external engines, and sets the generation mode of the Iceberg metadata.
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

    /// Returns a table by its name, `table`, `schema.table` or `catalog.schema.table`, on the current branch or tag.
    fn table(&self, py: Python<'_>, name: &str) -> PyResult<PyTable> {
        self.owner.check(py, "Lake")?;
        PyTable::open(py, self.owner.clone(), self.lake.clone(), self.session.clone(), name)
    }

    /// Refreshes the metadata cache of `information_schema`, which does not contain the changes of other connections.
    /// Queries find new tables and branches without a refresh.
    fn refresh(&self, py: Python<'_>) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        let session = self.session.clone();
        wait(py, async move { session.refresh().await })?.map_err(|e| to_python(py, e))
    }

    /// Returns the status of the lake. `print` shows the output of `metalake status`.
    fn status(&self, py: Python<'_>) -> PyResult<PyStatus> {
        self.owner.check(py, "Lake")?;
        let lake = self.lake.clone();
        let status = wait(py, async move { lake.status().await })?;
        status.map(PyStatus::from).map_err(|e| to_python(py, e))
    }

    /// Creates and starts a pipeline, and returns it.
    ///
    /// `query` is an `INSERT INTO t SELECT … FROM s` statement. Arroyo runs it over each commit of the source tables,
    /// until the pipeline is suspended or dropped. The target table must be empty, unless `empty_target` is `True`,
    /// which truncates it first.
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
        let on = self.session.current_ref();
        let created = wait(
            py,
            async move { lake.create_pipeline(&name, &query, options, &on).await },
        )?;
        let created = created.map_err(|e| to_python(py, e))?;
        Ok(PyPipeline::new(self.owner.clone(), self.lake.clone(), created))
    }

    /// Returns a pipeline in its current state.
    fn pipeline(&self, py: Python<'_>, name: String) -> PyResult<PyPipeline> {
        self.owner.check(py, "Lake")?;
        let lake = self.lake.clone();
        let found = wait(py, async move { lake.pipeline(&name).await })?;
        let found = found.map_err(|e| to_python(py, e))?;
        Ok(PyPipeline::new(self.owner.clone(), self.lake.clone(), found))
    }

    /// Registers an external engine in `metalake.toml`: a Trino cluster, a Spark Connect server or a Flink SQL Gateway.
    ///
    /// For Spark, use `type="spark"` and a URL such as `sc://host:15002`. For Flink, use `type="flink"`, a URL such as
    /// `http://host:8083`, and `mode="batch"` for queries. The call does not connect to the engine or to the Iceberg
    /// REST server. `token_env` and `password_env` are names of environment variables, and the secret is not stored.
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

    /// Returns an external engine by its name.
    fn engine(&self, py: Python<'_>, name: String) -> PyResult<PyEngine> {
        self.owner.check(py, "Lake")?;
        let config = self.lake.engine_config(&name).map_err(|e| to_python(py, e))?;
        Ok(PyEngine::new(self.owner.clone(), self.lake.clone(), name, config))
    }

    /// Returns the external engines, in alphabetical order.
    fn engines(&self, py: Python<'_>) -> PyResult<Vec<PyEngine>> {
        self.owner.check(py, "Lake")?;
        let engines = self.lake.engines().map_err(|e| to_python(py, e))?;
        Ok(engines
            .into_iter()
            .map(|(name, config)| PyEngine::new(self.owner.clone(), self.lake.clone(), name, config))
            .collect())
    }

    /// Removes the configuration of an external engine from the lake, without changing the cluster.
    fn remove_engine(&self, py: Python<'_>, name: String) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        self.lake.remove_engine(&name).map_err(|e| to_python(py, e))
    }

    /// Adds the credential of a remote path to `metalake.toml`, for `CREATE REMOTE PATH … CREDENTIAL`.
    ///
    /// `options` are stored as plain text. `options_env` contains the names of the environment variables of the
    /// secrets, and their values are not stored.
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

    /// Returns a dictionary with the options of each credential. Environment variables are shown as `$NAME`.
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

    /// Removes a credential.
    fn remove_credential(&self, py: Python<'_>, name: String) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        self.lake.remove_credential(&name).map_err(|e| to_python(py, e))
    }

    /// Returns the pipelines of the lake, in alphabetical order.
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

    /// Switches the session to a branch, a tag or an earlier commit.
    ///
    /// The following statements read from it. On a branch, they also write to it. Tags and earlier commits are
    /// read-only.
    ///
    /// For an earlier commit, use a sequence number, such as `main@1234`, or a timestamp, such as
    /// `main@2026-11-04T10:00:00Z`. If the branch or tag does not exist or the format is not valid, the call fails. The
    /// session keeps its current branch or tag.
    ///
    /// The engines connected with `lake.iceberg` also switch, from their next statement. While they are connected,
    /// `lake.on` fails for an earlier commit.
    #[pyo3(name = "on")]
    fn on_ref(&self, py: Python<'_>, r#ref: String) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        let (lake, name) = (self.lake.clone(), r#ref.clone());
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

    /// Name of the current branch or tag of the session.
    #[getter]
    #[pyo3(name = "ref")]
    fn current_ref(&self) -> String {
        self.session.current_ref()
    }

    /// Returns the branches and tags of the lake.
    fn refs(&self, py: Python<'_>) -> PyResult<Vec<PyRef>> {
        self.owner.check(py, "Lake")?;
        let lake = self.lake.clone();
        let refs = wait(py, async move { lake.refs(None).await })?.map_err(|e| to_python(py, e))?;
        Ok(refs.into_iter().map(PyRef::from).collect())
    }

    /// Creates a zero-copy branch. The starting point `start` is a branch, a tag, or a commit such as `main@1234`. The
    /// default is `main`.
    #[pyo3(signature = (name, start=None))]
    fn branch(&self, py: Python<'_>, name: String, start: Option<String>) -> PyResult<PyRef> {
        self.owner.check(py, "Lake")?;
        self.create_ref(py, RefKind::Branch, name, start)
    }

    /// Creates a tag, a read-only snapshot of the lake. The starting point `start` is a branch, a tag, or a commit such
    /// as `main@1234`. The default is `main`.
    #[pyo3(signature = (name, start=None))]
    fn tag(&self, py: Python<'_>, name: String, start: Option<String>) -> PyResult<PyRef> {
        self.owner.check(py, "Lake")?;
        self.create_ref(py, RefKind::Tag, name, start)
    }

    /// Deletes a branch. The name of a deleted branch cannot be reused.
    fn delete_branch(&self, py: Python<'_>, name: String) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        self.delete_ref(py, RefKind::Branch, name)
    }

    /// Deletes a tag. The name of a deleted tag cannot be reused.
    fn delete_tag(&self, py: Python<'_>, name: String) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        self.delete_ref(py, RefKind::Tag, name)
    }

    /// Sets the retention policy of a branch, for the next `maintain`.
    ///
    /// `max_age` is the age limit of the retained commits. `min_snapshots` is the minimum number of snapshots of the
    /// branch to retain, over all its tables. `min_seq` is the sequence number of the oldest commit to retain. A commit
    /// is retained if at least one of the limits retains it. Each call replaces the whole policy, and the limits that
    /// are omitted are removed. Without a policy, a branch retains all its history.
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

    /// Sets the grace period of the lake, which is the time between the expiration of a file and its deletion from
    /// storage. It must be longer than the longest query.
    fn grace(&self, py: Python<'_>, age: Age) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        let age = age.duration().map_err(|e| to_python(py, e))?;
        let lake = self.lake.clone();
        wait(py, async move { lake.set_grace(age).await })?.map_err(|e| to_python(py, e))
    }

    /// Returns the last version of an idempotency key on a branch, or `None`. A producer resumes from this version.
    #[pyo3(signature = (app_id, on="main"))]
    fn key_version(&self, py: Python<'_>, app_id: String, on: &str) -> PyResult<Option<i64>> {
        self.owner.check(py, "Lake")?;
        let (lake, on) = (self.lake.clone(), on.to_string());
        wait(py, async move { lake.key_version(&on, &app_id).await })?.map_err(|e| to_python(py, e))
    }

    /// Runs maintenance, and returns the result of each task.
    ///
    /// Maintenance is not automatic, and can run concurrently with commits. By default, the tasks run in this order:
    /// `times`, `flush`, `compact`, `footers`, `expire`, `sweep` and `orphans`. `task` selects a single task. `on` (a
    /// branch) and `table` limit the scope of `flush`, `compact` and `footers`, and require `task`.
    ///
    /// `strays` runs only if selected, and requires `table`. It marks the orphan files older than three days in the
    /// directory of the table, such as the files of an Iceberg client. `orphans` then deletes them.
    ///
    /// If a task fails, the attribute `done` of the exception contains the results of the completed tasks. A new call
    /// can safely repeat them.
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

    /// Merges a branch into its parent, in one commit.
    ///
    /// `tables` limits the merge to those tables. `check` performs a dry run, which returns the result of the merge
    /// without applying it. If there is a conflict, the call raises a `ConflictError` and the merge is not applied.
    /// `split` allows the partial merge of commits that also changed other tables.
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
            session.refresh().await?;
            Ok::<_, Error>(merged)
        })?;
        merged.map(PyMerged::from).map_err(|e| to_python(py, e))
    }

    /// Registers each subdirectory of a directory as a table of a schema, without copying the files.
    ///
    /// For example, the directory of a Hive database, `/user/hive/warehouse/sales.db`, becomes a schema with its
    /// tables. Each table has the name of its subdirectory, and is registered in separate commits. If a table fails,
    /// the call still registers the others, and the report contains the error. A new call registers the new tables, and
    /// adds the new files of the registered tables.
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
            session.refresh().await?;
            Ok::<_, Error>(report)
        })?;
        report.map(PyRegisteredSchema::from).map_err(|e| to_python(py, e))
    }

    /// Registers the Parquet files of a directory as a table, without copying them.
    ///
    /// `source` is a path in the storage of the lake, such as `/user/hive/warehouse/sales`, or a URL. For a registered
    /// table, the default is the original directory.
    ///
    /// `partition` is a dictionary with the partition columns and their types, in the order of the directories, such as
    /// `{"dt": "date"}`. For a new table, the default is partition discovery from the `k=v` directories. For a
    /// registered table, the default is its partition columns.
    ///
    /// `adopt` transfers the ownership of the directory to the table, and maintenance then deletes the expired files.
    /// `location` is the directory of the new files of the table.
    ///
    /// A new call adds only the new files. In a dry run, or if any file is rejected, the call does not create a commit,
    /// and the report contains the rejected files.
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
            session.refresh().await?;
            Ok::<_, Error>(report)
        })?;
        report.map(PyRegistered::from).map_err(|e| to_python(py, e))
    }

    /// Returns the commits of a branch, without the commits of its parent, or the snapshots of a table, in reverse
    /// chronological order. The default is the current branch or tag of the session.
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

/// Connects to a lake: a directory or a PostgreSQL connection string. The default is the same lake as in the `metalake`
/// command.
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

/// Migrates the catalog to the installed version of MetaLake, and connects to the lake.
///
/// The administrator of the lake calls it once after each upgrade. `connect` fails if the catalog requires a migration,
/// and does not migrate it. The migration locks all the branches and tags.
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

/// Stops the PostgreSQL server of a local lake, and returns the directory of the lake.
///
/// Open `Lake` objects can no longer be used. `connect` starts the server again.
#[pyfunction]
#[pyo3(signature = (lake=None))]
pub fn stop(py: Python<'_>, lake: Option<PathBuf>) -> PyResult<PathBuf> {
    let target = text(lake);
    let stopped = wait(py, async move { Lake::stop_named(target.as_deref()) })?;
    stopped.map_err(|e| to_python(py, e))
}

/// Creates a lake and connects to it.
///
/// The lake is a new directory with its own PostgreSQL server, or uses an existing PostgreSQL server. `metalake.toml`
/// is in the parent directory of a local lake.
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
