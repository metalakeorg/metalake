use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use metalake_client::{Engine, IcebergTable, Lake, Profile, Session};
use pyo3::prelude::*;

use crate::errors::to_python;
use crate::owner::Owner;
use crate::runtime::wait;

pub struct Following {
    pub id: String,
    pub engaged: AtomicBool,
}

impl Following {
    pub fn new() -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            engaged: AtomicBool::new(false),
        }
    }
}

/// Connects external engines through the Iceberg REST server of the lake.
///
/// By default, the connections use the current branch or tag of the session, and `lake.on` also changes it, without a
/// new connection. `properties` and `profile` return the configuration for engines that MetaLake does not connect. This
/// configuration keeps the branch or tag that was current at the time of the call.
#[pyclass(name = "Iceberg", module = "metalake", frozen)]
pub struct PyIceberg {
    owner: Owner,
    lake: Arc<Lake>,
    session: Arc<Session>,
    following: Arc<Following>,
}

impl PyIceberg {
    pub fn new(owner: Owner, lake: Arc<Lake>, session: Arc<Session>, following: Arc<Following>) -> Self {
        Self {
            owner,
            lake,
            session,
            following,
        }
    }

    fn following(
        &self,
        py: Python<'_>,
        engine: &str,
        name: &str,
        pinned: Option<&str>,
        catalog: &str,
    ) -> PyResult<Profile> {
        self.owner.check(py, "Lake")?;
        let engine: Engine = engine.parse().map_err(|e| to_python(py, e))?;
        let lake = self.lake.clone();
        let (name, catalog) = (name.to_string(), catalog.to_string());
        let profile = match pinned {
            Some(on) => {
                let on = on.to_string();
                wait(py, async move {
                    lake.iceberg().profile_on(engine, &name, &on, &catalog).await
                })?
            }
            None => {
                let (id, on) = (self.following.id.clone(), self.session.current_ref());
                let profile = wait(py, async move {
                    lake.iceberg()
                        .profile_in_session(engine, &name, &id, &on, &catalog)
                        .await
                })?;
                if profile.is_ok() {
                    self.following.engaged.store(true, Ordering::SeqCst);
                }
                profile
            }
        };
        profile.map_err(|e| to_python(py, e))
    }
}

#[pymethods]
impl PyIceberg {
    /// Sets the on-commit mode of the tables on a branch, in one commit.
    ///
    /// The Iceberg REST server then generates the metadata after each commit. The call returns the sequence number of
    /// its commit, or `None` if all the tables are already in this mode. It fails, without changes, if any table does
    /// not exist on the branch.
    #[pyo3(signature = (tables, *, on = "main"))]
    fn on_commit(&self, py: Python<'_>, tables: Vec<String>, on: &str) -> PyResult<Option<i64>> {
        self.owner.check(py, "Lake")?;
        let lake = self.lake.clone();
        let on = on.to_string();
        let set = wait(py, async move {
            let names: Vec<&str> = tables.iter().map(String::as_str).collect();
            lake.iceberg().on_commit(&on, &names).await
        })?;
        set.map_err(|e| to_python(py, e))
    }

    /// Restores the default on-load mode of the tables.
    ///
    /// The Iceberg REST server then generates the metadata when a client loads the table. The call returns the sequence
    /// number of its commit, if any.
    #[pyo3(signature = (tables, *, on = "main"))]
    fn on_load(&self, py: Python<'_>, tables: Vec<String>, on: &str) -> PyResult<Option<i64>> {
        self.owner.check(py, "Lake")?;
        let lake = self.lake.clone();
        let on = on.to_string();
        let set = wait(py, async move {
            let names: Vec<&str> = tables.iter().map(String::as_str).collect();
            lake.iceberg().on_load(&on, &names).await
        })?;
        set.map_err(|e| to_python(py, e))
    }

    /// Returns the tables in on-commit mode on a branch, with the number of commits without Iceberg metadata.
    #[pyo3(signature = (*, on = "main"))]
    fn status(&self, py: Python<'_>, on: &str) -> PyResult<Vec<PyIcebergTable>> {
        self.owner.check(py, "Lake")?;
        let lake = self.lake.clone();
        let on = on.to_string();
        let found = wait(py, async move { lake.iceberg().status(&on).await })?;
        let found = found.map_err(|e| to_python(py, e))?;
        Ok(found.into_iter().map(PyIcebergTable::from).collect())
    }

    /// URL of the local Iceberg REST server. If the server is not running, MetaLake starts it. The server keeps running
    /// after the program ends.
    #[getter]
    fn uri(&self, py: Python<'_>) -> PyResult<String> {
        self.owner.check(py, "Lake")?;
        let lake = self.lake.clone();
        let uri = wait(py, async move { lake.iceberg().uri().await })?;
        uri.map_err(|e| to_python(py, e))
    }

    /// Returns a dictionary with the configuration properties of an engine: `pyiceberg`, `duckdb`, `spark`, `flink` or
    /// `trino`.
    ///
    /// The keys are the property names of the engine, and include the startup properties. Use them to connect an engine
    /// manually, such as a Spark Connect server or Trino. The call starts the local Iceberg REST server if it is not
    /// running.
    #[pyo3(signature = (engine, *, name = "lake", uri = None, catalog = "workspace"))]
    fn properties(
        &self,
        py: Python<'_>,
        engine: &str,
        name: &str,
        uri: Option<&str>,
        catalog: &str,
    ) -> PyResult<BTreeMap<String, String>> {
        let profile = self.profile(py, engine, name, uri, catalog)?;
        Ok(profile.startup.into_iter().chain(profile.properties).collect())
    }

    /// Returns the configuration of an engine as a `Profile`, with separate startup properties, session properties, SQL
    /// statements and libraries.
    ///
    /// The call starts the local Iceberg REST server if it is not running, and downloads the libraries of Flink. With
    /// `uri`, the configuration is for a remote server. The call then takes the token from `METALAKE_ICEBERG_TOKEN`,
    /// and does not start a local server.
    #[pyo3(signature = (engine, *, name = "lake", uri = None, catalog = "workspace"))]
    fn profile(
        &self,
        py: Python<'_>,
        engine: &str,
        name: &str,
        uri: Option<&str>,
        catalog: &str,
    ) -> PyResult<PyProfile> {
        self.owner.check(py, "Lake")?;
        let engine: Engine = engine.parse().map_err(|e| to_python(py, e))?;
        let lake = self.lake.clone();
        let (name, uri, on) = (name.to_string(), uri.map(str::to_string), self.session.current_ref());
        let catalog = catalog.to_string();
        let profile = wait(py, async move {
            match uri {
                Some(uri) => lake.iceberg().profile_at(engine, &name, &uri, &on, &catalog).await,
                None => lake.iceberg().profile_on(engine, &name, &on, &catalog).await,
            }
        })?;
        Ok(PyProfile::from(profile.map_err(|e| to_python(py, e))?))
    }

    /// Returns a PyIceberg catalog of the lake.
    ///
    /// Polars `scan_iceberg` accepts the tables of the catalog, and Daft accepts the catalog. By default, the
    /// connection uses the current branch or tag of the session. With `ref`, it uses that branch or tag.
    #[pyo3(signature = (*, name = "lake", r#ref = None, catalog = "workspace"))]
    fn pyiceberg<'py>(
        &self,
        py: Python<'py>,
        name: &str,
        r#ref: Option<&str>,
        catalog: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let profile = PyProfile::from(self.following(py, "pyiceberg", name, r#ref, catalog)?);
        engines(py)?.getattr("pyiceberg")?.call1((profile,))
    }

    /// Attaches a catalog of the lake to a DuckDB connection, and returns the connection.
    ///
    /// By default, the call creates the connection. The schemas of the catalog are DuckDB schemas. By default, the
    /// connection uses the current branch or tag of the session. With `ref`, it uses that branch or tag. To query two
    /// branches or two catalogs together, attach each one with a different name.
    #[pyo3(signature = (connection = None, *, name = "lake", r#ref = None, catalog = "workspace"))]
    fn duckdb<'py>(
        &self,
        py: Python<'py>,
        connection: Option<Bound<'py, PyAny>>,
        name: &str,
        r#ref: Option<&str>,
        catalog: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let profile = PyProfile::from(self.following(py, "duckdb", name, r#ref, catalog)?);
        engines(py)?.getattr("duckdb")?.call1((profile, connection))
    }

    /// Connects a SparkSession to the lake, and returns the session.
    ///
    /// The default is the active session. If there is none, the call starts a local session with the Iceberg library.
    /// The call only sets the catalog properties of an existing session, and fails if the session was started without
    /// the Iceberg library. The exception contains the required startup properties. By default, the connection uses the
    /// current branch or tag of the session. With `ref`, it uses that branch or tag.
    #[pyo3(signature = (session = None, *, name = "lake", r#ref = None, catalog = "workspace"))]
    fn spark<'py>(
        &self,
        py: Python<'py>,
        session: Option<Bound<'py, PyAny>>,
        name: &str,
        r#ref: Option<&str>,
        catalog: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let profile = PyProfile::from(self.following(py, "spark", name, r#ref, catalog)?);
        engines(py)?.getattr("spark")?.call1((profile, session))
    }

    /// Connects a Flink TableEnvironment to the lake, and returns the environment.
    ///
    /// By default, the call creates an environment in batch mode, or in streaming mode with `streaming=True`. The call
    /// downloads the libraries once, to `~/.metalake/jars`, and adds them to the startup classpath of PyFlink. It fails
    /// if PyFlink was started without them. The exception contains the required classpath. By default, the connection
    /// uses the current branch or tag of the session. With `ref`, it uses that branch or tag.
    #[pyo3(signature = (environment = None, *, name = "lake", streaming = false, r#ref = None, catalog = "workspace"))]
    fn flink<'py>(
        &self,
        py: Python<'py>,
        environment: Option<Bound<'py, PyAny>>,
        name: &str,
        streaming: bool,
        r#ref: Option<&str>,
        catalog: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let profile = PyProfile::from(self.following(py, "flink", name, r#ref, catalog)?);
        engines(py)?.getattr("flink")?.call1((profile, environment, streaming))
    }

    /// Stops the local Iceberg REST server, and returns `True` if it was running. `metalake.stop` also stops it.
    fn stop(&self, py: Python<'_>) -> PyResult<bool> {
        self.owner.check(py, "Lake")?;
        let lake = self.lake.clone();
        let stopped = wait(py, async move { lake.iceberg().stop().await })?;
        stopped.map_err(|e| to_python(py, e))
    }

    fn __repr__(&self) -> &'static str {
        "Iceberg()"
    }
}

fn engines(py: Python<'_>) -> PyResult<Bound<'_, PyModule>> {
    py.import("metalake._engines")
}

/// Configuration of an engine, from `lake.iceberg.profile`. `str` returns it in the native format of the engine, as in
/// `metalake iceberg connect`.
#[pyclass(name = "Profile", module = "metalake", frozen)]
pub struct PyProfile {
    #[pyo3(get)]
    engine: String,
    #[pyo3(get)]
    name: String,
    /// URL of the Iceberg REST server.
    #[pyo3(get)]
    uri: String,
    /// Properties that can be set in a running engine.
    #[pyo3(get)]
    properties: BTreeMap<String, String>,
    /// Properties that are required at the startup of the engine.
    #[pyo3(get)]
    startup: BTreeMap<String, String>,
    /// SQL statements that create the catalog in DuckDB or Flink, in order.
    #[pyo3(get)]
    statements: Vec<String>,
    /// Maven coordinates of the libraries of the engine.
    #[pyo3(get)]
    artifacts: Vec<String>,
    rendered: String,
}

impl From<Profile> for PyProfile {
    fn from(profile: Profile) -> Self {
        Self {
            engine: profile.engine.to_string(),
            uri: profile.target.uri.clone(),
            statements: profile.statements(),
            artifacts: profile.artifacts.iter().map(|a| a.coordinate()).collect(),
            rendered: profile.to_string(),
            name: profile.name,
            properties: profile.properties,
            startup: profile.startup,
        }
    }
}

#[pymethods]
impl PyProfile {
    fn __str__(&self) -> &str {
        &self.rendered
    }

    fn __repr__(&self) -> String {
        format!("Profile({:?}, name={:?}, uri={:?})", self.engine, self.name, self.uri)
    }
}

/// Iceberg metadata status of a table in on-commit mode: the sequence number of the latest metadata, and the number of
/// commits without metadata.
#[pyclass(name = "IcebergTable", module = "metalake", frozen, get_all)]
pub struct PyIcebergTable {
    table: String,
    head: Option<i64>,
    written: Option<i64>,
    behind: i64,
    since: Option<String>,
    metadata: Option<String>,
}

impl From<IcebergTable> for PyIcebergTable {
    fn from(t: IcebergTable) -> Self {
        Self {
            table: t.table,
            head: t.head,
            written: t.written,
            behind: t.behind,
            since: t.since,
            metadata: t.metadata,
        }
    }
}

#[pymethods]
impl PyIcebergTable {
    fn __repr__(&self) -> String {
        format!(
            "IcebergTable({:?}, head={:?}, written={:?}, behind={})",
            self.table, self.head, self.written, self.behind
        )
    }
}
