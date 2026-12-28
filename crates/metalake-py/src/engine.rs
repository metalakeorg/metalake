use std::sync::Arc;

use metalake_client::{EngineConfig, Lake};
use pyo3::prelude::*;

use crate::errors::to_python;
use crate::owner::Owner;
use crate::result::QueryResult;
use crate::runtime::wait;

/// An external engine of the lake, with its URL and its user.
#[pyclass(name = "Engine", module = "metalake", frozen)]
pub struct PyEngine {
    owner: Owner,
    lake: Arc<Lake>,
    name: String,
    config: EngineConfig,
}

impl PyEngine {
    pub fn new(owner: Owner, lake: Arc<Lake>, name: String, config: EngineConfig) -> Self {
        Self {
            owner,
            lake,
            name,
            config,
        }
    }
}

#[pymethods]
impl PyEngine {
    /// Runs a statement in the SQL dialect of the engine, on `main`, and returns a `Result`.
    ///
    /// The name `demo.t` refers to the table `demo.t` of the lake. For Spark, the call first configures the catalogs of
    /// the lake.
    fn sql(&self, py: Python<'_>, text: String) -> PyResult<QueryResult> {
        self.owner.check(py, "Lake")?;
        let lake = self.lake.clone();
        let name = self.name.clone();
        let answered = wait(
            py,
            async move { metalake_client::sql_on_engine(&lake, &name, &text).await },
        )?;
        let prepared = answered.map_err(|e| to_python(py, e))?;
        Ok(QueryResult::new(prepared, self.owner.clone()))
    }

    /// Tests the connections of the external engine, and returns a dictionary with two tuples.
    ///
    /// `engine` is the connection from MetaLake to the engine. `lake` is the connection from the engine to the lake,
    /// through the Iceberg REST server. Each tuple contains `True` or `False`, and a message.
    fn check(&self, py: Python<'_>) -> PyResult<std::collections::BTreeMap<String, (bool, String)>> {
        self.owner.check(py, "Lake")?;
        let remote = metalake_client::Remote::new(&self.name, &self.config).map_err(|e| to_python(py, e))?;
        let checked = wait(py, async move { remote.check().await })?;
        let link = |l: &metalake_client::Link| (l.holds(), l.said());
        Ok([
            ("engine".to_string(), link(&checked.engine)),
            ("lake".to_string(), link(&checked.lake)),
        ]
        .into())
    }

    #[getter]
    fn name(&self) -> &str {
        &self.name
    }

    #[getter]
    fn r#type(&self) -> &str {
        self.config.kind.name()
    }

    #[getter]
    fn url(&self) -> &str {
        &self.config.url
    }

    #[getter]
    fn user(&self) -> Option<&str> {
        self.config.user.as_deref()
    }

    /// Authentication method of the engine, with the environment variable but without the secret, such as `token from
    /// $TRINO_TOKEN`.
    #[getter]
    fn auth(&self) -> String {
        self.config.auth()
    }

    /// Name of the catalog of the lake in the engine.
    #[getter]
    fn catalog(&self) -> &str {
        self.config.catalog()
    }

    #[getter]
    fn lake_url(&self) -> Option<&str> {
        self.config.lake_url.as_deref()
    }

    #[getter]
    fn mode(&self) -> Option<&str> {
        self.config.mode.map(|m| m.name())
    }

    fn __repr__(&self) -> String {
        format!(
            "Engine({}, type={}, url={}, auth={})",
            self.name,
            self.config.kind.name(),
            self.config.url,
            self.config.auth()
        )
    }
}
