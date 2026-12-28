use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use metalake_client::{Lake, Pipeline, state_name};
use pyo3::prelude::*;

use crate::errors::to_python;
use crate::owner::Owner;
use crate::runtime::wait;

enum Call {
    Refresh,
    Suspend,
    Resume,
}

/// A pipeline, with the state of the last refresh.
#[pyclass(name = "Pipeline", module = "metalake", frozen)]
pub struct PyPipeline {
    owner: Owner,
    lake: Arc<Lake>,
    seen: Mutex<Pipeline>,
}

impl PyPipeline {
    pub fn new(owner: Owner, lake: Arc<Lake>, pipeline: Pipeline) -> Self {
        Self {
            owner,
            lake,
            seen: Mutex::new(pipeline),
        }
    }

    fn seen<T>(&self, read: impl FnOnce(&Pipeline) -> T) -> T {
        read(&self.seen.lock().expect("a pipeline is replaced whole"))
    }

    fn name(&self) -> String {
        self.seen(|p| p.name.clone())
    }

    fn call(&self, py: Python<'_>, call: Call) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        let lake = self.lake.clone();
        let name = self.name();
        let now = wait(py, async move {
            match call {
                Call::Refresh => lake.pipeline(&name).await,
                Call::Suspend => lake.suspend_pipeline(&name).await,
                Call::Resume => lake.resume_pipeline(&name).await,
            }
        })?
        .map_err(|e| to_python(py, e))?;
        *self.seen.lock().expect("a pipeline is replaced whole") = now;
        Ok(())
    }
}

#[pymethods]
impl PyPipeline {
    #[getter(name)]
    fn get_name(&self) -> String {
        self.name()
    }

    #[getter]
    fn query(&self) -> String {
        self.seen(|p| p.query.clone())
    }

    #[getter]
    fn parallelism(&self) -> u32 {
        self.seen(|p| p.parallelism)
    }

    /// State of the pipeline: `running`, `failing` (Arroyo is retrying after an error), `suspended`, `failed`, or
    /// `running on <host>` for a pipeline of another host.
    #[getter]
    fn state(&self) -> String {
        self.seen(|p| state_name(&p.state))
    }

    /// Last lines of the log, in the states `failing` and `failed`.
    #[getter]
    fn log(&self) -> Option<String> {
        self.seen(|p| p.state.log().map(str::to_string))
    }

    #[getter]
    fn reads(&self) -> Vec<String> {
        self.seen(|p| p.reads.iter().map(ToString::to_string).collect())
    }

    #[getter]
    fn writes(&self) -> Vec<String> {
        self.seen(|p| p.writes.iter().map(ToString::to_string).collect())
    }

    /// Dictionary with the target tables and the sequence number of their latest commit.
    #[getter]
    fn reached(&self) -> BTreeMap<String, Option<i64>> {
        self.seen(|p| p.reached.iter().map(|(path, last)| (path.to_string(), *last)).collect())
    }

    #[getter]
    fn created_at(&self) -> SystemTime {
        self.seen(|p| p.created_at)
    }

    /// Updates the attributes to the current state of the pipeline.
    fn refresh(&self, py: Python<'_>) -> PyResult<()> {
        self.call(py, Call::Refresh)
    }

    /// Suspends the pipeline and stores a checkpoint.
    fn suspend(&self, py: Python<'_>) -> PyResult<()> {
        self.call(py, Call::Suspend)
    }

    /// Resumes the pipeline from its last checkpoint. The pipeline then processes the commits made in the meantime.
    fn resume(&self, py: Python<'_>) -> PyResult<()> {
        self.call(py, Call::Resume)
    }

    /// Stops and drops the pipeline. The rows of the target table are not deleted.
    fn drop(&self, py: Python<'_>) -> PyResult<()> {
        self.owner.check(py, "Lake")?;
        let lake = self.lake.clone();
        let name = self.name();
        wait(py, async move { lake.drop_pipeline(&name).await })?.map_err(|e| to_python(py, e))
    }

    fn __repr__(&self) -> String {
        self.seen(|p| format!("Pipeline({:?}, {})", p.name, state_name(&p.state)))
    }
}
