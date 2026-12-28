use std::sync::Arc;
use std::time::Duration;

use metalake_client::{Error, Follower, Prepared};
use pyo3::prelude::*;
use tokio::sync::Mutex;

use crate::errors::to_python;
use crate::owner::Owner;
use crate::result::QueryResult;
use crate::runtime::wait;

/// Iterator for streaming reads of the change data feed of a table.
#[pyclass(name = "Follower", module = "metalake", frozen)]
pub struct PyFollower {
    owner: Owner,
    follower: Arc<Mutex<Follower>>,
    interval: Duration,
}

impl PyFollower {
    pub fn new(owner: Owner, follower: Follower, interval: Duration) -> Self {
        Self {
            owner,
            follower: Arc::new(Mutex::new(follower)),
            interval,
        }
    }
}

/// Changes of one or more commits, with the position of the last commit.
#[pyclass(name = "Step", module = "metalake", frozen, get_all)]
pub struct PyStep {
    /// Changes, as a `Result` with the metadata columns `_change_type`, `_commit_seq` and `_commit_timestamp`. The rows
    /// can only be read once.
    rows: Py<QueryResult>,
    /// Sequence number of the last commit in the step. To resume from this position after the processing of the rows,
    /// pass it in `follow(after=…)`.
    position: Option<i64>,
}

#[pymethods]
impl PyStep {
    fn __repr__(&self) -> String {
        format!("Step(position={:?})", self.position)
    }
}

#[pymethods]
impl PyFollower {
    /// Sequence number of the last commit that has been read. Before the first step, it is the value of `after`, or
    /// `None` without `after`.
    #[getter]
    fn position(&self, py: Python<'_>) -> PyResult<Option<i64>> {
        self.owner.check(py, "Follower")?;
        let follower = self.follower.clone();
        wait(py, async move { follower.lock().await.position() })
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// Waits for a commit, and returns the next step.
    ///
    /// The rows of a step can only be read once. The follower advances after all the rows of the step are read.
    /// Otherwise, or if the read fails, the next call returns the same changes again.
    fn __next__(&self, py: Python<'_>) -> PyResult<PyStep> {
        self.owner.check(py, "Follower")?;
        let (follower, interval) = (self.follower.clone(), self.interval);
        let taken = wait(py, async move {
            let mut follower = follower.lock().await;
            let rows = follower.wait(interval).await?;
            let prepared = Prepared::from_stream(follower.schema(), rows)?;
            Ok::<_, Error>((prepared, follower.reaches()))
        })?;
        let (prepared, position) = taken.map_err(|e| to_python(py, e))?;
        let rows = Py::new(py, QueryResult::step(prepared, self.owner.clone()))?;
        Ok(PyStep { rows, position })
    }

    fn __repr__(&self) -> String {
        "Follower()".to_string()
    }
}
