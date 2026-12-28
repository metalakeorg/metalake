use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, RecordBatchReader};
use metalake_client::{Error, Writer, Wrote};
use metalake_errors::{Cause, WriterInputReadFailed, WriterNotOpen};
use pyo3::prelude::*;
use pyo3::types::PyTuple;
use pyo3_arrow::input::AnyRecordBatch;
use tokio::sync::Mutex;

use crate::errors::to_python;
use crate::owner::Owner;
use crate::runtime::wait;
use crate::table::PyWritten;

/// Writer for streaming writes to a table.
#[pyclass(name = "Writer", module = "metalake", frozen)]
pub struct PyWriter {
    owner: Owner,
    writer: Arc<Mutex<Option<Writer>>>,
    /// Table name, for the error messages.
    table: Arc<str>,
}

impl PyWriter {
    pub fn new(owner: Owner, writer: Writer, table: &str) -> Self {
        Self {
            owner,
            writer: Arc::new(Mutex::new(Some(writer))),
            table: Arc::from(table),
        }
    }

    fn closed(table: &str) -> Error {
        Error::new(WriterNotOpen::new(table))
    }

    fn abandon(&self, py: Python<'_>) -> PyResult<()> {
        let writer = self.writer.clone();
        wait(py, async move {
            writer.lock().await.take();
        })
    }

    fn take(&self, py: Python<'_>, batch: RecordBatch, version: Option<i64>) -> PyResult<Option<PyWritten>> {
        let (writer, table) = (self.writer.clone(), self.table.clone());
        let wrote = wait(py, async move {
            let mut writer = writer.lock().await;
            let writer = writer.as_mut().ok_or_else(|| Self::closed(&table))?;
            writer.write(batch, version).await
        })?;
        Ok(match wrote.map_err(|e| to_python(py, e))? {
            Wrote::Committed(written) => Some(PyWritten::from(written)),
            Wrote::Buffered | Wrote::Skipped => None,
        })
    }
}

#[pymethods]
impl PyWriter {
    /// Last committed version of the idempotency key, or `None` without a key or before the first commit. A producer
    /// resumes from the next version.
    #[getter]
    fn version(&self, py: Python<'_>) -> PyResult<Option<i64>> {
        self.owner.check(py, "Writer")?;
        let writer = self.writer.clone();
        let version = wait(py, async move { writer.lock().await.as_ref().map(Writer::version) })?;
        version.ok_or_else(|| to_python(py, Self::closed(&self.table)))
    }

    /// Writes rows to the buffer, and returns the commits made during the call.
    ///
    /// `data` is any object with the Arrow PyCapsule interface. With an idempotency key, `version` is required, and
    /// cannot be lower than the previous one. Several calls can have the same version. The writer processes the data in
    /// batches. Without a key, it commits at each interval during the call. With a key, it commits only between
    /// versions, and it skips the rows of a committed version.
    #[pyo3(signature = (data, version=None))]
    fn write(&self, py: Python<'_>, data: AnyRecordBatch, version: Option<i64>) -> PyResult<Vec<PyWritten>> {
        self.owner.check(py, "Writer")?;
        let reader = data.into_reader()?;
        let schema = reader.schema();
        let mut committed = Vec::new();
        let mut given = false;
        for batch in reader {
            let batch = match batch {
                Ok(batch) => batch,
                Err(e) => {
                    self.abandon(py)?;
                    return Err(to_python(
                        py,
                        Error::new(WriterInputReadFailed::new(
                            i64::try_from(committed.len()).unwrap_or(i64::MAX),
                            Cause::of(e),
                        )),
                    ));
                }
            };
            given = true;
            committed.extend(self.take(py, batch, version)?);
        }
        if !given {
            committed.extend(self.take(py, RecordBatch::new_empty(schema), version)?);
        }
        Ok(committed)
    }

    /// Commits the buffer. With an idempotency key, call it only after the last row of a version.
    fn flush(&self, py: Python<'_>) -> PyResult<Option<PyWritten>> {
        self.owner.check(py, "Writer")?;
        let (writer, table) = (self.writer.clone(), self.table.clone());
        let flushed = wait(py, async move {
            let mut writer = writer.lock().await;
            writer.as_mut().ok_or_else(|| Self::closed(&table))?.flush().await
        })?;
        Ok(flushed.map_err(|e| to_python(py, e))?.map(PyWritten::from))
    }

    /// Commits the buffer and closes the writer.
    ///
    /// If the commit fails, the writer remains open with its buffer, and a new call retries the commit. If another
    /// writer has used the key, the buffer is discarded. A closed writer does not accept rows, and a second call is a
    /// no-op.
    fn close(&self, py: Python<'_>) -> PyResult<Option<PyWritten>> {
        self.owner.check(py, "Writer")?;
        let writer = self.writer.clone();
        let closed = wait(py, async move {
            let mut writer = writer.lock().await;
            let Some(open) = writer.as_mut() else {
                return Ok(None);
            };
            let written = open.flush().await?;
            writer.take();
            Ok(written)
        })?;
        Ok(closed.map_err(|e| to_python(py, e))?.map(PyWritten::from))
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// Commits the buffer at the end of a `with` block. After an exception, it discards the buffer and closes the
    /// writer. The producer resumes from the `version` of a new writer.
    #[pyo3(signature = (*failure))]
    fn __exit__(&self, py: Python<'_>, failure: &Bound<'_, PyTuple>) -> PyResult<()> {
        let failed = failure.iter().next().is_some_and(|kind| !kind.is_none());
        if failed {
            return self.abandon(py);
        }
        self.close(py).map(|_| ())
    }

    fn __repr__(&self) -> String {
        "Writer()".to_string()
    }
}
