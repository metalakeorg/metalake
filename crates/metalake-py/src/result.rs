use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::sync::{Arc, Mutex, TryLockError};

use datafusion::arrow::array::{RecordBatch, RecordBatchReader};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::error::ArrowError;
use futures_util::StreamExt;
use metalake_client::{Error, Prepared};
use metalake_errors::{ConcurrentResultRead, PythonLibraryNotInstalled};
use metalake_errors_transport::report::Report;
use pyo3::exceptions::{PyImportError, PyStopIteration};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use pyo3_arrow::ffi::to_schema_pycapsule;
use pyo3_arrow::{PyRecordBatch, PyRecordBatchReader};
use tokio::sync::Semaphore;
use tokio::task::AbortHandle;

use crate::errors::to_python;
use crate::owner::Owner;
use crate::runtime::{self, PATIENCE};

const AHEAD: usize = 2;

type Batch = Result<RecordBatch, Error>;

#[derive(Clone, Copy)]
pub enum Ahead {
    Some,
    None,
}

struct Pump {
    batches: Receiver<Batch>,
    room: Arc<Semaphore>,
    task: AbortHandle,
    ahead: Ahead,
    asked: bool,
}

impl Drop for Pump {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Pump {
    fn start(prepared: Arc<Prepared>, ahead: Ahead) -> Result<Self, metalake_client::Error> {
        let (sender, batches) = channel();
        let room = Arc::new(Semaphore::new(match ahead {
            Ahead::Some => AHEAD,
            Ahead::None => 0,
        }));
        let held = room.clone();
        let task = runtime::spawn(async move {
            let Ok(permit) = held.acquire().await else {
                return;
            };
            permit.forget();
            let mut stream = match prepared.read() {
                Ok(stream) => stream,
                Err(error) => {
                    let _ = sender.send(Err(error));
                    return;
                }
            };
            while let Some(batch) = stream.next().await {
                if sender
                    .send(batch.map_err(metalake_errors_transport::codec::datafusion::report))
                    .is_err()
                {
                    break;
                }
                let Ok(permit) = held.acquire().await else {
                    break;
                };
                permit.forget();
            }
        })?;
        Ok(Self {
            batches,
            room,
            task,
            ahead,
            asked: false,
        })
    }

    fn wait(&mut self) -> Result<Option<Batch>, RecvTimeoutError> {
        if let Ahead::None = self.ahead
            && !self.asked
        {
            self.room.add_permits(1);
            self.asked = true;
        }
        match self.batches.recv_timeout(PATIENCE) {
            Ok(batch) => {
                self.asked = false;
                if let Ahead::Some = self.ahead {
                    self.room.add_permits(1);
                }
                Ok(Some(batch))
            }
            Err(RecvTimeoutError::Disconnected) => Ok(None),
            Err(timeout) => Err(timeout),
        }
    }
}

enum Stopped {
    Failed(Error),
    Interrupted(PyErr),
}

type Slot = Arc<Mutex<Option<Stopped>>>;

struct Reader {
    pump: Pump,
    schema: SchemaRef,
    stopped: Slot,
}

impl Reader {
    fn stop(&self, stopped: Stopped) {
        *self.stopped.lock().expect("a reason is only set") = Some(stopped);
    }
}

impl Iterator for Reader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match self.pump.wait() {
                Ok(None) => return None,
                Ok(Some(Ok(batch))) => return Some(Ok(batch)),
                Ok(Some(Err(error))) => {
                    let said = ArrowError::ExternalError(error.to_string().into());
                    self.stop(Stopped::Failed(error));
                    return Some(Err(said));
                }
                Err(_) => {
                    if let Some(raised) = interrupted() {
                        self.stop(Stopped::Interrupted(raised));
                        return Some(Err(ArrowError::ExternalError("interrupted".into())));
                    }
                }
            }
        }
    }
}

fn interrupted() -> Option<PyErr> {
    unsafe {
        let state = ffi::PyGILState_Ensure();
        let raised = match ffi::PyErr_CheckSignals() {
            0 => None,
            _ => PyErr::take(Python::assume_attached()),
        };
        ffi::PyGILState_Release(state);
        raised
    }
}

impl RecordBatchReader for Reader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// Result of a statement, on the snapshot of the lake at the time of the call. The result can be read several times,
/// with the same rows.
#[pyclass(name = "Result", module = "metalake", frozen)]
pub struct QueryResult {
    owner: Owner,
    prepared: Arc<Prepared>,
    ahead: Ahead,
}

impl QueryResult {
    pub fn new(prepared: Prepared, owner: Owner) -> Self {
        Self {
            owner,
            prepared: Arc::new(prepared),
            ahead: Ahead::Some,
        }
    }

    pub fn step(prepared: Prepared, owner: Owner) -> Self {
        Self {
            ahead: Ahead::None,
            ..Self::new(prepared, owner)
        }
    }

    fn reader<'py>(&self, py: Python<'py>, stopped: &Slot) -> PyResult<Bound<'py, PyRecordBatchReader>> {
        self.owner.check(py, "Result")?;
        let reader = Reader {
            pump: Pump::start(self.prepared.clone(), self.ahead).map_err(|e| to_python(py, e))?,
            schema: self.prepared.schema(),
            stopped: stopped.clone(),
        };
        Bound::new(py, PyRecordBatchReader::new(Box::new(reader)))
    }

    fn converted<'py>(
        &self,
        py: Python<'py>,
        convert: impl FnOnce(Bound<'py, PyRecordBatchReader>) -> PyResult<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let stopped = Slot::default();
        let reader = self.reader(py, &stopped)?;
        convert(reader).map_err(|theirs| match stopped.lock().expect("a reason is only set").take() {
            Some(Stopped::Failed(error)) => to_python(py, error),
            Some(Stopped::Interrupted(interrupted)) => interrupted,
            None => theirs,
        })
    }
}

const POLARS: (u32, u32) = (1, 22);

fn recent(polars: &Bound<'_, PyModule>) -> PyResult<()> {
    let version: String = polars.getattr("__version__")?.extract()?;
    let mut parts = version.split('.').map(|part| part.parse::<u32>().unwrap_or(0));
    let found = (parts.next().unwrap_or(0), parts.next().unwrap_or(0));
    if found < POLARS {
        let (major, minor) = POLARS;
        return Err(pyo3::PyErr::from(Report::new(
            PythonLibraryNotInstalled::new("polars")
                .expected(format!("{major}.{minor}"))
                .value(version.to_string())
                .too_old(),
        )));
    }
    Ok(())
}

fn library<'py>(py: Python<'py>, method: &str, name: &str, extra: &str) -> PyResult<Bound<'py, PyModule>> {
    py.import(name)
        .map_err(|e| match e.is_instance_of::<PyImportError>(py) {
            true => pyo3::PyErr::from(Report::new(
                PythonLibraryNotInstalled::new(name)
                    .operation(method)
                    .extra(extra)
                    .missing(),
            )),
            false => e,
        })
}

#[pymethods]
impl QueryResult {
    /// Column names of the result.
    #[getter]
    fn columns(&self) -> Vec<String> {
        let schema = self.prepared.schema();
        schema.fields().iter().map(|f| f.name().clone()).collect()
    }

    fn __arrow_c_schema__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyCapsule>> {
        Ok(to_schema_pycapsule(py, self.prepared.schema().as_ref())?)
    }

    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyCapsule>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let reader = self.reader(py, &Slot::default())?;
        reader.call_method1("__arrow_c_stream__", (requested_schema,))
    }

    /// Returns the columns of the result, without running the query.
    fn __repr__(&self) -> String {
        format!("Result(columns={:?})", self.columns())
    }

    /// Returns the rows as a `polars.DataFrame`.
    fn to_polars<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let polars = library(py, "to_polars", "polars", "polars")?;
        recent(&polars)?;
        self.converted(py, |read| polars.getattr("DataFrame")?.call1((read,)))
    }

    /// Returns the rows as a `pyarrow.Table`.
    fn to_arrow<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let pyarrow = library(py, "to_arrow", "pyarrow", "pyarrow")?;
        self.converted(py, |read| pyarrow.getattr("table")?.call1((read,)))
    }

    /// Returns the rows as a `pandas.DataFrame`. Requires pyarrow.
    fn to_pandas<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        library(py, "to_pandas", "pandas", "pandas")?;
        let pyarrow = library(py, "to_pandas", "pyarrow", "pandas")?;
        let table = self.converted(py, |read| pyarrow.getattr("table")?.call1((read,)))?;
        table.call_method0("to_pandas")
    }

    /// Returns an iterator over the record batches of the result.
    fn __iter__(&self, py: Python<'_>) -> PyResult<Batches> {
        self.owner.check(py, "Result")?;
        Ok(Batches {
            owner: self.owner.clone(),
            pump: Mutex::new(Some(
                Pump::start(self.prepared.clone(), self.ahead).map_err(|e| to_python(py, e))?,
            )),
        })
    }
}

/// Iterator over the record batches of a result, for a single thread.
///
/// A concurrent call from another thread fails immediately. A wait with the GIL would cause a deadlock.
#[pyclass(name = "Batches", module = "metalake", frozen)]
pub struct Batches {
    owner: Owner,
    pump: Mutex<Option<Pump>>,
}

#[pymethods]
impl Batches {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// Returns the next batch. The call releases the GIL. An interrupt or an error ends the read.
    fn __next__(&self, py: Python<'_>) -> PyResult<PyBatch> {
        self.owner.check(py, "Result")?;
        let mut pump = match self.pump.try_lock() {
            Ok(pump) => pump,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => {
                return Err(to_python(py, Error::new(ConcurrentResultRead::new())));
            }
        };
        let Some(reading) = pump.as_mut() else {
            return Err(PyStopIteration::new_err(()));
        };
        loop {
            match py.detach(|| reading.wait()) {
                Ok(Some(Ok(batch))) => return Ok(PyBatch { batch }),
                Ok(Some(Err(error))) => {
                    *pump = None;
                    return Err(to_python(py, error));
                }
                Ok(None) => {
                    *pump = None;
                    return Err(PyStopIteration::new_err(()));
                }
                Err(_) => {
                    if let Err(interrupted) = py.check_signals() {
                        *pump = None;
                        return Err(interrupted);
                    }
                }
            }
        }
    }
}

/// A record batch of a result, with the Arrow PyCapsule interface.
#[pyclass(name = "Batch", module = "metalake", frozen)]
pub struct PyBatch {
    batch: RecordBatch,
}

#[pymethods]
impl PyBatch {
    #[getter]
    fn num_rows(&self) -> usize {
        self.batch.num_rows()
    }

    #[getter]
    fn num_columns(&self) -> usize {
        self.batch.num_columns()
    }

    /// Column names of the batch.
    #[getter]
    fn columns(&self) -> Vec<String> {
        let schema = self.batch.schema();
        schema.fields().iter().map(|f| f.name().clone()).collect()
    }

    fn __arrow_c_schema__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyCapsule>> {
        Ok(to_schema_pycapsule(py, self.batch.schema().as_ref())?)
    }

    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_array__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyCapsule>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let batch = PyRecordBatch::new(self.batch.clone());
        Bound::new(py, batch)?.call_method1("__arrow_c_array__", (requested_schema,))
    }

    fn __repr__(&self) -> String {
        format!("Batch(rows={}, columns={:?})", self.num_rows(), self.columns())
    }
}
