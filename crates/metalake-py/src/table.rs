use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime};

use datafusion::arrow::array::{RecordBatch, RecordBatchReader};
use datafusion::arrow::datatypes::SchemaRef;
use futures_util::{Stream, stream};
use metalake_client::{Details, Error, Lake, Mode, Session, StartAt, TablePath, WriterOptions, Written};
use metalake_errors::{InvalidChangeFeedRange, InvalidChangeFeedStart, InvalidDuration};
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use pyo3_arrow::ffi::to_schema_pycapsule;
use pyo3_arrow::input::AnyRecordBatch;
use tokio::sync::mpsc;

use crate::errors::to_python;
use crate::follow::PyFollower;
use crate::owner::Owner;
use crate::result::QueryResult;
use crate::runtime::wait;
use crate::writer::PyWriter;

const AHEAD: usize = 2;

fn batches_of(
    reader: Box<dyn RecordBatchReader + Send>,
) -> impl Stream<Item = Result<RecordBatch, Error>> + Unpin + Send {
    let (sender, mut receiver) = mpsc::channel(AHEAD);
    thread::spawn(move || {
        for batch in reader {
            if sender
                .blocking_send(
                    batch.map_err(|e| Error::new(metalake_errors::ArrowReadFailed::new(metalake_errors::Cause::of(e)))),
                )
                .is_err()
            {
                break;
            }
        }
    });
    stream::poll_fn(move |cx| receiver.poll_recv(cx))
}

fn details(message: Option<String>, author: Option<String>, idempotent: Option<(String, i64)>) -> Details {
    Details {
        author,
        message,
        idempotent,
    }
}

/// Result of a write.
#[pyclass(name = "Written", module = "metalake", frozen, get_all)]
pub struct PyWritten {
    commit: Option<i64>,
    rows: u64,
    applied: bool,
    inserted: u64,
    updated: u64,
}

impl From<Written> for PyWritten {
    fn from(written: Written) -> Self {
        Self {
            commit: written.commit,
            rows: written.rows,
            applied: written.applied,
            inserted: written.inserted,
            updated: written.updated,
        }
    }
}

#[pymethods]
impl PyWritten {
    fn __repr__(&self) -> String {
        format!(
            "Written(commit={:?}, rows={}, applied={})",
            self.commit, self.rows, self.applied
        )
    }
}

#[pyclass(name = "Table", module = "metalake", frozen)]
pub struct PyTable {
    owner: Owner,
    lake: Arc<Lake>,
    session: Arc<Session>,
    path: TablePath,
}

impl PyTable {
    pub fn open(py: Python<'_>, owner: Owner, lake: Arc<Lake>, session: Arc<Session>, name: &str) -> PyResult<Self> {
        let path = TablePath::parse_on(name, &session.current_ref()).map_err(|e| to_python(py, e))?;
        let (reached, wanted) = (lake.clone(), path.clone());
        wait(py, async move { reached.table(&wanted).await.map(|_| ()) })?.map_err(|e| to_python(py, e))?;
        Ok(Self {
            owner,
            lake,
            session,
            path,
        })
    }

    fn schema(&self, py: Python<'_>) -> PyResult<SchemaRef> {
        self.owner.check(py, "Table")?;
        let (lake, path) = (self.lake.clone(), self.path.clone());
        let found = wait(py, async move { lake.table(&path).await })?;
        let (_, table) = found.map_err(|e| to_python(py, e))?;
        Ok(table.schema().clone())
    }
}

#[pymethods]
impl PyTable {
    /// Qualified name of the table, `catalog.schema.table`, without the branch.
    #[getter]
    fn name(&self) -> String {
        self.path.to_string()
    }

    /// Branch or tag of the table, which was current when `lake.table` was called.
    #[getter]
    #[pyo3(name = "ref")]
    fn on(&self) -> String {
        self.path.on.clone()
    }

    /// Column names of the table, read from the catalog on each access.
    #[getter]
    fn columns(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        let schema = self.schema(py)?;
        Ok(schema.fields().iter().map(|f| f.name().clone()).collect())
    }

    /// Appends rows to the table, in one commit.
    ///
    /// `data` is any object with the Arrow PyCapsule interface. Columns are matched by name. `idempotent` is an
    /// idempotency key, with a name and a version. A call with the last committed version or a lower one is a no-op,
    /// and the versions must increase.
    #[pyo3(signature = (data, *, message=None, author=None, idempotent=None))]
    fn append(
        &self,
        py: Python<'_>,
        data: AnyRecordBatch,
        message: Option<String>,
        author: Option<String>,
        idempotent: Option<(String, i64)>,
    ) -> PyResult<PyWritten> {
        self.owner.check(py, "Table")?;
        let reader = data.into_reader()?;
        let given = reader.schema();
        let batches = batches_of(reader);
        let details = details(message, author, idempotent);
        let (lake, path) = (self.lake.clone(), self.path.clone());
        let written = wait(py, async move { lake.append(&path, &given, batches, details).await })?;
        written.map(PyWritten::from).map_err(|e| to_python(py, e))
    }

    /// Replaces all the rows of the table with the rows of `data`, in one commit.
    ///
    /// If `data` has no rows, the overwrite truncates the table. The previous rows remain available for time travel. If
    /// the overwrite conflicts with a concurrent commit, it raises a `ConflictError` and is not applied.
    #[pyo3(signature = (data, *, message=None, author=None, idempotent=None))]
    fn overwrite(
        &self,
        py: Python<'_>,
        data: AnyRecordBatch,
        message: Option<String>,
        author: Option<String>,
        idempotent: Option<(String, i64)>,
    ) -> PyResult<PyWritten> {
        self.owner.check(py, "Table")?;
        let reader = data.into_reader()?;
        let given = reader.schema();
        let batches = batches_of(reader);
        let details = details(message, author, idempotent);
        let (lake, path) = (self.lake.clone(), self.path.clone());
        let written = wait(py, async move { lake.overwrite(&path, &given, batches, details).await })?;
        written.map(PyWritten::from).map_err(|e| to_python(py, e))
    }

    /// Updates the rows with a matching key and inserts the others, in one commit.
    ///
    /// `on` is the list of key columns. The keys in `data` must be unique and not null. If the upsert conflicts with a
    /// concurrent commit, it raises a `ConflictError`, and can be retried.
    #[pyo3(signature = (data, on, *, message=None, author=None, idempotent=None))]
    fn upsert(
        &self,
        py: Python<'_>,
        data: AnyRecordBatch,
        on: Vec<String>,
        message: Option<String>,
        author: Option<String>,
        idempotent: Option<(String, i64)>,
    ) -> PyResult<PyWritten> {
        self.owner.check(py, "Table")?;
        let reader = data.into_reader()?;
        let given = reader.schema();
        let batches = batches_of(reader);
        let details = details(message, author, idempotent);
        let (lake, session, path) = (self.lake.clone(), self.session.clone(), self.path.clone());
        let written = wait(py, async move {
            lake.upsert(&session, &path, &given, batches, &on, details).await
        })?;
        written.map(PyWritten::from).map_err(|e| to_python(py, e))
    }

    /// Deletes the rows that match a predicate, in one commit.
    ///
    /// `filter` is a required SQL predicate. `"true"` deletes all the rows.
    #[pyo3(signature = (filter, *, message=None, author=None, idempotent=None))]
    fn delete(
        &self,
        py: Python<'_>,
        filter: String,
        message: Option<String>,
        author: Option<String>,
        idempotent: Option<(String, i64)>,
    ) -> PyResult<PyWritten> {
        self.owner.check(py, "Table")?;
        let details = details(message, author, idempotent);
        let (session, path) = (self.session.clone(), self.path.clone());
        let written = wait(py, async move { session.delete(&path, &filter, details).await })?;
        written.map(PyWritten::from).map_err(|e| to_python(py, e))
    }

    /// Returns the rows inserted and deleted in a range of commits, as `table_changes` does in SQL.
    ///
    /// `after` is the start of the range (exclusive), and `until` is the end (inclusive). The default end is the latest
    /// commit in the change data feed, which has a latency of about one second. The result includes the metadata
    /// columns `_change_type`, `_commit_seq` and `_commit_timestamp`. Consecutive ranges return each commit once, if
    /// the end of each range is at least one second old.
    #[pyo3(signature = (after, until=None))]
    fn changes(&self, py: Python<'_>, after: i64, until: Option<i64>) -> PyResult<QueryResult> {
        self.owner.check(py, "Table")?;
        if let Some(until) = until.filter(|until| *until < after) {
            return Err(to_python(
                py,
                Error::new(InvalidChangeFeedRange::new(self.path.to_string(), after, until).python()),
            ));
        }
        let name = self.path.to_string().replace('\'', "''");
        let until = until.map(|until| format!(", {until}")).unwrap_or_default();
        let text = format!("select * from table_changes('{name}', {after}{until})");
        let (session, on) = (self.session.clone(), self.path.on.clone());
        let prepared = wait(py, async move { session.prepare_on(&text, &on).await })?;
        Ok(QueryResult::new(
            prepared.map_err(|e| to_python(py, e))?,
            self.owner.clone(),
        ))
    }

    /// Returns a `Follower`, an iterator for streaming reads of the change data feed.
    ///
    /// The start position is the initial snapshot (`"snapshot"`), the latest commit (`"latest"`), a sequence number
    /// (`after`) or a timestamp (`since`). Each iteration waits for the next commit, with a polling interval of
    /// `interval` seconds. After Ctrl-C during a wait, the follower keeps its position.
    #[pyo3(signature = (start="snapshot", *, after=None, since=None, interval=1.0))]
    fn follow(
        &self,
        py: Python<'_>,
        start: &str,
        after: Option<i64>,
        since: Option<SystemTime>,
        interval: f64,
    ) -> PyResult<PyFollower> {
        self.owner.check(py, "Table")?;
        let start = match (start, after, since) {
            (_, Some(after), None) => StartAt::After(after),
            (_, None, Some(since)) => StartAt::Time(since),
            (_, Some(_), Some(_)) => {
                return Err(to_python(
                    py,
                    Error::new(InvalidChangeFeedStart::new(self.path.to_string()).ambiguous()),
                ));
            }
            ("snapshot", None, None) => StartAt::Snapshot,
            ("latest", None, None) => StartAt::Latest,
            (other, None, None) => {
                return Err(to_python(
                    py,
                    Error::new(
                        InvalidChangeFeedStart::new(self.path.to_string())
                            .value(other)
                            .unsupported_value(),
                    ),
                ));
            }
        };
        let interval = Duration::try_from_secs_f64(interval)
            .ok()
            .filter(|i| !i.is_zero())
            .ok_or_else(|| {
                to_python(
                    py,
                    Error::new(InvalidDuration::new(self.path.to_string()).argument("interval")),
                )
            })?;
        let (lake, path) = (self.lake.clone(), self.path.clone());
        let follower = wait(py, async move { lake.follow(&path, start).await })?;
        let follower = follower.map_err(|e| to_python(py, e))?;
        Ok(PyFollower::new(self.owner.clone(), follower, interval))
    }

    /// Returns a `Writer`, for streaming writes.
    ///
    /// During a write, the writer commits its buffer if `commit_every` seconds have passed or the buffer has reached
    /// `max_bytes`. With `app_id`, each commit stores the highest `version` of its rows, and a producer resumes from
    /// the `version` of the writer. With `upsert_on`, the writer updates the rows with a matching key. At the end of a
    /// `with` block, it commits the buffer.
    #[pyo3(signature = (*, app_id=None, upsert_on=None, commit_every=1.0, max_bytes=67108864, author=None, message=None))]
    #[allow(clippy::too_many_arguments)]
    fn writer(
        &self,
        py: Python<'_>,
        app_id: Option<String>,
        upsert_on: Option<Vec<String>>,
        commit_every: f64,
        max_bytes: usize,
        author: Option<String>,
        message: Option<String>,
    ) -> PyResult<PyWriter> {
        self.owner.check(py, "Table")?;
        let commit_every = Duration::try_from_secs_f64(commit_every).map_err(|_| {
            to_python(
                py,
                Error::new(InvalidDuration::new(self.path.to_string()).argument("commit_every")),
            )
        })?;
        let options = WriterOptions {
            app_id,
            mode: upsert_on.map_or(Mode::Append, Mode::Upsert),
            commit_every,
            max_bytes,
            author,
            message,
        };
        let (lake, path) = (self.lake.clone(), self.path.clone());
        let writer = wait(py, async move { lake.writer(&path, options).await })?;
        let writer = writer.map_err(|e| to_python(py, e))?;
        Ok(PyWriter::new(self.owner.clone(), writer, &self.path.to_string()))
    }

    fn __arrow_c_schema__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyCapsule>> {
        Ok(to_schema_pycapsule(py, self.schema(py)?.as_ref())?)
    }

    fn __repr__(&self) -> String {
        format!("Table({:?})", self.path.to_string())
    }
}
