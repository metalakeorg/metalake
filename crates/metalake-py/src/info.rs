use metalake_client::{CommitEntry, Done, MergeOutcome, RefInfo, SnapshotEntry, Status};
use pyo3::prelude::*;

/// A branch or a tag.
#[pyclass(name = "Ref", module = "metalake", frozen, get_all)]
pub struct PyRef {
    name: String,
    kind: String,
    parent: Option<String>,
    fork_seq: Option<i64>,
    created_seq: i64,
    protected: bool,
}

impl From<RefInfo> for PyRef {
    fn from(on: RefInfo) -> Self {
        Self {
            name: on.name,
            kind: on.kind,
            parent: on.parent,
            fork_seq: on.fork_seq,
            created_seq: on.created_seq,
            protected: on.protected,
        }
    }
}

#[pymethods]
impl PyRef {
    fn __repr__(&self) -> String {
        format!("Ref({:?}, kind={:?}, parent={:?})", self.name, self.kind, self.parent)
    }
}

/// A commit of a branch. Its sequence number identifies the commit, as in `"main@1234"`.
#[pyclass(name = "Commit", module = "metalake", frozen, get_all)]
pub struct PyCommit {
    seq: i64,
    committed_at: Option<String>,
    author: Option<String>,
    operation: String,
    message: Option<String>,
}

impl From<CommitEntry> for PyCommit {
    fn from(commit: CommitEntry) -> Self {
        Self {
            seq: commit.commit_seq,
            committed_at: commit.committed_at,
            author: commit.author,
            operation: commit.operation,
            message: commit.message,
        }
    }
}

#[pymethods]
impl PyCommit {
    fn __repr__(&self) -> String {
        format!("Commit({}, {:?}, message={:?})", self.seq, self.operation, self.message)
    }
}

/// A snapshot of a table.
#[pyclass(name = "Snapshot", module = "metalake", frozen, get_all)]
pub struct PySnapshot {
    id: i64,
    parent: Option<i64>,
    operation: Option<String>,
    committed_at: Option<String>,
}

impl From<SnapshotEntry> for PySnapshot {
    fn from(snapshot: SnapshotEntry) -> Self {
        Self {
            id: snapshot.snapshot_id,
            parent: snapshot.parent_snapshot_id,
            operation: snapshot.operation,
            committed_at: snapshot.committed_at,
        }
    }
}

#[pymethods]
impl PySnapshot {
    fn __repr__(&self) -> String {
        format!("Snapshot({}, {:?})", self.id, self.operation)
    }
}

/// Report of `lake.register`: the table, the number of files and rows, and the rejected files.
///
/// Each rejected file is a tuple with its path, the failed validation and the message. If any file is rejected, the
/// call does not create a commit. In a dry run, the report describes the result without a commit.
#[pyclass(name = "Registered", module = "metalake", frozen, get_all)]
#[derive(Clone)]
pub struct PyRegistered {
    table: String,
    source: String,
    partition: Vec<(String, String)>,
    created: bool,
    check: bool,
    registered: usize,
    already: usize,
    skipped_hidden: usize,
    refused: Vec<(String, String, String)>,
    rows: i64,
    bytes: u64,
    commits: Vec<i64>,
    adopted: Option<String>,
}

impl From<metalake_client::Report> for PyRegistered {
    fn from(report: metalake_client::Report) -> Self {
        Self {
            refused: report
                .refused
                .iter()
                .map(|r| (r.path.clone(), r.rule.to_string(), r.why.clone()))
                .collect(),
            table: report.table,
            source: report.source,
            partition: report.partition,
            created: report.created,
            check: report.check,
            registered: report.registered,
            already: report.already,
            skipped_hidden: report.skipped_hidden,
            rows: report.rows,
            bytes: report.bytes,
            commits: report.commits,
            adopted: report.adopted,
        }
    }
}

#[pymethods]
impl PyRegistered {
    fn __repr__(&self) -> String {
        format!(
            "Registered({:?}, registered={}, refused={}, commits={:?})",
            self.table,
            self.registered,
            self.refused.len(),
            self.commits
        )
    }
}

/// Report of `lake.register_schema`. `tables` contains the report of each table. A table with rejected files is not
/// registered. `errors` contains a tuple for each registration error, with the table name and the message.
#[pyclass(name = "RegisteredSchema", module = "metalake", frozen, get_all)]
pub struct PyRegisteredSchema {
    schema: String,
    source: String,
    tables: Vec<PyRegistered>,
    errors: Vec<(String, String)>,
}

impl From<metalake_client::SchemaReport> for PyRegisteredSchema {
    fn from(report: metalake_client::SchemaReport) -> Self {
        let mut tables = Vec::new();
        let mut errors = Vec::new();
        for table in report.tables {
            match (table.report, table.error) {
                (Some(registered), _) => tables.push(PyRegistered::from(registered)),
                (None, Some(why)) => errors.push((table.name, why)),
                (None, None) => {}
            }
        }
        Self {
            schema: report.schema,
            source: report.source,
            tables,
            errors,
        }
    }
}

#[pymethods]
impl PyRegisteredSchema {
    fn __repr__(&self) -> String {
        format!(
            "RegisteredSchema({:?}, tables={}, errors={})",
            self.schema,
            self.tables.len(),
            self.errors.len()
        )
    }
}

/// Result of a merge or of its dry run. `outcome` is `merged`, `nothing` or `would merge`. `merged` and `rebased`
/// contain table names.
#[pyclass(name = "Merged", module = "metalake", frozen, get_all)]
pub struct PyMerged {
    branch: String,
    outcome: String,
    commit: Option<i64>,
    merged: Vec<String>,
    rebased: Vec<String>,
}

impl From<MergeOutcome> for PyMerged {
    fn from(merge: MergeOutcome) -> Self {
        Self {
            branch: merge.branch,
            outcome: merge.outcome.to_string(),
            commit: merge.commit,
            merged: merge.merged,
            rebased: merge.rebased,
        }
    }
}

#[pymethods]
impl PyMerged {
    fn __repr__(&self) -> String {
        format!(
            "Merged({:?}, {:?}, commit={:?})",
            self.branch, self.outcome, self.commit
        )
    }
}

/// Result of a maintenance task. `result` is the number of rows or objects processed, or, for `flush` and `compact`,
/// the sequence number of the commit. It is `None` if there are no files to rewrite.
#[pyclass(name = "Done", module = "metalake", frozen, get_all)]
pub struct PyDone {
    task: String,
    on: Option<String>,
    table: Option<String>,
    result: Option<u64>,
}

impl From<Done> for PyDone {
    fn from(done: Done) -> Self {
        Self {
            task: done.task.to_string(),
            on: done.on,
            table: done.table,
            result: done.result,
        }
    }
}

#[pymethods]
impl PyDone {
    fn __repr__(&self) -> String {
        format!(
            "Done({:?}, on={:?}, table={:?}, result={:?})",
            self.task, self.on, self.table, self.result
        )
    }
}

#[derive(IntoPyObject)]
pub enum History {
    Commits(Vec<PyCommit>),
    Snapshots(Vec<PySnapshot>),
}

/// Status of the lake. `print` shows the output of `metalake status`.
#[pyclass(name = "Status", module = "metalake", frozen)]
pub struct PyStatus {
    #[pyo3(get)]
    postgres: Option<String>,
    #[pyo3(get)]
    local: Option<String>,
    #[pyo3(get)]
    schema: String,
    #[pyo3(get)]
    warehouse: Option<String>,
    #[pyo3(get)]
    format_version: String,
    #[pyo3(get)]
    writer_version: String,
    #[pyo3(get)]
    protocol_version: Option<String>,
    #[pyo3(get)]
    refs: Vec<String>,
    text: String,
}

impl From<Status> for PyStatus {
    fn from(status: Status) -> Self {
        let text = status.to_string();
        Self {
            postgres: status.postgres,
            local: status.local,
            schema: status.schema,
            warehouse: status.warehouse,
            format_version: status.format_version,
            writer_version: status.writer_version,
            protocol_version: status.protocol_version,
            refs: status.refs.into_iter().map(|r| r.name).collect(),
            text,
        }
    }
}

#[pymethods]
impl PyStatus {
    fn __str__(&self) -> &str {
        &self.text
    }

    fn __repr__(&self) -> String {
        format!("Status(schema={:?}, refs={:?})", self.schema, self.refs)
    }
}
