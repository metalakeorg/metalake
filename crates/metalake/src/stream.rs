//! Following a table (CHG-3 to CHG-5): what a table holds, then what each commit changes, as rows inserted and deleted.
//!
//! It is a library, as a scan is: no thread and no timer of its own. [`TableStream::next`] says what is new, as tasks an
//! engine may hand to its workers, and a cursor. The caller keeps the cursor, and a stream opened from it goes on from
//! there, so that a reader that keeps its cursor with what it did with the rows takes each commit once.
//!
//! A reader starts now, or from a time when its ref is read as of one ([`Ref::as_of`]). Readers given the same time
//! take the same read and the same commits, whenever each starts (CHG-5), so that an engine's workers can each follow
//! some of a table's files and together take each commit whole.
//!
//! The rows are the table's columns and three more: [`CHANGE_TYPE`], [`COMMIT_SEQ`] and [`COMMIT_TIMESTAMP`].

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field as ArrowField, Schema, SchemaRef, TimeUnit};
use futures_util::stream::{self, BoxStream};
use futures_util::{StreamExt, TryStreamExt};
use metalake_errors::{
    AmbiguousChangeFeedStart, ArrowBatchBuildFailed, Cause, InternalErrorLake, InvalidChangeFeedRange, PointExpired,
    SequenceOutOfRange, TableSnapshotNotFound, UnsupportedChangeFeedColumnChange, UnsupportedChangeFeedOnChildBranch,
};
use metalake_pg::records::CommitChange;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::catalog::{Catalog, Ref};
use crate::error::{Error, Result};
use crate::recovery::{lost, repeat};
use crate::scan::{Scan, ScanTask, TaskVector, open_whole, vector};
use crate::storage::Storage;
use crate::table::Table;
use crate::vectors::DeletionVector;

/// The column that says what happened to a row: `insert` or `delete`.
pub const CHANGE_TYPE: &str = "_change_type";
/// The column that says which commit did it. A row of the first read has that read's sequence.
pub const COMMIT_SEQ: &str = "_commit_seq";
/// The column that says when that commit was made (TT-1), in microseconds, as Postgres keeps it. A row of the first read
/// has the time of that read.
pub const COMMIT_TIMESTAMP: &str = "_commit_timestamp";

/// Commits a step looks at, at most.
const FEED_BATCH: i32 = 1000;

/// Where a reader starts.
#[derive(Debug, Clone, PartialEq)]
pub enum Start {
    /// What the table holds at the start, then what comes.
    Snapshot,
    /// Only what comes after the start.
    Latest,
    /// Where a reader was.
    Cursor(StreamCursor),
    /// What comes after commit `seq` of the table: the `_commit_seq` of the last rows a reader dealt with, or the
    /// version an idempotency key reached when that is what its writer keeps.
    After(i64),
}

/// All a reader's state: its place in the feed, and the read it started from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamCursor {
    at: SystemTime,
    seq: i64,
    floor: i64,
}

/// What happened to a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RowChange {
    Insert,
    Delete,
}

impl RowChange {
    fn name(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Delete => "delete",
        }
    }
}

/// Which rows of a task's file it delivers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum TaskRows {
    /// Those its vector leaves.
    Live,
    /// Those its vector holds and this one, the vector before, does not.
    DeletedSince(Option<TaskVector>),
}

/// One file's part of a step: it travels, for an engine to hand to a worker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamTask {
    pub seq: i64,
    pub committed_at: SystemTime,
    pub change: RowChange,
    pub rows: TaskRows,
    pub file: ScanTask,
}

/// What a step found: every file of the commits it took, and the cursor past them. A reader keeps the cursor once it dealt
/// with all of its tasks.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamStep {
    pub tasks: Vec<StreamTask>,
    pub cursor: StreamCursor,
}

/// A reader of a table's changes on a ref.
#[derive(Debug, Clone)]
pub struct TableStream {
    catalog: Catalog,
    branch: Ref,
    table: Table,
    schema: SchemaRef,
    schema_seq: i64,
    start: Start,
    /// The time it follows from and the sequence of the read as of it, when it was given one.
    from: Option<(SystemTime, i64)>,
    cursor: Option<StreamCursor>,
    /// The last commit of the table it took, or the read it started from.
    position: Option<i64>,
    /// The time and sequence its first step was read at.
    point: Option<(SystemTime, i64)>,
}

impl Ref {
    /// A reader of `table` on this branch, from now or, read as of a time, from that time (CHG-5): it reads the table as
    /// it was then, whichever handle of it is given, once that time is a second past. A ref with a parent is refused: a
    /// merge changes what it inherits with no snapshot of it, so the feed would not say (CHG-3).
    pub async fn stream(&self, table: &Table, start: Start) -> Result<TableStream> {
        let from = self.time();
        if from.is_some() && matches!(start, Start::Cursor(_) | Start::After(_)) {
            return Err(Error::new(AmbiguousChangeFeedStart::new(table.name())));
        }
        // A sequence has no time to follow the feed from; a time does.
        let branch = if from.is_some() { self.latest() } else { self.clone() };
        branch.writable()?;
        let catalog = self.catalog();
        let refs = catalog.describe_refs().await?;
        if refs.iter().any(|r| r.ref_id == self.id() && r.parent.is_some()) {
            return Err(Error::new(UnsupportedChangeFeedOnChildBranch::new(self.name())));
        }
        let (table, from) = match from {
            Some(time) => {
                let seq = seq_as_of(&branch, table, time).await?;
                (branch.table_at(table, seq).await?, Some((time, seq)))
            }
            None => (table.clone(), None),
        };
        let table = &table;
        let head = table
            .snapshot_id()
            .ok_or_else(|| Error::new(TableSnapshotNotFound::new(table.name(), self.name()).no_snapshot()))?;
        let schema_seq = schema_seq(catalog, table, head).await?;
        let schema = change_schema(table.schema());
        let (cursor, position) = match &start {
            Start::Cursor(cursor) => (Some(cursor.clone()), None),
            Start::After(seq) => (Some(cursor_after(&branch, table, *seq).await?), Some(*seq)),
            _ => (None, None),
        };
        Ok(TableStream {
            catalog: catalog.clone(),
            branch,
            table: table.clone(),
            schema,
            schema_seq,
            start,
            from,
            cursor,
            position,
            point: None,
        })
    }
}

/// The rows of a range of a table's commits (CHG-2, CHG-3): which files to open is found once, and they are read each
/// time they are asked for, from the same files. A value: the table and its tasks, which are all its reading takes, so
/// that it travels, and is read where no catalog is.
#[derive(Debug, Clone)]
pub struct TableChanges {
    table: Table,
    schema: SchemaRef,
    tasks: Vec<StreamTask>,
}

impl TableChanges {
    /// The changes `tasks` hold of `table`, as `Ref::changes` found them.
    pub fn new(table: Table, tasks: Vec<StreamTask>) -> Self {
        Self {
            schema: change_schema(table.schema()),
            table,
            tasks,
        }
    }

    /// The table as the changes read it.
    pub fn table(&self) -> &Table {
        &self.table
    }

    /// The files to open, commit after commit.
    pub fn tasks(&self) -> &[StreamTask] {
        &self.tasks
    }

    /// The table's columns, then `_change_type`, `_commit_seq` and `_commit_timestamp`.
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Its rows, commit after commit.
    pub fn read(&self, storage: &Storage) -> BoxStream<'static, Result<RecordBatch>> {
        let opened: Vec<_> = self
            .tasks
            .iter()
            .map(|task| open_change(&self.table, &self.schema, task.clone(), storage))
            .collect();
        stream::iter(opened).flatten().boxed()
    }
}

/// The schema of a table's changes: its columns, then `_change_type`, `_commit_seq` and `_commit_timestamp`.
fn change_schema(columns: &SchemaRef) -> SchemaRef {
    let mut fields = columns.fields().to_vec();
    fields.push(Arc::new(ArrowField::new(CHANGE_TYPE, DataType::Utf8, false)));
    fields.push(Arc::new(ArrowField::new(COMMIT_SEQ, DataType::Int64, false)));
    fields.push(Arc::new(ArrowField::new(
        COMMIT_TIMESTAMP,
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        false,
    )));
    Arc::new(Schema::new(fields))
}

/// The batches of one task of `table`'s changes, under `schema`: its file's rows, the live ones or those deleted since,
/// each with its change, commit and time. It takes no catalog: the task names the file, and storage holds its vectors.
fn open_change(
    table: &Table,
    schema: &SchemaRef,
    task: StreamTask,
    storage: &Storage,
) -> BoxStream<'static, Result<RecordBatch>> {
    let (table, schema, storage) = (table.clone(), schema.clone(), storage.clone());
    let StreamTask {
        seq,
        committed_at,
        change,
        rows,
        file,
    } = task;
    stream::once(async move {
        let batches = match rows {
            TaskRows::Live => open_whole(&table, file, None, &storage),
            TaskRows::DeletedSince(before) => {
                let rows = deleted_since(&file, before.as_ref(), &storage).await?;
                open_whole(&table, ScanTask { vector: None, ..file }, Some(rows), &storage)
            }
        };
        Ok::<_, Error>(batches)
    })
    .try_flatten()
    .map(move |batch| with_change(&schema, &batch?, change, seq, committed_at))
    .boxed()
}

impl Ref {
    /// The commits of `table` after `after` and up to `until`, both commit sequences, or up to the last one a second
    /// old (CHG-1): chained, `(a, b]` then `(b, c]` take each commit once.
    pub async fn changes(&self, table: &Table, after: i64, until: Option<i64>) -> Result<TableChanges> {
        if let Some(until) = until.filter(|until| *until < after) {
            return Err(Error::new(InvalidChangeFeedRange::new(table.name(), after, until)));
        }
        let mut stream = self.stream(table, Start::After(after)).await?;
        let mut tasks = Vec::new();
        'steps: while let Some(step) = stream.next().await? {
            for task in step.tasks {
                if until.is_some_and(|until| task.seq > until) {
                    break 'steps;
                }
                tasks.push(task);
            }
            if until.is_some_and(|until| stream.position() >= Some(until)) {
                break;
            }
        }
        Ok(TableChanges::new(stream.table.clone(), tasks))
    }
}

/// A cursor past commit `seq` of `table`: the feed from the time of the snapshot a read at `seq` sees, leaving out every
/// commit of the table at or below `seq`. The commits of a `(ref, table)` land in sequence order (TT-2), so each one
/// after `seq` comes after that time in the feed (CHG-1).
async fn cursor_after(branch: &Ref, table: &Table, seq: i64) -> Result<StreamCursor> {
    let catalog = branch.catalog();
    let (_, stable) = catalog.stable_point().await?;
    if seq > stable {
        return Err(Error::new(SequenceOutOfRange::new(
            table.name(),
            seq,
            stable,
            seq.to_string(),
        )));
    }
    let at = repeat!(catalog, session => {
        let p = catalog.protocol();
        let snapshot = p.snapshot_at(&session, branch.id(), table.id(), Some(seq)).await?;
        let snapshot = snapshot.ok_or_else(|| {
            Error::new(
                TableSnapshotNotFound::new(table.name(), branch.name())
                    .seq(seq)
                    .before_creation(),
            )
        })?;
        p.commit_time(&session, snapshot).await
    })?;
    Ok(StreamCursor { at, seq: 0, floor: seq })
}

impl TableStream {
    /// What its rows look like.
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// This stream as it was before its first step, at the point that step was read at: its first step again, the same
    /// read and the same rows, then what came after it. None before its first step, or for one that went on from a
    /// cursor or a commit, which has no first read.
    pub fn restart(&self) -> Option<TableStream> {
        let point = self.point?;
        Some(TableStream {
            from: Some(point),
            cursor: None,
            position: None,
            ..self.clone()
        })
    }

    /// The table as it reads it: its definition is what its rows look like.
    pub fn table(&self) -> &Table {
        &self.table
    }

    /// Where the reader is, once it took a step.
    pub fn cursor(&self) -> Option<&StreamCursor> {
        self.cursor.as_ref()
    }

    /// The commit of the table a reader that dealt with every step so far goes on after, with [`Start::After`]: the
    /// last one it took, or the read it started from. Unknown from a cursor until it takes a commit of the table.
    pub fn position(&self) -> Option<i64> {
        self.position
    }

    /// What is new, or nothing yet. It does not wait: a caller asks again when it wants to.
    pub async fn next(&mut self) -> Result<Option<StreamStep>> {
        match self.cursor.clone() {
            None => self.begin().await.map(Some),
            Some(cursor) => self.tail(cursor).await,
        }
    }

    /// The batches of one of a step's tasks.
    pub fn open(&self, task: StreamTask, storage: &Storage) -> BoxStream<'static, Result<RecordBatch>> {
        open_change(&self.table, &self.schema, task, storage)
    }

    /// CHG-4 and CHG-5: the read at a stream point or as of a time, and a cursor for the feed from that time.
    async fn begin(&mut self) -> Result<StreamStep> {
        let (at, seq) = match self.from {
            Some(from) => from,
            None => self.point().await?,
        };
        let cursor = StreamCursor { at, seq: 0, floor: seq };
        let tasks = match self.start {
            Start::Snapshot => {
                let read = self.branch.table_at(&self.table, seq).await?;
                let files: Vec<ScanTask> = Scan::new(&self.catalog, &read).plan().await?.try_collect().await?;
                let task = |file| StreamTask {
                    seq,
                    committed_at: at,
                    change: RowChange::Insert,
                    rows: TaskRows::Live,
                    file,
                };
                files.into_iter().map(task).collect()
            }
            _ => Vec::new(),
        };
        (self.cursor, self.position, self.point) = (Some(cursor.clone()), Some(seq), Some((at, seq)));
        Ok(StreamStep { tasks, cursor })
    }

    /// A stream point, once its sequence is stable (VIS-11).
    async fn point(&self) -> Result<(SystemTime, i64)> {
        self.catalog.stable_point().await
    }

    /// The commits after the cursor, each one whole, as a step of its tasks.
    async fn tail(&mut self, cursor: StreamCursor) -> Result<Option<StreamStep>> {
        let mut window = self.catalog.window();
        loop {
            match self.tail_once(cursor.clone()).await {
                // A step that failed left the reader where it was.
                Err(e) if lost(&e) && window.again().await => {}
                step => return step,
            }
        }
    }

    async fn tail_once(&mut self, mut cursor: StreamCursor) -> Result<Option<StreamStep>> {
        let session = self.catalog.session().await?;
        let p = self.catalog.protocol();
        let (id, table_id) = (self.branch.id(), self.table.id());
        let feed = p
            .changes(
                &session,
                Some((cursor.at, cursor.seq)),
                Some(FEED_BATCH),
                Some(table_id),
            )
            .await?;
        if feed.is_empty() {
            return Ok(None);
        }

        // CHG-1: the feed says nothing of what collection took, so a reader that fell behind asks.
        let position = cursor.seq.max(cursor.floor);
        let floor = p.retention_floor(&session, id).await?;
        if position < floor {
            let current = p.snapshot_at(&session, id, table_id, Some(floor)).await?;
            if current.is_some_and(|s| s > position) {
                return Err(Error::new(
                    PointExpired::new(self.branch.name())
                        .table(self.table.name())
                        .position(position)
                        .expected(floor.to_string())
                        .cursor(),
                ));
            }
        }

        let ours = |seq: i64, ref_id: i32| ref_id == id && seq > cursor.floor;
        let last = feed.iter().rev().find(|c| ours(c.commit_seq, c.ref_id));
        if let Some(last) = last
            && schema_seq(&self.catalog, &self.table, last.commit_seq).await? > self.schema_seq
        {
            return Err(Error::new(UnsupportedChangeFeedColumnChange::new(self.table.name())));
        }

        let (mut tasks, mut position) = (Vec::new(), self.position);
        for commit in feed {
            cursor.at = commit.committed_at;
            cursor.seq = commit.commit_seq;
            if commit.ref_id != id || commit.commit_seq <= cursor.floor {
                continue;
            }
            // The feed of one table gives only its commits (CHG-1), so this one is taken, rows or not.
            position = Some(commit.commit_seq);
            // CMT-11: a replace changes no row.
            if commit.operation == "replace" {
                continue;
            }
            let changes = p.commit_changes(&session, id, table_id, commit.commit_seq).await?;
            for change in changes {
                tasks.push(task_of(commit.commit_seq, commit.committed_at, change)?);
            }
        }
        // Together and last: a step dropped while it was found leaves the reader where it was.
        (self.cursor, self.position) = (Some(cursor.clone()), position);
        Ok(Some(StreamStep { tasks, cursor }))
    }
}

/// CHG-5: the sequence of a read of `table` as of `time` (TT-3), once that time is a second past by the catalog's clock,
/// as TT-3 requires.
async fn seq_as_of(branch: &Ref, table: &Table, time: SystemTime) -> Result<i64> {
    let catalog = branch.catalog();
    let answered = time + Duration::from_secs(1);
    let seq = repeat!(catalog, session => {
        let p = catalog.protocol();
        loop {
            let now = p.stream_point(&session).await?.at;
            match answered.duration_since(now) {
                Ok(wait) if !wait.is_zero() => tokio::time::sleep(wait + Duration::from_millis(10)).await,
                _ => break,
            }
        }
        p.as_of_time(&session, branch.id(), table.id(), time).await
    })?;
    seq.ok_or_else(|| {
        Error::new(
            TableSnapshotNotFound::new(table.name(), branch.name())
                .time((format!("{time:?}")).to_string())
                .before_creation(),
        )
    })
}

/// The definition a snapshot of `table` was written under.
async fn schema_seq(catalog: &Catalog, table: &Table, snapshot: i64) -> Result<i64> {
    let found = catalog.ancestors(table, &[snapshot], 1, None).await?;
    let found = found.last().map(|s| s.schema_seq);
    found.ok_or_else(|| Error::new(InternalErrorLake::table_snapshot_not_found(table.name(), snapshot)))
}

/// What a file's change delivers: an added file's live rows; a removed file's rows that were live, by the vector it had;
/// and the rows a new vector took from a file that stays.
fn task_of(seq: i64, committed_at: SystemTime, c: CommitChange) -> Result<StreamTask> {
    let (before, after) = (optional_vector(&c.vector_before)?, optional_vector(&c.vector_after)?);
    let (change, rows, vector) = match c.change.as_str() {
        "added" => (RowChange::Insert, TaskRows::Live, after),
        "removed" => (RowChange::Delete, TaskRows::Live, before),
        "vector" => (RowChange::Delete, TaskRows::DeletedSince(before), after),
        other => {
            return Err(Error::new(InternalErrorLake::malformed_commit_change_with(|s| {
                s.value(other)
            })));
        }
    };
    let file = ScanTask {
        file_id: c.file_id,
        path: c.path,
        content: c.content,
        file_size: c.file_size,
        footer_size: c.footer_size,
        footer: c.footer,
        record_count: c.record_count,
        spec_id: c.spec_id,
        partition: c.partition,
        vector,
    };
    Ok(StreamTask {
        seq,
        committed_at,
        change,
        rows,
        file,
    })
}

fn optional_vector(value: &Option<Value>) -> Result<Option<TaskVector>> {
    value.as_ref().map(vector_of).transpose()
}

/// A vector as CHG-2 gives it, in JSON.
fn vector_of(v: &Value) -> Result<TaskVector> {
    let number = |key: &str| v.get(key).and_then(Value::as_i64);
    let needed = |key: &str| number(key).ok_or_else(|| Error::new(InternalErrorLake::malformed_commit_change()));
    let inline = v.get("inline").and_then(Value::as_str).map(hex).transpose()?;
    Ok(TaskVector {
        begin_seq: 0,
        path: v.get("path").and_then(Value::as_str).map(str::to_string),
        offset: number("content_offset"),
        size: needed("content_size")?,
        cardinality: needed("cardinality")?,
        inline,
    })
}

/// The bytes of a `bytea` as JSON writes it: `\x` and two digits for each.
fn hex(text: &str) -> Result<Vec<u8>> {
    let corrupt = || Error::new(InternalErrorLake::malformed_commit_change());
    let digits = text.strip_prefix("\\x").ok_or_else(corrupt)?;
    if !digits.len().is_multiple_of(2) || !digits.is_ascii() {
        return Err(corrupt());
    }
    (0..digits.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&digits[i..i + 2], 16).map_err(|_| corrupt()))
        .collect()
}

/// The rows the file's vector holds and `before` does not.
async fn deleted_since(file: &ScanTask, before: Option<&TaskVector>, storage: &Storage) -> Result<DeletionVector> {
    let after = file.vector(storage).await?.unwrap_or_default();
    let before = vector(file.file_id, before, storage).await?.unwrap_or_default();
    Ok(DeletionVector::from_positions(
        after.positions().filter(|p| !before.contains(*p)),
    ))
}

fn with_change(
    schema: &SchemaRef,
    batch: &RecordBatch,
    change: RowChange,
    seq: i64,
    committed_at: SystemTime,
) -> Result<RecordBatch> {
    let rows = batch.num_rows();
    let micros = committed_at
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_micros()).ok())
        .ok_or_else(|| Error::new(InternalErrorLake::commit_time_out_of_range(seq)))?;
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
    columns.push(Arc::new(StringArray::from(vec![change.name(); rows])));
    columns.push(Arc::new(Int64Array::from(vec![seq; rows])));
    columns.push(Arc::new(
        TimestampMicrosecondArray::from(vec![micros; rows]).with_timezone("UTC"),
    ));
    RecordBatch::try_new(schema.clone(), columns).map_err(|e| Error::new(ArrowBatchBuildFailed::new(Cause::of(e))))
}
