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

pub const CHANGE_TYPE: &str = "_change_type";
pub const COMMIT_SEQ: &str = "_commit_seq";
pub const COMMIT_TIMESTAMP: &str = "_commit_timestamp";

const FEED_BATCH: i32 = 1000;

#[derive(Debug, Clone, PartialEq)]
pub enum Start {
    Snapshot,
    Latest,
    Cursor(StreamCursor),
    After(i64),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamCursor {
    at: SystemTime,
    seq: i64,
    floor: i64,
}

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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum TaskRows {
    Live,
    DeletedSince(Option<TaskVector>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamTask {
    pub seq: i64,
    pub committed_at: SystemTime,
    pub change: RowChange,
    pub rows: TaskRows,
    pub file: ScanTask,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StreamStep {
    pub tasks: Vec<StreamTask>,
    pub cursor: StreamCursor,
}

#[derive(Debug, Clone)]
pub struct TableStream {
    catalog: Catalog,
    branch: Ref,
    table: Table,
    schema: SchemaRef,
    schema_seq: i64,
    start: Start,
    from: Option<(SystemTime, i64)>,
    cursor: Option<StreamCursor>,
    position: Option<i64>,
    point: Option<(SystemTime, i64)>,
}

impl Ref {
    pub async fn stream(&self, table: &Table, start: Start) -> Result<TableStream> {
        let from = self.time();
        if from.is_some() && matches!(start, Start::Cursor(_) | Start::After(_)) {
            return Err(Error::new(AmbiguousChangeFeedStart::new(table.name())));
        }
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

#[derive(Debug, Clone)]
pub struct TableChanges {
    table: Table,
    schema: SchemaRef,
    tasks: Vec<StreamTask>,
}

impl TableChanges {
    pub fn new(table: Table, tasks: Vec<StreamTask>) -> Self {
        Self {
            schema: change_schema(table.schema()),
            table,
            tasks,
        }
    }

    pub fn table(&self) -> &Table {
        &self.table
    }

    pub fn tasks(&self) -> &[StreamTask] {
        &self.tasks
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn read(&self, storage: &Storage) -> BoxStream<'static, Result<RecordBatch>> {
        let opened: Vec<_> = self
            .tasks
            .iter()
            .map(|task| open_change(&self.table, &self.schema, task.clone(), storage))
            .collect();
        stream::iter(opened).flatten().boxed()
    }
}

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
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn restart(&self) -> Option<TableStream> {
        let point = self.point?;
        Some(TableStream {
            from: Some(point),
            cursor: None,
            position: None,
            ..self.clone()
        })
    }

    pub fn table(&self) -> &Table {
        &self.table
    }

    pub fn cursor(&self) -> Option<&StreamCursor> {
        self.cursor.as_ref()
    }

    pub fn position(&self) -> Option<i64> {
        self.position
    }

    pub async fn next(&mut self) -> Result<Option<StreamStep>> {
        match self.cursor.clone() {
            None => self.begin().await.map(Some),
            Some(cursor) => self.tail(cursor).await,
        }
    }

    pub fn open(&self, task: StreamTask, storage: &Storage) -> BoxStream<'static, Result<RecordBatch>> {
        open_change(&self.table, &self.schema, task, storage)
    }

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

    async fn point(&self) -> Result<(SystemTime, i64)> {
        self.catalog.stable_point().await
    }

    async fn tail(&mut self, cursor: StreamCursor) -> Result<Option<StreamStep>> {
        let mut window = self.catalog.window();
        loop {
            match self.tail_once(cursor.clone()).await {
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
            position = Some(commit.commit_seq);
            if commit.operation == "replace" {
                continue;
            }
            let changes = p.commit_changes(&session, id, table_id, commit.commit_seq).await?;
            for change in changes {
                tasks.push(task_of(commit.commit_seq, commit.committed_at, change)?);
            }
        }
        (self.cursor, self.position) = (Some(cursor.clone()), position);
        Ok(Some(StreamStep { tasks, cursor }))
    }
}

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

async fn schema_seq(catalog: &Catalog, table: &Table, snapshot: i64) -> Result<i64> {
    let found = catalog.ancestors(table, &[snapshot], 1, None).await?;
    let found = found.last().map(|s| s.schema_seq);
    found.ok_or_else(|| Error::new(InternalErrorLake::table_snapshot_not_found(table.name(), snapshot)))
}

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
