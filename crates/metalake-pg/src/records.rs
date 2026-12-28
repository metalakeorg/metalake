use postgres_types::ToSql;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio_postgres::Row;
use uuid::Uuid;

pub const LATEST: i64 = 9_223_372_036_854_775_806;
pub const OPEN: i64 = i64::MAX;

#[derive(Debug, Clone, PartialEq, ToSql, Serialize, Deserialize)]
#[postgres(name = "file_add")]
pub struct FileAdd {
    pub table_id: Uuid,
    pub file_id: Option<i64>,
    pub path: Option<String>,
    pub spec_id: i32,
    pub partition: Value,
    pub sort_order_id: Option<i32>,
    pub record_count: i64,
    pub file_size: i64,
    pub footer_size: i32,
    pub first_row_id: Option<i64>,
    pub stat_field_ids: Vec<i32>,
    pub lower: Vec<Option<Vec<u8>>>,
    pub upper: Vec<Option<Vec<u8>>>,
    pub null_count: Vec<Option<i64>>,
    pub nan_count: Vec<Option<i64>>,
    pub value_count: Option<Vec<Option<i64>>>,
    pub content: Option<Vec<u8>>,
    pub footer: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, ToSql)]
#[postgres(name = "file_ref")]
pub struct FileRef {
    pub table_id: Uuid,
    pub file_id: i64,
}

#[derive(Debug, Clone, PartialEq, ToSql)]
#[postgres(name = "vector_set")]
pub struct VectorSet {
    pub table_id: Uuid,
    pub file_id: i64,
    pub base_seq: Option<i64>,
    pub path: Option<String>,
    pub content_offset: Option<i64>,
    pub content_size: i64,
    pub cardinality: i64,
    pub inline: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, ToSql)]
#[postgres(name = "table_expect")]
pub struct TableExpect {
    pub table_id: Uuid,
    pub snapshot_id: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitResult {
    pub commit_seq: i64,
    pub applied: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PlannedFile {
    pub file_id: i64,
    pub path: Option<String>,
    pub spec_id: i32,
    pub partition: Value,
    pub record_count: i64,
    pub file_size: i64,
    pub footer_size: i32,
    pub first_row_id: Option<i64>,
    pub content: Option<Vec<u8>>,
    pub footer: Option<Vec<u8>>,
    pub vector: Option<PlannedVector>,
    pub begin_seq: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ListedFile {
    pub file_id: i64,
    pub begin_seq: i64,
    pub path: Option<String>,
    pub spec_id: i32,
    pub partition: Value,
    pub record_count: i64,
    pub file_size: i64,
    pub footer_size: i32,
    pub sort_order_id: Option<i32>,
    pub stat_field_ids: Vec<i32>,
    pub lower: Vec<Option<Vec<u8>>>,
    pub upper: Vec<Option<Vec<u8>>>,
    pub null_count: Vec<Option<i64>>,
    pub nan_count: Vec<Option<i64>>,
    pub value_count: Option<Vec<Option<i64>>>,
    pub content: Option<Vec<u8>>,
    pub vector: Option<PlannedVector>,
}

impl ListedFile {
    pub(crate) fn from_row(row: &Row) -> Self {
        Self {
            file_id: row.get("file_id"),
            begin_seq: row.get("begin_seq"),
            path: row.get("path"),
            spec_id: row.get("spec_id"),
            partition: row.get("partition"),
            record_count: row.get("record_count"),
            file_size: row.get("file_size"),
            footer_size: row.get("footer_size"),
            sort_order_id: row.get("sort_order_id"),
            stat_field_ids: row.get("stat_field_ids"),
            lower: row.get("lower"),
            upper: row.get("upper"),
            null_count: row.get("null_count"),
            nan_count: row.get("nan_count"),
            value_count: row.get("value_count"),
            content: row.get("content"),
            vector: PlannedVector::from_row(row),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PlannedVector {
    pub begin_seq: i64,
    pub path: Option<String>,
    pub offset: Option<i64>,
    pub size: i64,
    pub cardinality: i64,
    pub inline: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamPoint {
    pub at: std::time::SystemTime,
    pub seq: i64,
    pub horizon: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FeedCommit {
    pub commit_seq: i64,
    pub ref_id: i32,
    pub committed_at: std::time::SystemTime,
    pub operation: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FileChange {
    pub change: String,
    pub file_id: i64,
    pub path: Option<String>,
    pub vector_before: Option<Value>,
    pub vector_after: Option<Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CommitChange {
    pub change: String,
    pub file_id: i64,
    pub path: Option<String>,
    pub spec_id: i32,
    pub partition: Value,
    pub record_count: i64,
    pub file_size: i64,
    pub footer_size: i32,
    pub first_row_id: Option<i64>,
    pub content: Option<Vec<u8>>,
    pub footer: Option<Vec<u8>>,
    pub vector_before: Option<Value>,
    pub vector_after: Option<Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StablePoint {
    pub seq: i64,
    pub horizon: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableName {
    pub table_id: Uuid,
    pub namespace: Vec<String>,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableAsOf {
    pub table_id: Uuid,
    pub namespace: Vec<String>,
    pub name: String,
    pub seq: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableLatest {
    pub ref_id: i32,
    pub table_id: Uuid,
    pub namespace: Vec<String>,
    pub name: String,
    pub seq: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitEntry {
    pub commit_seq: i64,
    pub committed_at: Option<String>,
    pub author: Option<String>,
    pub operation: String,
    pub message: Option<String>,
}

impl CommitEntry {
    pub(crate) fn from_row(row: &Row) -> Self {
        Self {
            commit_seq: row.get("commit_seq"),
            committed_at: row.get("committed_at"),
            author: row.get("author"),
            operation: row.get("operation"),
            message: row.get("message"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotEntry {
    pub snapshot_id: i64,
    pub parent_snapshot_id: Option<i64>,
    pub operation: Option<String>,
    pub committed_at: Option<String>,
}

impl SnapshotEntry {
    pub(crate) fn from_row(row: &Row) -> Self {
        Self {
            snapshot_id: row.get("snapshot_id"),
            parent_snapshot_id: row.get("parent_snapshot_id"),
            operation: row.get("operation"),
            committed_at: row.get("committed_at"),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TableSnapshot {
    pub snapshot_id: i64,
    pub parent_snapshot_id: Option<i64>,
    pub ref_name: String,
    pub schema_seq: i64,
    pub summary: Value,
    pub timestamp_ms: Option<i64>,
}

impl TableSnapshot {
    pub(crate) fn from_row(row: &Row) -> Self {
        Self {
            snapshot_id: row.get("snapshot_id"),
            parent_snapshot_id: row.get("parent_snapshot_id"),
            ref_name: row.get("ref"),
            schema_seq: row.get("schema_seq"),
            summary: row.get("summary"),
            timestamp_ms: row.get("timestamp_ms"),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct NamespaceRow {
    pub namespace: Vec<String>,
    pub properties: Value,
}

impl NamespaceRow {
    pub(crate) fn from_row(row: &Row) -> Self {
        Self {
            namespace: row.get("namespace"),
            properties: row.get("properties"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefRow {
    pub ref_id: i32,
    pub name: String,
    pub kind: String,
    pub protected: bool,
    pub parent: Option<String>,
    pub fork_seq: Option<i64>,
    pub created_seq: i64,
}

impl RefRow {
    pub(crate) fn from_row(row: &Row) -> Self {
        Self {
            ref_id: row.get("ref_id"),
            name: row.get("name"),
            kind: row.get("kind"),
            protected: row.get("protected"),
            parent: row.get("parent"),
            fork_seq: row.get("fork_seq"),
            created_seq: row.get("created_seq"),
        }
    }
}

impl PlannedFile {
    pub(crate) fn from_row(row: &Row) -> Self {
        Self {
            file_id: row.get("file_id"),
            path: row.get("path"),
            spec_id: row.get("spec_id"),
            partition: row.get("partition"),
            record_count: row.get("record_count"),
            file_size: row.get("file_size"),
            footer_size: row.get("footer_size"),
            first_row_id: row.get("first_row_id"),
            content: row.get("content"),
            footer: row.get("footer"),
            vector: PlannedVector::from_row(row),
            begin_seq: row.get("begin_seq"),
        }
    }
}

impl PlannedVector {
    fn from_row(row: &Row) -> Option<Self> {
        row.get::<_, Option<i64>>("vector_begin_seq").map(|begin_seq| Self {
            begin_seq,
            path: row.get("vector_path"),
            offset: row.get("vector_offset"),
            size: row.get("vector_size"),
            cardinality: row.get("vector_cardinality"),
            inline: row.get("vector_inline"),
        })
    }
}

impl FeedCommit {
    pub(crate) fn from_row(row: &Row) -> Self {
        Self {
            commit_seq: row.get("commit_seq"),
            ref_id: row.get("ref_id"),
            committed_at: row.get("committed_at"),
            operation: row.get("operation"),
        }
    }
}

impl CommitChange {
    pub(crate) fn from_row(row: &Row) -> Self {
        Self {
            change: row.get("change"),
            file_id: row.get("file_id"),
            path: row.get("path"),
            spec_id: row.get("spec_id"),
            partition: row.get("partition"),
            record_count: row.get("record_count"),
            file_size: row.get("file_size"),
            footer_size: row.get("footer_size"),
            first_row_id: row.get("first_row_id"),
            content: row.get("content"),
            footer: row.get("footer"),
            vector_before: row.get("vector_before"),
            vector_after: row.get("vector_after"),
        }
    }
}

impl FileChange {
    pub(crate) fn from_row(row: &Row) -> Self {
        Self {
            change: row.get("change"),
            file_id: row.get("file_id"),
            path: row.get("path"),
            vector_before: row.get("vector_before"),
            vector_after: row.get("vector_after"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemotePathRow {
    pub id: Uuid,
    pub name: String,
    pub url: String,
    pub credential: String,
    pub created_seq: i64,
}

impl RemotePathRow {
    pub(crate) fn from_row(row: &Row) -> Self {
        Self {
            id: row.get("id"),
            name: row.get("name"),
            url: row.get("url"),
            credential: row.get("credential"),
            created_seq: row.get("created_seq"),
        }
    }
}
