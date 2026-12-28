use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::arrow::array::{RecordBatch, UInt32Array};
use datafusion::arrow::compute::{concat_batches, take_record_batch};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::row::{RowConverter, SortField};
use futures_util::stream;
use metalake_errors::{
    ColumnNotFound, IdempotencyVersionMismatch, MissingRowKey, StaleIdempotencyVersion, WriterColumnNotFound,
    WriterColumnsMismatch,
};

use crate::write::{Details, TablePath, Written};
use crate::{Error, Lake, Result, Session};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mode {
    Append,
    Upsert(Vec<String>),
}

#[derive(Debug, Clone)]
pub struct WriterOptions {
    pub app_id: Option<String>,
    pub mode: Mode,
    pub commit_every: Duration,
    pub max_bytes: usize,
    pub author: Option<String>,
    pub message: Option<String>,
}

impl Default for WriterOptions {
    fn default() -> Self {
        Self {
            app_id: None,
            mode: Mode::Append,
            commit_every: Duration::from_secs(1),
            max_bytes: 64 << 20,
            author: None,
            message: None,
        }
    }
}

#[derive(Debug)]
pub enum Wrote {
    Buffered,
    Committed(Written),
    Skipped,
}

pub struct Writer {
    lake: Arc<Lake>,
    session: Option<Session>,
    path: TablePath,
    options: WriterOptions,
    held: Vec<RecordBatch>,
    bytes: usize,
    since: Option<Instant>,
    version: Option<i64>,
    pending: Option<i64>,
}

impl Lake {
    pub async fn writer(self: &Arc<Self>, path: &TablePath, options: WriterOptions) -> Result<Writer> {
        let (on, table) = self.table(path).await?;
        on.writable()?;
        let session = match &options.mode {
            Mode::Append => None,
            Mode::Upsert(keys) => {
                if keys.is_empty() {
                    return Err(Error::new(MissingRowKey::new(path.to_string())));
                }
                if let Some(unknown) = keys.iter().find(|k| table.schema().column_with_name(k).is_none()) {
                    return Err(Error::new(
                        ColumnNotFound::new(unknown).table(path.to_string().to_string()),
                    ));
                }
                Some(Session::new(self).await?)
            }
        };
        let version = match &options.app_id {
            Some(app_id) => on.key_version(app_id).await?,
            None => None,
        };
        Ok(Writer {
            lake: self.clone(),
            session,
            path: path.clone(),
            options,
            held: Vec::new(),
            bytes: 0,
            since: None,
            version,
            pending: None,
        })
    }
}

impl Writer {
    pub fn version(&self) -> Option<i64> {
        self.version
    }

    pub async fn write(&mut self, batch: RecordBatch, version: Option<i64>) -> Result<Wrote> {
        match (&self.options.app_id, version) {
            (Some(_), None) => {
                return Err(Error::new(
                    IdempotencyVersionMismatch::new(format!("{version:?}")).missing_version(),
                ));
            }
            (None, Some(_)) => {
                return Err(Error::new(
                    IdempotencyVersionMismatch::new(format!("{version:?}")).unexpected_version(),
                ));
            }
            (Some(_), Some(v)) if self.version.is_some_and(|stored| v <= stored) => return Ok(Wrote::Skipped),
            (Some(_), Some(v)) if self.pending.is_some_and(|held| v < held) => {
                return Err(Error::new(StaleIdempotencyVersion::new(
                    v.to_string(),
                    self.pending.unwrap_or_default().to_string(),
                )));
            }
            _ => {}
        }
        if let Some(first) = self.held.first()
            && first.schema() != batch.schema()
        {
            return Err(Error::new(WriterColumnsMismatch::new(
                batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
                first
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
            )));
        }
        if batch.num_rows() == 0 {
            let whole = version.is_none() || version != self.pending;
            if whole
                && self.due()
                && let Some(written) = self.flush().await?
            {
                return Ok(Wrote::Committed(written));
            }
            return Ok(Wrote::Buffered);
        }
        let mut committed = None;
        if version.is_some() && version != self.pending && self.due() {
            committed = self.flush().await?;
        }
        if version.is_some() {
            self.pending = version;
        }
        self.bytes += batch.get_array_memory_size();
        self.held.push(batch);
        self.since.get_or_insert_with(Instant::now);
        if version.is_none() && self.due() {
            committed = self.flush().await?;
        }
        Ok(match committed {
            Some(written) => Wrote::Committed(written),
            None => Wrote::Buffered,
        })
    }

    fn due(&self) -> bool {
        self.bytes >= self.options.max_bytes
            || self
                .since
                .is_some_and(|since| since.elapsed() >= self.options.commit_every)
    }

    pub async fn flush(&mut self) -> Result<Option<Written>> {
        if self.held.is_empty() {
            return Ok(None);
        }
        if let Some(app_id) = &self.options.app_id {
            let stored = self.lake.key_version(&self.path.on, app_id).await?;
            if stored == self.pending && self.pending > self.version {
                return Ok(Some(self.applied_before().await?));
            }
            if stored != self.version {
                return Err(self.taken());
            }
        }
        let details = Details {
            author: self.options.author.clone(),
            message: self.options.message.clone(),
            idempotent: self.options.app_id.clone().zip(self.pending),
        };
        let given = self.held[0].schema();
        let written = match (&self.options.mode, &self.session) {
            (Mode::Upsert(keys), Some(session)) => {
                let rows = last_of_each_key(&given, &self.held, keys)?;
                let rows = stream::iter([Ok(rows)]);
                self.lake
                    .upsert(session, &self.path, &given, rows, keys, details)
                    .await?
            }
            _ => {
                let rows = stream::iter(self.held.clone().into_iter().map(Ok));
                self.lake.append(&self.path, &given, rows, details).await?
            }
        };
        if let Some(app_id) = &self.options.app_id
            && !written.applied
            && written.commit.is_some()
        {
            if self.lake.key_version(&self.path.on, app_id).await? != self.pending {
                return Err(self.taken());
            }
            return Ok(Some(self.applied_before().await?));
        }
        if written.applied {
            self.version = self.pending.or(self.version);
        }
        self.clear();
        Ok(Some(written))
    }

    async fn applied_before(&mut self) -> Result<Written> {
        let app_id = self.options.app_id.as_deref().unwrap_or_default();
        let on = self.lake.find_ref(&self.path.on).await?;
        let commit = on.commit_of_key(app_id).await?;
        let rows = self.held.iter().map(|b| b.num_rows() as u64).sum();
        self.version = self.pending;
        self.clear();
        Ok(Written {
            commit,
            rows,
            applied: false,
            inserted: 0,
            updated: 0,
        })
    }

    fn taken(&mut self) -> Error {
        self.clear();
        Error::new(metalake_errors::IdempotencyKeyTaken::new(
            [self.options.app_id.as_deref().unwrap_or_default()],
            self.path.on.to_string(),
        ))
    }

    pub async fn close(mut self) -> Result<Option<Written>> {
        self.flush().await
    }

    fn clear(&mut self) {
        self.held.clear();
        self.bytes = 0;
        self.since = None;
    }
}

fn last_of_each_key(schema: &SchemaRef, held: &[RecordBatch], keys: &[String]) -> Result<RecordBatch> {
    let all = concat_batches(schema, held).map_err(|e| {
        metalake_errors_transport::report::Report::new(metalake_errors::ArrowBatchBuildFailed::new(
            metalake_errors::Cause::of(e),
        ))
    })?;
    let columns = keys
        .iter()
        .map(|k| {
            all.column_by_name(k)
                .cloned()
                .ok_or_else(|| Error::new(WriterColumnNotFound::new(k, schema.to_string())))
        })
        .collect::<Result<Vec<_>>>()?;
    let fields = columns.iter().map(|c| SortField::new(c.data_type().clone())).collect();
    let rows = RowConverter::new(fields)
        .map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::ArrowBatchBuildFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })?
        .convert_columns(&columns)
        .map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::ArrowBatchBuildFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })?;
    let mut seen = std::collections::HashSet::new();
    let mut kept: Vec<u32> = (0..all.num_rows() as u32)
        .rev()
        .filter(|i| seen.insert(rows.row(*i as usize)))
        .collect();
    kept.reverse();
    take_record_batch(&all, &UInt32Array::from(kept)).map_err(|e| {
        metalake_errors_transport::report::Report::new(metalake_errors::ArrowBatchBuildFailed::new(
            metalake_errors::Cause::of(e),
        ))
    })
}
