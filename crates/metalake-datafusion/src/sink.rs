use std::fmt;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use datafusion::arrow::compute::kernels::cast::cast;
use datafusion::arrow::compute::{filter_record_batch, prep_null_mask_filter};
use datafusion::arrow::datatypes::{Int64Type, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::DFSchema;
use datafusion::datasource::sink::DataSink;
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, SessionState, SessionStateBuilder, TaskContext};
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::utils::conjunction;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType};
use futures_util::stream::{self, BoxStream};
use futures_util::{StreamExt, TryStreamExt};
use metalake::vectors::{Deletes, FILE_ID, POSITION};
use metalake::{Scan, ScanTask, TableWriter, WriteOptions};

use crate::catalog::external;
use crate::table::MetaTable;
use crate::{details, filters};

#[derive(Debug)]
pub(crate) struct Insert {
    pub table: MetaTable,
    pub overwrite: bool,
}

impl DisplayAs for Insert {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MetaLakeInsert: {}", self.table.table.name())
    }
}

#[async_trait]
impl DataSink for Insert {
    fn schema(&self) -> &SchemaRef {
        self.table.table.schema()
    }

    async fn write_all(&self, mut data: SendableRecordBatchStream, context: &Arc<TaskContext>) -> Result<u64> {
        let MetaTable {
            on,
            catalog,
            storage,
            table,
            ..
        } = &self.table;
        let mut writer = TableWriter::new(catalog, table, storage.clone(), WriteOptions::default())
            .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
        let mut rows = 0;
        while let Some(batch) = data.try_next().await? {
            rows += batch.num_rows() as u64;
            writer
                .write(&batch)
                .await
                .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
        }
        let files = writer
            .finish()
            .await
            .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
        let mut transaction = on.transaction().append(files);
        if self.overwrite {
            transaction = transaction
                .replaces(table)
                .await
                .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
        }
        details::commit(transaction, context)
            .await
            .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
        Ok(rows)
    }
}

#[derive(Debug)]
pub(crate) struct Selection {
    pub table: MetaTable,
    pub scan: Scan,
    pub filter: Option<Arc<dyn PhysicalExpr>>,
    #[cfg_attr(not(feature = "proto"), allow(dead_code))]
    pub filters: Vec<Expr>,
    planned: Mutex<Option<Vec<ScanTask>>>,
}

impl Selection {
    pub(crate) fn new(table: MetaTable, filters: Vec<Expr>, state: &dyn Session) -> Result<Self> {
        let scan = Scan::new(&table.catalog, &table.table).with_positions();
        let scan = filters::pruned(scan, &table.table, &filters)
            .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
        let names = DFSchema::try_from(scan.schema().clone())?;
        let filter = conjunction(filters.clone())
            .map(|f| state.create_physical_expr(f, &names))
            .transpose()?;
        Ok(Self {
            table,
            scan,
            filter,
            filters,
            planned: Mutex::default(),
        })
    }

    pub(crate) async fn measure(&self) -> Result<(u64, u64)> {
        let tasks = self.plan().await?;
        let (bytes, rows) = crate::measure::sizes(&tasks);
        *self.planned.lock().expect("planned files are only replaced") = Some(tasks);
        Ok((bytes, rows))
    }

    async fn tasks(&self) -> Result<Vec<ScanTask>> {
        if let Some(tasks) = self.planned.lock().expect("planned files are only replaced").take() {
            return Ok(tasks);
        }
        self.plan().await
    }

    async fn plan(&self) -> Result<Vec<ScanTask>> {
        self.scan
            .plan()
            .await
            .map_err(metalake_errors_transport::codec::datafusion::tunnel)?
            .try_collect()
            .await
            .map_err(external)
    }

    async fn rows(&self) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let tasks = self.tasks().await?;
        let tasks = stream::iter(tasks.into_iter().map(Ok)).boxed();
        let filter = self.filter.clone();
        let batches = self.scan.read(tasks, &self.table.storage).map(move |batch| {
            let batch = batch.map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
            let Some(filter) = &filter else {
                return Ok(batch);
            };
            let matched = filter.evaluate(&batch)?.into_array(batch.num_rows())?;
            let matched = matched.as_boolean();
            match matched.null_count() {
                0 => Ok(filter_record_batch(&batch, matched)?),
                _ => Ok(filter_record_batch(&batch, &prep_null_mask_filter(matched))?),
            }
        });
        Ok(batches.boxed())
    }
}

pub(crate) fn session(context: &TaskContext) -> SessionState {
    SessionStateBuilder::new()
        .with_config(context.session_config().clone())
        .with_runtime_env(context.runtime_env())
        .with_default_features()
        .build()
}

pub(crate) fn mark(deletes: &mut Deletes, batch: &RecordBatch) {
    let column = |name: &str| {
        batch
            .column_by_name(name)
            .expect("asked of the scan")
            .as_primitive::<Int64Type>()
    };
    for (file, position) in column(FILE_ID).values().iter().zip(column(POSITION).values()) {
        deletes.insert(*file, *position as u64);
    }
}

#[derive(Debug)]
pub(crate) struct Delete {
    pub rows: Selection,
}

impl DisplayAs for Delete {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MetaLakeDelete: {}", self.rows.table.table.name())
    }
}

#[async_trait]
impl DataSink for Delete {
    fn schema(&self) -> &SchemaRef {
        self.rows.scan.schema()
    }

    async fn write_all(&self, _: SendableRecordBatchStream, context: &Arc<TaskContext>) -> Result<u64> {
        let MetaTable { on, storage, table, .. } = &self.rows.table;
        let mut batches = self.rows.rows().await?;
        let mut deletes = Deletes::new();
        let mut rows = 0;
        while let Some(batch) = batches.try_next().await? {
            rows += batch.num_rows() as u64;
            mark(&mut deletes, &batch);
        }
        if !deletes.is_empty() {
            let transaction = on.transaction().delete(table, storage, deletes);
            details::commit(transaction, context)
                .await
                .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
        }
        Ok(rows)
    }
}

#[derive(Debug)]
pub(crate) struct Update {
    pub rows: Selection,
    pub assignments: Vec<(usize, Arc<dyn PhysicalExpr>)>,
    #[cfg_attr(not(feature = "proto"), allow(dead_code))]
    pub statement: Vec<(String, Expr)>,
}

impl Update {
    pub(crate) fn new(rows: Selection, assignments: Vec<(String, Expr)>, state: &dyn Session) -> Result<Self> {
        let names = DFSchema::try_from(rows.scan.schema().clone())?;
        let schema = rows.table.table.schema().clone();
        let physical = assignments
            .iter()
            .map(|(column, value)| {
                Ok((
                    schema.index_of(column)?,
                    state.create_physical_expr(value.clone(), &names)?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            rows,
            assignments: physical,
            statement: assignments,
        })
    }
}

impl Update {
    fn updated(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let schema = self.rows.table.table.schema();
        let mut columns: Vec<ArrayRef> = batch.columns()[..schema.fields().len()].to_vec();
        for (at, value) in &self.assignments {
            let value = value.evaluate(batch)?.into_array(batch.num_rows())?;
            columns[*at] = cast(&value, schema.field(*at).data_type())?;
        }
        Ok(RecordBatch::try_new(schema.clone(), columns)?)
    }
}

impl DisplayAs for Update {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MetaLakeUpdate: {}", self.rows.table.table.name())
    }
}

#[async_trait]
impl DataSink for Update {
    fn schema(&self) -> &SchemaRef {
        self.rows.scan.schema()
    }

    async fn write_all(&self, _: SendableRecordBatchStream, context: &Arc<TaskContext>) -> Result<u64> {
        let MetaTable {
            on,
            catalog,
            storage,
            table,
            ..
        } = &self.rows.table;
        let mut batches = self.rows.rows().await?;
        let mut writer = TableWriter::new(catalog, table, storage.clone(), WriteOptions::default())
            .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
        let mut deletes = Deletes::new();
        let mut rows = 0;
        while let Some(batch) = batches.try_next().await? {
            if batch.num_rows() == 0 {
                continue;
            }
            rows += batch.num_rows() as u64;
            mark(&mut deletes, &batch);
            writer
                .write(&self.updated(&batch)?)
                .await
                .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
        }
        let files = writer
            .finish()
            .await
            .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
        if !deletes.is_empty() {
            let transaction = on.transaction().append(files).delete(table, storage, deletes);
            details::commit(transaction, context)
                .await
                .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
        }
        Ok(rows)
    }
}
