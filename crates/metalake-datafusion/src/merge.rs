use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch, new_null_array};
use datafusion::arrow::compute::kernels::boolean::{and, not};
use datafusion::arrow::compute::kernels::cast::cast;
use datafusion::arrow::compute::{filter_record_batch, is_not_null, prep_null_mask_filter};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::catalog::default_table_source::provider_as_source;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{Column, DFSchema, DFSchemaRef, JoinType, TableReference};
use datafusion::datasource::TableType;
use datafusion::datasource::sink::DataSink;
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::dml::{MergeIntoAction, MergeIntoClause, MergeIntoClauseKind};
use datafusion::logical_expr::{Expr, LogicalPlanBuilder, col, lit};
use datafusion::parquet::arrow::RowNumber;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::execution_plan::execute_stream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan};
use futures_util::{TryStreamExt, stream};
use metalake::vectors::{Deletes, FILE_ID, POSITION};
use metalake::{Scan, TableWriter, WriteOptions};
use metalake_errors::MergeCardinalityViolation;
use metalake_errors_transport::{codec::datafusion::tunnel, report::Report};

use crate::details;
use crate::sink::{mark, session};
use crate::table::{MetaTable, no_input};

const FROM_SOURCE: &str = "_metalake_from_source";

#[derive(Debug)]
struct Positioned {
    table: MetaTable,
    schema: SchemaRef,
}

impl Positioned {
    fn new(table: &MetaTable) -> Self {
        let columns = table.table.schema().fields().iter().cloned();
        let file = Arc::new(Field::new(FILE_ID, DataType::Int64, false));
        let position = Field::new(POSITION, DataType::Int64, false).with_extension_type(RowNumber);
        let fields: Vec<FieldRef> = columns.chain([file, Arc::new(position)]).collect();
        Self {
            table: table.clone(),
            schema: Arc::new(Schema::new(fields)),
        }
    }
}

#[async_trait]
impl TableProvider for Positioned {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (table, read) = (&self.table, &self.table.table);
        let scan = Scan::new(&table.catalog, read);
        table
            .read(state, read, scan, projection, limit, Some(&self.schema))
            .await
    }
}

#[derive(Debug)]
struct Source {
    plan: Arc<dyn ExecutionPlan>,
    schema: SchemaRef,
}

impl PartitionStream for Source {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, context: Arc<TaskContext>) -> SendableRecordBatchStream {
        let plan = self.plan.clone();
        let batches = stream::once(async move { execute_stream(plan, context) }).try_flatten();
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Matched,
    NotMatched,
    NotMatchedBySource,
}

#[derive(Debug)]
enum Action {
    Update(Vec<(usize, Arc<dyn PhysicalExpr>)>),
    Delete,
    Insert(Vec<(usize, Arc<dyn PhysicalExpr>)>),
}

#[derive(Debug)]
struct Clause {
    kind: Kind,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    action: Action,
}

pub(crate) async fn plan(
    table: &MetaTable,
    state: &dyn Session,
    source: Arc<dyn ExecutionPlan>,
    combined: DFSchemaRef,
    on: Expr,
    clauses: Vec<MergeIntoClause>,
) -> Result<Arc<dyn ExecutionPlan>> {
    table
        .on
        .writable()
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
    let schema = table.table.schema().clone();
    let sink = Merge::new(table.clone(), source, combined, on, clauses, state)?;
    Ok(no_input(schema, sink))
}

fn qualifier(schema: &DFSchema, at: usize) -> TableReference {
    let (qualifier, _) = schema.qualified_field(at);
    qualifier.cloned().unwrap_or_else(|| TableReference::bare("source"))
}

fn physical(clause: MergeIntoClause, schema: &SchemaRef, state: &dyn Session, combined: &DFSchema) -> Result<Clause> {
    let kind = match clause.kind.canonical() {
        MergeIntoClauseKind::Matched => Kind::Matched,
        MergeIntoClauseKind::NotMatchedBySource => Kind::NotMatchedBySource,
        _ => Kind::NotMatched,
    };
    let expression = |e: Expr| state.create_physical_expr(e, combined);
    let predicate = clause.predicate.map(expression).transpose()?;
    let assigned = |(column, value): (String, Expr)| Ok((schema.index_of(&column)?, expression(value)?));
    let action = match clause.action {
        MergeIntoAction::Delete => Action::Delete,
        MergeIntoAction::Update(assignments) => {
            let assignments = assignments.into_iter().map(assigned);
            Action::Update(assignments.collect::<Result<_>>()?)
        }
        MergeIntoAction::Insert { columns, values } => {
            let columns = match columns.is_empty() {
                true => schema.fields().iter().map(|f| f.name().clone()).collect(),
                false => columns,
            };
            let values = columns.into_iter().zip(values).map(assigned);
            Action::Insert(values.collect::<Result<_>>()?)
        }
    };
    Ok(Clause {
        kind,
        predicate,
        action,
    })
}

#[derive(Debug)]
pub(crate) struct Merge {
    pub table: MetaTable,
    pub source: Arc<dyn ExecutionPlan>,
    pub combined: DFSchemaRef,
    pub on: Expr,
    #[cfg_attr(not(feature = "proto"), allow(dead_code))]
    pub statement: Vec<MergeIntoClause>,
    view: SchemaRef,
    columns: usize,
    clauses: Vec<Clause>,
    inserts: bool,
}

impl Merge {
    pub(crate) fn new(
        table: MetaTable,
        source: Arc<dyn ExecutionPlan>,
        combined: DFSchemaRef,
        on: Expr,
        statement: Vec<MergeIntoClause>,
        state: &dyn Session,
    ) -> Result<Self> {
        let schema = table.table.schema().clone();
        let clauses = statement
            .iter()
            .cloned()
            .map(|clause| physical(clause, &schema, state, &combined))
            .collect::<Result<Vec<_>>>()?;
        let inserts = clauses.iter().any(|c| matches!(c.action, Action::Insert(_)));
        let fields = combined.fields().iter().map(|f| f.as_ref().clone().with_nullable(true));
        let view = Arc::new(Schema::new(fields.collect::<Vec<Field>>()));
        Ok(Self {
            columns: schema.fields().len(),
            table,
            source,
            combined,
            on,
            statement,
            view,
            clauses,
            inserts,
        })
    }

    async fn joined(&self, context: &TaskContext) -> Result<Arc<dyn ExecutionPlan>> {
        let source_schema = self.source.schema();
        let right = Source {
            plan: self.source.clone(),
            schema: source_schema.clone(),
        };
        let right = StreamingTable::try_new(source_schema.clone(), vec![Arc::new(right)])?;
        let source_name = qualifier(&self.combined, self.columns);
        let marked = source_schema
            .fields()
            .iter()
            .map(|f| col(Column::new(Some(source_name.clone()), f.name())))
            .chain([lit(true).alias(FROM_SOURCE)]);
        let left = LogicalPlanBuilder::scan(source_name.clone(), provider_as_source(Arc::new(right)), None)?
            .project(marked)?;
        let rows = provider_as_source(Arc::new(Positioned::new(&self.table)));
        let rows = LogicalPlanBuilder::scan(qualifier(&self.combined, 0), rows, None)?.build()?;
        let join = match self.clauses.iter().any(|c| c.kind == Kind::NotMatchedBySource) {
            true => JoinType::Full,
            false => JoinType::Left,
        };
        let joined = left.join_on(rows, join, [self.on.clone()])?.build()?;
        let mut planner = session(context);
        planner.config_mut().options_mut().optimizer.repartition_joins = false;
        planner.create_physical_plan(&joined).await
    }

    fn view(&self, joined: &RecordBatch) -> Result<RecordBatch> {
        let sources = self.view.fields().len() - self.columns;
        let source = joined.columns()[..sources].iter();
        let table = joined.columns()[sources + 1..sources + 1 + self.columns].iter();
        Ok(RecordBatch::try_new(
            self.view.clone(),
            table.chain(source).cloned().collect(),
        )?)
    }

    fn row(&self, view: &RecordBatch, base: bool, assigned: &[(usize, Arc<dyn PhysicalExpr>)]) -> Result<RecordBatch> {
        let schema = self.table.table.schema();
        let rows = view.num_rows();
        let mut columns: Vec<ArrayRef> = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(at, field)| match base {
                true => view.column(at).clone(),
                false => new_null_array(field.data_type(), rows),
            })
            .collect();
        for (at, value) in assigned {
            let value = value.evaluate(view)?.into_array(rows)?;
            columns[*at] = cast(&value, schema.field(*at).data_type())?;
        }
        Ok(RecordBatch::try_new(schema.clone(), columns)?)
    }
}

fn holds(array: &ArrayRef) -> BooleanArray {
    let array = array.as_boolean();
    match array.null_count() {
        0 => array.clone(),
        _ => prep_null_mask_filter(array),
    }
}

impl DisplayAs for Merge {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MetaLakeMerge: {}", self.table.table.name())
    }
}

#[async_trait]
impl DataSink for Merge {
    fn schema(&self) -> &SchemaRef {
        self.table.table.schema()
    }

    async fn write_all(&self, _: SendableRecordBatchStream, context: &Arc<TaskContext>) -> Result<u64> {
        let MetaTable {
            on,
            catalog,
            storage,
            table,
            ..
        } = &self.table;
        let mut joined = execute_stream(self.joined(context).await?, context.clone())?;
        let mut writer = TableWriter::new(catalog, table, storage.clone(), WriteOptions::default())
            .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
        let mut deletes = Deletes::new();
        let (mut affected, mut marked) = (0, 0);
        while let Some(batch) = joined.try_next().await? {
            let view = self.view(&batch)?;
            let column = |name: &str| batch.column_by_name(name).expect("asked of the join");
            let in_table = is_not_null(column(FILE_ID))?;
            let in_source = is_not_null(column(FROM_SOURCE))?;
            let mut pending = BooleanArray::from(vec![true; batch.num_rows()]);
            for clause in &self.clauses {
                let kind = match clause.kind {
                    Kind::Matched => and(&in_table, &in_source)?,
                    Kind::NotMatched => not(&in_table)?,
                    Kind::NotMatchedBySource => not(&in_source)?,
                };
                let mut fires = and(&pending, &kind)?;
                if let Some(predicate) = &clause.predicate {
                    let holding = predicate.evaluate(&view)?.into_array(view.num_rows())?;
                    fires = and(&fires, &holds(&holding))?;
                }
                pending = and(&pending, &not(&fires)?)?;
                let rows = filter_record_batch(&view, &fires)?;
                if rows.num_rows() == 0 {
                    continue;
                }
                affected += rows.num_rows() as u64;
                if !matches!(clause.action, Action::Insert(_)) {
                    marked += rows.num_rows() as u64;
                    mark(&mut deletes, &filter_record_batch(&batch, &fires)?);
                }
                match &clause.action {
                    Action::Delete => {}
                    Action::Update(assigned) => {
                        writer
                            .write(&self.row(&rows, true, assigned)?)
                            .await
                            .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
                    }
                    Action::Insert(assigned) => {
                        writer
                            .write(&self.row(&rows, false, assigned)?)
                            .await
                            .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
                    }
                }
            }
        }
        let distinct: u64 = deletes.files().values().map(|v| v.cardinality()).sum();
        if distinct != marked {
            return Err(tunnel(Report::new(MergeCardinalityViolation::new(table.name()))));
        }
        let files = writer
            .finish()
            .await
            .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
        if !deletes.is_empty() || !files.is_empty() {
            let mut transaction = on.transaction().append(files).delete(table, storage, deletes);
            if self.inserts {
                transaction = transaction.expect_unchanged(table);
            }
            details::commit(transaction, context)
                .await
                .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
            details::merged(context, affected - marked, marked);
        }
        Ok(affected)
    }
}
