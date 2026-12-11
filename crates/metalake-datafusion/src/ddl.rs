//! `create schema`, `create table` and `alter table`, as commits. DataFusion registers what a statement creates through synchronous
//! calls that hand it a table in memory, which a protocol in Postgres cannot answer, so these statements are taken from
//! the plan before it runs: what a statement asks and this cannot do is refused, never dropped in silence.

use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType as ArrowType, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
};
use datafusion::common::TableReference;
use datafusion::error::Result as DataFusionResult;
use datafusion::logical_expr::{CreateMemoryTable, LogicalPlan};
use datafusion::physical_plan::execute_stream;
use datafusion::prelude::SessionContext;
use datafusion::sql::planner::object_name_to_table_reference;
use datafusion::sql::sqlparser::ast::{
    AlterColumnOperation, AlterTable, AlterTableOperation, ColumnOption, DataType, Expr, Ident, RenameTableNameKind,
};
use futures_util::TryStreamExt;
use metalake::{Catalog, NewTable, Ref, Storage, TableChange, TablePath, TableWriter, Transaction, WriteOptions};
use metalake_errors::{CannotSetColumnNotNull, InvalidColumnDefault, UnsupportedTableClause};
use metalake_errors_transport::{codec::datafusion::tunnel, report::Report};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::catalog::external;
use crate::details;

/// What a statement that writes rows writes them with: the session that runs its query, and the lake's catalog and
/// storage.
pub(crate) struct Writing<'a> {
    pub context: &'a SessionContext,
    pub catalog: &'a Catalog,
    pub storage: &'a Storage,
}

/// Creates a namespace on `on`, with each level above it that `on` lacks, in one commit (NS-2): `ventas.eu` makes the
/// catalog `ventas` too, if it is not there (I7). With `if not exists`, a namespace `on` has is passed over: no commit,
/// as `create table if not exists` passes over a table.
pub(crate) async fn create_schema(on: &Ref, namespace: &[String], if_not_exists: bool) -> DataFusionResult<()> {
    on.writable()
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
    let there: Vec<Vec<String>> = on
        .namespaces()
        .await
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)?
        .into_iter()
        .map(|row| row.namespace)
        .collect();
    if if_not_exists && there.iter().any(|seen| seen.as_slice() == namespace) {
        return Ok(());
    }
    let mut transaction = on.transaction();
    for depth in 1..=namespace.len() {
        let levels = &namespace[..depth];
        if depth < namespace.len() && there.iter().any(|seen| seen.as_slice() == levels) {
            continue;
        }
        let levels: Vec<&str> = levels.iter().map(String::as_str).collect();
        transaction = transaction.create_namespace(&levels);
    }
    transaction
        .commit()
        .await
        .map(|_| ())
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)
}

/// Creates the table a statement declares, in `namespace` of `on`: by its columns, or by a query's, with its rows. One
/// commit makes the table and what the query gave, or neither.
pub(crate) async fn create_table(
    on: &Ref,
    namespace: &[&str],
    name: &str,
    create: &CreateMemoryTable,
    writing: Writing<'_>,
) -> DataFusionResult<()> {
    let refusal = match create {
        c if c.or_replace => Some("create or replace table"),
        c if c.temporary => Some("create temporary table"),
        c if !c.constraints.is_empty() => Some("a constraint: a table has no key"),
        c if !c.column_defaults.is_empty() => Some("a column default"),
        _ => None,
    };
    if let Some(what) = refusal {
        return Err(tunnel(Report::new(UnsupportedTableClause::new(name).clause(what))));
    }
    on.writable()
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
    if create.if_not_exists {
        match on.table(namespace, name).await {
            Ok(_) => return Ok(()),
            Err(e) if e.is("TABLE_NOT_FOUND") => {}
            Err(e) => return Err(external(e)),
        }
    }
    let schema = create.input.schema().as_arrow();
    let (tx, id) = on
        .transaction()
        .create_table(NewTable {
            namespace,
            name,
            schema,
            location: None,
            cluster_key: vec![],
            partitioning: vec![],
            properties: vec![],
        })
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
    let selects = !matches!(create.input.as_ref(), LogicalPlan::EmptyRelation(e) if !e.produce_one_row);
    let tx = match selects {
        true => filled(tx, id, create, &writing).await?,
        false => tx,
    };
    details::commit(tx, &writing.context.task_ctx())
        .await
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)
}

/// The rows of a `create table … as select`, written as the first files of the table the transaction creates.
async fn filled(
    tx: Transaction,
    id: Uuid,
    create: &CreateMemoryTable,
    writing: &Writing<'_>,
) -> DataFusionResult<Transaction> {
    let table = tx
        .created(id)
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
    let plan = writing.context.state().create_physical_plan(&create.input).await?;
    let mut rows = execute_stream(plan, writing.context.task_ctx())?;
    let mut writer = TableWriter::new(
        writing.catalog,
        &table,
        writing.storage.clone(),
        WriteOptions::default(),
    )
    .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
    while let Some(batch) = rows.try_next().await? {
        writer
            .write(&batch)
            .await
            .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
    }
    Ok(tx.append(
        writer
            .finish()
            .await
            .map_err(metalake_errors_transport::codec::datafusion::tunnel)?,
    ))
}

/// Changes the table an `alter table` names, at `path`, in one commit: columns added (last), dropped, renamed, widened or
/// made optional, and the table renamed on its ref. What the format does not allow, or this does not do, is refused, and
/// nothing changes.
pub(crate) async fn alter_table(
    on: &Ref,
    path: &TablePath,
    alter: &AlterTable,
    context: &SessionContext,
) -> DataFusionResult<()> {
    if alter.only || alter.location.is_some() || alter.on_cluster.is_some() || alter.table_type.is_some() {
        return Err(tunnel(Report::new(UnsupportedTableClause::new(format!(
            "{}.{}",
            path.namespace.join("."),
            path.name
        )))));
    }
    let namespace: Vec<&str> = path.namespace.iter().map(String::as_str).collect();
    let table = match on.table(&namespace, &path.name).await {
        Ok(table) => table,
        Err(e) if e.is("TABLE_NOT_FOUND") && alter.if_exists => return Ok(()),
        Err(e) => return Err(external(e)),
    };
    let normalize = context.state().config().options().sql_parser.enable_ident_normalization;
    let name = |ident: &Ident| match (normalize, ident.quote_style) {
        (true, None) => ident.value.to_ascii_lowercase(),
        _ => ident.value.clone(),
    };
    let has = |column: &str| {
        table
            .fields()
            .iter()
            .any(|f| f.parent_field_id.is_none() && f.name == column)
    };
    let mut changes = Vec::new();
    for operation in &alter.operations {
        match operation {
            AlterTableOperation::AddColumn {
                if_not_exists,
                column_def,
                column_position,
                ..
            } => {
                if column_position.is_some() {
                    return Err(tunnel(Report::new(UnsupportedTableClause::new(format!(
                        "{}.{}",
                        path.namespace.join("."),
                        path.name
                    )))));
                }
                let column = name(&column_def.name);
                if *if_not_exists && has(&column) {
                    continue;
                }
                let ty = arrow_type(context, &column_def.data_type).await?;
                let (mut required, mut default) = (false, None);
                for option in &column_def.options {
                    match &option.option {
                        ColumnOption::NotNull => required = true,
                        ColumnOption::Null => required = false,
                        ColumnOption::Default(expr) => {
                            default =
                                Some(default_of(context, &column_def.name.value, expr, &column_def.data_type).await?)
                        }
                        other => {
                            return Err(tunnel(Report::new(
                                UnsupportedTableClause::new(format!("{}.{}", path.namespace.join("."), path.name))
                                    .clause(other.to_string()),
                            )));
                        }
                    }
                }
                changes.push(TableChange::AddColumn {
                    name: column,
                    ty,
                    required,
                    default,
                    doc: None,
                });
            }
            AlterTableOperation::DropColumn {
                column_names,
                if_exists,
                ..
            } => {
                for column in column_names.iter().map(name) {
                    if *if_exists && !has(&column) {
                        continue;
                    }
                    changes.push(TableChange::DropColumn(column));
                }
            }
            AlterTableOperation::RenameColumn {
                old_column_name,
                new_column_name,
            } => changes.push(TableChange::RenameColumn {
                from: name(old_column_name),
                to: name(new_column_name),
            }),
            AlterTableOperation::AlterColumn { column_name, op } => {
                let column = name(column_name);
                match op {
                    AlterColumnOperation::DropNotNull => changes.push(TableChange::DropNotNull(column)),
                    AlterColumnOperation::SetDataType {
                        data_type, using: None, ..
                    } => changes.push(TableChange::Widen {
                        column,
                        ty: arrow_type(context, data_type).await?,
                    }),
                    AlterColumnOperation::SetNotNull => {
                        return Err(tunnel(Report::new(CannotSetColumnNotNull::new(&column))));
                    }
                    other => {
                        return Err(tunnel(Report::new(
                            UnsupportedTableClause::new(format!("{}.{}", path.namespace.join("."), path.name))
                                .clause(other.to_string()),
                        )));
                    }
                }
            }
            AlterTableOperation::RenameTable { table_name } => {
                let (RenameTableNameKind::To(to) | RenameTableNameKind::As(to)) = table_name;
                let renamed = match object_name_to_table_reference(to.clone(), normalize)? {
                    TableReference::Bare { table } => (path.namespace.clone(), table.to_string()),
                    // On the table's own ref, which no name says (I7).
                    TableReference::Partial { schema, table } => {
                        let to = TablePath::from_parts(&path.on, None, Some(&schema), &table);
                        (to.namespace, to.name)
                    }
                    TableReference::Full { catalog, schema, table } => {
                        let to = TablePath::from_parts(&path.on, Some(&catalog), Some(&schema), &table);
                        (to.namespace, to.name)
                    }
                };
                changes.push(TableChange::Rename {
                    namespace: renamed.0,
                    name: renamed.1,
                });
            }
            other => {
                return Err(tunnel(Report::new(
                    UnsupportedTableClause::new(format!("{}.{}", path.namespace.join("."), path.name))
                        .clause(other.to_string()),
                )));
            }
        }
    }
    if changes.is_empty() {
        return Ok(());
    }
    on.writable()
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
    let tx = on
        .transaction()
        .alter(&table, &changes)
        .await
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
    details::commit(tx, &context.task_ctx())
        .await
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)
}

/// Evolves the partitioning of the table at `path`, in one commit: a new default spec, which the files written before do
/// not take (TBL-3). A change that leaves the spec as it is commits nothing.
pub(crate) async fn alter_partitioning(
    on: &Ref,
    path: &TablePath,
    changes: &[TableChange],
    context: &SessionContext,
) -> DataFusionResult<()> {
    let namespace: Vec<&str> = path.namespace.iter().map(String::as_str).collect();
    let table = on
        .table(&namespace, &path.name)
        .await
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
    on.writable()
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
    let tx = on
        .transaction()
        .alter(&table, changes)
        .await
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
    if tx.is_empty() {
        return Ok(());
    }
    details::commit(tx, &context.task_ctx())
        .await
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)
}

/// The Arrow type a SQL type is, as this session's `create table` takes it.
async fn arrow_type(context: &SessionContext, ty: &DataType) -> DataFusionResult<ArrowType> {
    let plan = context
        .state()
        .create_logical_plan(&format!("select cast(null as {ty}) as v"))
        .await?;
    Ok(plan.schema().field(0).data_type().clone())
}

/// The default of `column`, a constant of its type, in Iceberg's single-value JSON (TYP-5).
async fn default_of(context: &SessionContext, column: &str, expr: &Expr, ty: &DataType) -> DataFusionResult<Value> {
    let rows = context
        .sql(&format!("select cast({expr} as {ty}) as v"))
        .await?
        .collect()
        .await?;
    let value = rows
        .first()
        .map(|b| b.column(0).clone())
        .filter(|c| c.len() == 1 && c.is_valid(0));
    let Some(value) = value else {
        return Err(tunnel(Report::new(
            InvalidColumnDefault::new(column).r#type(ty.to_string()).not_constant(),
        )));
    };
    Ok(match value.data_type() {
        ArrowType::Boolean => json!(value.as_boolean().value(0)),
        ArrowType::Int8 => json!(value.as_primitive::<Int8Type>().value(0)),
        ArrowType::Int16 => json!(value.as_primitive::<Int16Type>().value(0)),
        ArrowType::Int32 => json!(value.as_primitive::<Int32Type>().value(0)),
        ArrowType::Int64 => json!(value.as_primitive::<Int64Type>().value(0)),
        ArrowType::Float32 => json!(value.as_primitive::<Float32Type>().value(0)),
        ArrowType::Float64 => json!(value.as_primitive::<Float64Type>().value(0)),
        // Dates, times and decimals are strings in Iceberg's JSON, as Arrow writes them.
        ArrowType::Utf8 | ArrowType::Date32 | ArrowType::Decimal128(..) => {
            json!(cast(&value, &ArrowType::Utf8)?.as_string::<i32>().value(0))
        }
        other => {
            return Err(tunnel(Report::new(
                InvalidColumnDefault::new(column)
                    .r#type(other.to_string().to_string())
                    .unsupported_type(),
            )));
        }
    })
}
