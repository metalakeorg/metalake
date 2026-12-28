use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::stats::Precision;
use datafusion::common::{ScalarValue, Statistics};
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::error::Result;
use datafusion::parquet::arrow::parquet_to_arrow_schema;
use datafusion::parquet::file::metadata::ParquetMetaData;
use metalake::{Evolve, ScanTask};

use metalake::schema::FIELD_ID;

pub(crate) fn of_file(
    task: &ScanTask,
    metadata: Option<&ParquetMetaData>,
    schema: &SchemaRef,
    evolve: &Evolve,
) -> Result<Statistics> {
    let deleted = task.vector.as_ref().map_or(0, |v| v.cardinality);
    let mut statistics = Statistics::new_unknown(schema);
    statistics.num_rows = Precision::Exact((task.record_count - deleted) as usize);
    let Some(metadata) = metadata else {
        partition_constants(&mut statistics, task, schema, evolve, &[])?;
        return Ok(statistics);
    };
    let file_metadata = metadata.file_metadata();
    let file = parquet_to_arrow_schema(file_metadata.schema_descr(), file_metadata.key_value_metadata())?;
    let file = evolve.file_schema(&file);
    let by_id: HashMap<&String, &Arc<Field>> = file.fields().iter().filter_map(|f| Some((id(f)?, f))).collect();
    let (columns, fields): (Vec<usize>, Vec<Arc<Field>>) = schema
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(at, field)| {
            let found = by_id.get(id(field)?)?;
            (found.data_type() == field.data_type()).then(|| (at, Arc::clone(found)))
        })
        .unzip();
    let found = DFParquetMetadata::statistics_from_parquet_metadata(metadata, &Arc::new(Schema::new(fields)))?;
    for (at, column) in columns.iter().copied().zip(found.column_statistics) {
        let estimate = deleted > 0 || is_float(schema.field(at).data_type());
        statistics.column_statistics[at] = if estimate { column.to_inexact() } else { column };
    }
    partition_constants(&mut statistics, task, schema, evolve, &columns)?;
    Ok(statistics)
}

fn partition_constants(
    statistics: &mut Statistics,
    task: &ScanTask,
    schema: &SchemaRef,
    evolve: &Evolve,
    in_file: &[usize],
) -> Result<()> {
    let partition = evolve.partition_values(task.spec_id, &task.partition);
    for (at, field) in schema.fields().iter().enumerate() {
        let value = id(field).and_then(|i| partition.get(&i.parse().ok()?));
        if in_file.contains(&at) || value.is_none_or(serde_json::Value::is_null) {
            continue;
        }
        let constant = evolve
            .column_in(field, None, 1, &partition)
            .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
        let value = ScalarValue::try_from_array(&constant, 0)?;
        let column = &mut statistics.column_statistics[at];
        column.min_value = Precision::Exact(value.clone());
        column.max_value = Precision::Exact(value);
        column.null_count = Precision::Exact(0);
        column.distinct_count = Precision::Exact(1);
    }
    Ok(())
}

fn id(field: &Field) -> Option<&String> {
    field.metadata().get(FIELD_ID)
}

fn is_float(ty: &DataType) -> bool {
    matches!(ty, DataType::Float16 | DataType::Float32 | DataType::Float64)
}
