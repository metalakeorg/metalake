//! A sink's rows as the table takes them. Arroyo gives the declared columns and its own event time; the core's writer
//! takes the table's columns, by name, in order and of its types (`TableWriter::write`).

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, new_null_array};
use arrow_schema::Schema;

use crate::schema::compatible;
use metalake_errors_transport::report::Report;

/// The capsule: what carries an error between layers.
pub type ConformError = Report;

/// `batch` as `table`'s rows: each of its columns in order, cast where the type differs within a family, nulls for an
/// optional column the rows don't have. Columns of the rows the table lacks, as Arroyo's event time, are left out.
pub fn conform(batch: &RecordBatch, table: &Schema, name: &str) -> Result<RecordBatch, ConformError> {
    let columns = table
        .fields()
        .iter()
        .map(|field| {
            let Some(column) = batch.column_by_name(field.name()) else {
                return match field.is_nullable() {
                    true => Ok(new_null_array(field.data_type(), batch.num_rows())),
                    false => Err(Report::new(metalake_errors::WriterColumnNotFound::new(
                        field.name().clone(),
                        name,
                    ))),
                };
            };
            let column: ArrayRef = if column.data_type() == field.data_type() {
                column.clone()
            } else if compatible(field.data_type(), column.data_type()) {
                arrow_cast::cast(column, field.data_type()).map_err(|e| {
                    metalake_errors_transport::report::Report::new(
                        metalake_errors::ArrowCastFailed::new(field.name().clone())
                            .cause(metalake_errors::Cause::of(e)),
                    )
                })?
            } else {
                return Err(Report::new(metalake_errors::ColumnTypeMismatch::new(
                    field.name().clone(),
                    column.data_type().to_string(),
                    field.data_type().to_string(),
                )));
            };
            if !field.is_nullable() && column.null_count() > 0 {
                return Err(Report::new(metalake_errors::NotNullViolation::new(
                    field.name().clone(),
                )));
            }
            Ok(column)
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(Arc::new(table.clone()), columns).map_err(|e| {
        metalake_errors_transport::report::Report::new(metalake_errors::ArrowBatchBuildFailed::new(
            metalake_errors::Cause::of(e),
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int64Type, TimestampMicrosecondType};
    use arrow_array::{Int64Array, StringArray, TimestampNanosecondArray};
    use arrow_schema::DataType;
    use arrow_schema::{Field, TimeUnit};
    use arroyo_rpc::TIMESTAMP_FIELD;

    fn table() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "at",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new("note", DataType::Utf8, true),
        ])
    }

    /// What Arroyo gives a sink declared `(note, id, at)`: another order, its own time unit, and its event time.
    fn arroyo_rows(ids: Vec<Option<i64>>) -> RecordBatch {
        let n = ids.len();
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("note", Arc::new(StringArray::from(vec!["x"; n]))),
            ("id", Arc::new(Int64Array::from(ids))),
            (
                "at",
                Arc::new(TimestampNanosecondArray::from(vec![1_500_000_000_001_000; n])),
            ),
            (TIMESTAMP_FIELD, Arc::new(TimestampNanosecondArray::from(vec![7; n]))),
        ];
        RecordBatch::try_from_iter(columns).unwrap()
    }

    #[test]
    fn conform_orders_and_casts_columns() {
        let rows = conform(&arroyo_rows(vec![Some(1), Some(2)]), &table(), "t").unwrap();
        assert_eq!(
            rows.schema().as_ref(),
            &table(),
            "the table's columns, without Arroyo's time"
        );
        assert_eq!(rows.column(0).as_primitive::<Int64Type>().values().to_vec(), [1, 2]);
        let at = rows.column(1).as_primitive::<TimestampMicrosecondType>();
        assert_eq!(
            at.value(0),
            1_500_000_000_001,
            "nanoseconds to the table's microseconds"
        );
    }

    #[test]
    fn conform_fills_undeclared_optional_columns() {
        let only_id =
            RecordBatch::try_from_iter(vec![("id", Arc::new(Int64Array::from(vec![3])) as ArrayRef)]).unwrap();
        let rows = conform(&only_id, &table(), "t").unwrap();
        assert_eq!(rows.num_rows(), 1);
        assert!(rows.column(1).is_null(0) && rows.column(2).is_null(0));
    }

    #[test]
    fn conform_invalid_rows_refused() {
        let error = conform(&arroyo_rows(vec![Some(1), None]), &table(), "t").unwrap_err();
        assert!(error.is("NOT_NULL_VIOLATION"), "{error}");
        assert_eq!(error.param("column").as_deref(), Some("id"));

        let no_id =
            RecordBatch::try_from_iter(vec![("note", Arc::new(StringArray::from(vec!["x"])) as ArrayRef)]).unwrap();
        let missing = conform(&no_id, &table(), "t").unwrap_err();
        assert!(missing.is("WRITER_COLUMN_NOT_FOUND"), "{missing}");

        let text_id =
            RecordBatch::try_from_iter(vec![("id", Arc::new(StringArray::from(vec!["1"])) as ArrayRef)]).unwrap();
        let error = conform(&text_id, &table(), "t").unwrap_err();
        assert!(error.is("COLUMN_TYPE_MISMATCH"), "{error}");
    }
}
