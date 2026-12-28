use metalake_errors::{Cause, ParquetReadFailed, ParquetWriteFailed};
use parquet::errors::ParquetError;

use crate::report::Report;

#[must_use]
pub fn tunnel(report: Report) -> ParquetError {
    ParquetError::External(Box::new(report))
}

#[derive(Debug, Clone, Copy)]
pub enum Side<'a> {
    Read(&'a str),
    Write(Option<&'a str>),
}

#[must_use]
pub fn decode(error: ParquetError, side: Side<'_>) -> Report {
    let error = match error {
        ParquetError::External(inner) => match inner.downcast::<Report>() {
            Ok(report) => return *report,
            Err(other) => match Report::downcast(other.as_ref()) {
                Some(report) => return report.clone(),
                None => ParquetError::External(other),
            },
        },
        other => other,
    };
    match side {
        Side::Read(value) => Report::new(ParquetReadFailed::new(value, Cause::of(error))),
        Side::Write(value) => {
            let condition = ParquetWriteFailed::new(Cause::of(error));
            Report::new(match value {
                Some(value) => condition.value(value),
                None => condition,
            })
        }
    }
}
