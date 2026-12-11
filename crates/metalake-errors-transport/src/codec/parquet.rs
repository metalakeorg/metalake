//! The parquet codec, written by hand: the tunnel (CT1, I6), as DataFusion's. A report goes into Parquet as
//! `ParquetError::External` and comes back whole; Parquet's own errors come in as the condition of the side that
//! met them, reading or writing (`[boundary.parquet]` names the two), with Parquet's error as the cause.

use metalake_errors::{Cause, ParquetReadFailed, ParquetWriteFailed};
use parquet::errors::ParquetError;

use crate::report::Report;

/// A report into Parquet: the way there.
#[must_use]
pub fn tunnel(report: Report) -> ParquetError {
    ParquetError::External(Box::new(report))
}

/// What the site was doing when Parquet failed, which chooses the condition of Parquet's own errors.
#[derive(Debug, Clone, Copy)]
pub enum Side<'a> {
    /// Reading: what was read (a file, a column chunk).
    Read(&'a str),
    /// Writing: what was written, when the site knows it.
    Write(Option<&'a str>),
}

/// A failure of Parquet back into a report: the one a tunnel carried, whole; or, for Parquet's own error, the
/// condition of `side` with that error as its cause.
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
