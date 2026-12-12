//! What the driver brings back: an error of Postgres, into the capsule of its condition, through the postgres codec
//! of the transport. A refusal of the protocol raised by a `raise_<condition>` function comes back whole; any other
//! answer of Postgres is the condition its SQLSTATE leads to; a lost connection, its own.

use metalake_errors::{Cause, PostgresError};
use metalake_errors_transport::codec::entrada::Inbound;
use metalake_errors_transport::codec::postgres::{Failure, decode};
use metalake_errors_transport::report::Report;

/// The capsule of an error of the driver.
pub fn postgres(error: tokio_postgres::Error) -> Report {
    let sqlstate = error.code().map(|c| c.code().to_owned()).unwrap_or_default();
    let text = error.to_string();
    let decoded = match error.as_db_error() {
        Some(db) => decode(Failure::Response {
            sqlstate: db.code().code(),
            message: db.message(),
            detail: db.detail(),
            constraint: db.constraint(),
        }),
        None => decode(Failure::Closed(Cause::of(error))),
    };
    match decoded {
        Ok(Inbound::Report(report)) => report,
        // The contract leaves nothing of Postgres without a condition; should a row ever not hold, the error is still
        // Postgres's, with its text as the cause.
        _ => Report::new(PostgresError::new(sqlstate.as_str(), Cause::foreign(text))),
    }
}
