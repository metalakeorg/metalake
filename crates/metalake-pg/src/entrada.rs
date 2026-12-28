use metalake_errors::{Cause, PostgresError};
use metalake_errors_transport::codec::entrada::Inbound;
use metalake_errors_transport::codec::postgres::{Failure, decode};
use metalake_errors_transport::report::Report;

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
        _ => Report::new(PostgresError::new(sqlstate.as_str(), Cause::foreign(text))),
    }
}
