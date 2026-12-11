//! The iceberg-rest codec, written by hand: a report as Iceberg's `IcebergErrorResponse` (CT1). A projection:
//! Iceberg's clients choose the exception by the HTTP status and read only the message, so the condition travels in
//! the message and the frames in `stack`; the rest is lost, as [`LOSS`](crate::generado::iceberg_rest::LOSS) says.

use serde_json::{Value, json};

use crate::codec::predicado::value;
use crate::generado::iceberg_rest::PROJECT;
use crate::report::Report;

/// A report as the HTTP answer of the Iceberg REST server: its status and its body.
#[must_use]
pub fn project(report: &Report) -> (u16, Value) {
    let condition = report.condition();
    let status = condition.http();
    let body = json!({"error": {
        "message": format!("[{}] {}", condition.name(), condition.message()),
        "type": exception(report),
        "code": status,
        "stack": report.frames().iter().map(|f| f.kind().to_string()).collect::<Vec<_>>(),
    }});
    (status, body)
}

/// The Iceberg exception of a report: by the condition of a 404, by the kind when it decides, by the status otherwise
/// (`[[boundary.iceberg-rest.project]]`, R3).
#[must_use]
pub fn exception(report: &Report) -> &'static str {
    value(&PROJECT, "type", report)
}

/// The message of a report as Iceberg words it, for the conditions whose wording Iceberg's clients and its
/// compatibility kit read (`Table does not exist: db.t`): the condition's own message otherwise. A boundary of a
/// foreign spec (`control = "foreign_spec"`) speaks its words.
#[must_use]
pub fn message(report: &Report) -> String {
    let param = |name: &str| report.param(name).unwrap_or_default();
    if report.is("TABLE_NOT_FOUND") {
        format!("Table does not exist: {}", param("table"))
    } else if report.is("TABLE_ALREADY_EXISTS") {
        format!("Table already exists: {}", param("table"))
    } else if report.is("NAMESPACE_STATE_MISMATCH.ALREADY_EXISTS") {
        format!("Namespace already exists: {}", param("namespace"))
    } else if report.is("SCHEMA_NOT_FOUND") {
        format!("Namespace does not exist: {}", param("schema"))
    } else if report.is("ICEBERG_COMMIT_CONFLICT") {
        // A failed requirement, as Iceberg words it: `Requirement failed: UUID does not match: …`.
        param("reason")
    } else if report.is("NAMESPACE_NOT_EMPTY") {
        format!("namespace {} is not empty", param("schema"))
    } else {
        report.condition().message()
    }
}
