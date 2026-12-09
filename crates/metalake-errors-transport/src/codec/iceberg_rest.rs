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
