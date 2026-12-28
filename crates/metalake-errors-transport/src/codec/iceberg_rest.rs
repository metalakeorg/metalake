use serde_json::{Value, json};

use crate::codec::predicado::value;
use crate::generado::iceberg_rest::PROJECT;
use crate::report::Report;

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

#[must_use]
pub fn exception(report: &Report) -> &'static str {
    value(&PROJECT, "type", report)
}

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
        param("reason")
    } else if report.is("NAMESPACE_NOT_EMPTY") {
        format!("namespace {} is not empty", param("schema"))
    } else {
        report.condition().message()
    }
}
