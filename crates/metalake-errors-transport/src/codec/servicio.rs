//! The codec of a foreign service, written by hand: a failed answer back into a report (CT1). The form of Trino,
//! Flink and the cloud's credential endpoints: the status and the body choose the condition through the generated
//! table; the engine, the URL, the status and what the service said fill its parameters.

use serde_json::Value;

use crate::codec::Undecoded;
use crate::codec::entrada::{Inbound, Match, Value as Slot, build, decide, unforeseen};
use crate::generado::{credenciales_nube, flink, trino};

/// A failed answer of a service.
#[derive(Debug)]
pub struct Answer<'a> {
    /// The engine it belongs to.
    pub engine: &'a str,
    /// The URL that was asked.
    pub url: &'a str,
    /// The HTTP status, or none when the service was not reached.
    pub status: Option<u16>,
    /// The body of the answer, or what the transport said when there was no answer.
    pub body: &'a str,
}

/// The report of a failed answer.
///
/// The name Trino gives its error (`errorName`) is the condition's `error_class`.
///
/// # Errors
///
/// [`Undecoded`] when the table names a condition the values do not fill.
pub fn decode(answer: &Answer<'_>) -> Result<Inbound, Undecoded> {
    by(&trino::MATCH, "trino", answer)
}

/// The report of a failed answer of Flink's SQL Gateway: the same form, by Flink's table.
///
/// # Errors
///
/// [`Undecoded`] when the table names a condition the values do not fill.
pub fn flink(answer: &Answer<'_>) -> Result<Inbound, Undecoded> {
    by(&flink::MATCH, "flink", answer)
}

/// The report of a failed answer of a cloud's identity or credential endpoint (STS, GCS, Azure, the catalog's
/// tokens): the same form, by its table; `engine` names the provider.
///
/// # Errors
///
/// [`Undecoded`] when the table names a condition the values do not fill.
pub fn cloud(answer: &Answer<'_>) -> Result<Inbound, Undecoded> {
    by(&credenciales_nube::MATCH, "credenciales-nube", answer)
}

/// A failed answer through the table of its boundary: the status chooses the condition; the engine, the URL, the
/// status, the service's class of the error and what it said fill its parameters (a condition keeps those it declares).
fn by(rows: &[Match], boundary: &str, answer: &Answer<'_>) -> Result<Inbound, Undecoded> {
    let status = answer.status.map(|s| Slot::Integer(s.into()));
    let target =
        decide(rows, |slot| if slot == "status-http" { status } else { None }).ok_or_else(|| unforeseen(boundary))?;
    let mut values = vec![
        ("engine", answer.engine.to_owned()),
        ("url", answer.url.to_owned()),
        ("cause", said(answer.body)),
    ];
    if let Some(status) = answer.status {
        values.push(("status", status.to_string()));
    }
    // The engine's own class of the error (Trino's `errorName`), which ENGINE_STATEMENT_FAILED keeps as `error_class`.
    if let Some(name) = error_name(answer.body) {
        values.push(("error_class", name));
    }
    build(target, &values)
}

/// What the service said: Trino's `error.message` when the body is Trino's error (its `errorName` goes apart, as
/// `error_class`), the body as it came otherwise.
fn said(body: &str) -> String {
    let error = serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| v.get("error").cloned());
    match error {
        Some(e) => match (
            e.get("errorName").and_then(Value::as_str),
            e.get("message").and_then(Value::as_str),
        ) {
            (_, Some(message)) => message.to_owned(),
            _ => body.trim().to_owned(),
        },
        None => body.trim().to_owned(),
    }
}

/// Trino's `errorName`, when the body is Trino's error.
fn error_name(body: &str) -> Option<String> {
    let value = serde_json::from_str::<Value>(body).ok()?;
    Some(value.get("error")?.get("errorName")?.as_str()?.to_owned())
}
