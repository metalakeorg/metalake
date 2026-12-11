//! The codec of Spark Connect, written by hand: a failed gRPC call back into a report (CT1). The gRPC code and the
//! `ErrorInfo` Spark attaches (its `errorClass` and `sqlState`) choose the condition through the generated table;
//! the engine, the URL, the class, the SQLSTATE and Spark's message fill its parameters.

use crate::codec::Undecoded;
use crate::codec::entrada::{Inbound, Value, build, decide, unforeseen};
use crate::generado::spark_connect::MATCH;

/// What a failed call of Spark Connect brought.
#[derive(Debug)]
pub struct Failure<'a> {
    /// The engine it belongs to.
    pub engine: &'a str,
    /// The URL that was asked.
    pub url: &'a str,
    /// The gRPC status code.
    pub code: i32,
    /// The status message.
    pub message: &'a str,
    /// `ErrorInfo.metadata.errorClass`, when Spark sent it.
    pub error_class: Option<&'a str>,
    /// `ErrorInfo.metadata.sqlState`, when Spark sent it.
    pub sql_state: Option<&'a str>,
}

/// The report of a failed call.
///
/// # Errors
///
/// [`Undecoded`] when the table names a condition the values do not fill.
pub fn decode(failure: &Failure<'_>) -> Result<Inbound, Undecoded> {
    let target = decide(&MATCH, |slot| match slot {
        "code" => Some(Value::Integer(failure.code.into())),
        "errorClass" => failure.error_class.map(Value::Text),
        _ => None,
    })
    .ok_or_else(|| unforeseen("spark-connect"))?;
    let mut values = vec![
        ("engine", failure.engine.to_owned()),
        ("url", failure.url.to_owned()),
        ("cause", failure.message.trim().to_owned()),
    ];
    if let Some(class) = failure.error_class {
        values.push(("error_class", class.to_owned()));
    }
    if let Some(state) = failure.sql_state {
        values.push(("engine_sqlstate", state.to_owned()));
    }
    build(target, &values)
}
