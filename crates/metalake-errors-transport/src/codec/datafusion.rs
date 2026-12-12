//! The datafusion codec, written by hand: the tunnel (CT1, I6). A report goes into DataFusion as
//! `DataFusionError::External` and comes back whole, however DataFusion wrapped it on the way (`Context`, `Shared`,
//! `ArrowError`); DataFusion's own errors come in through the rows of `[[boundary.datafusion.match]]`.
//!
//! Parquet's tunnel is the same with `ParquetError::External`, and so is Ballista's, which carries DataFusion's.

use std::sync::Arc;

use datafusion_common::{DataFusionError, SchemaError};

use crate::codec::Undecoded;
use crate::codec::entrada::{Inbound, Value, build, decide_with, unforeseen};
use crate::generado::datafusion::MATCH;
use crate::report::Report;

/// A report into DataFusion: the way there.
#[must_use]
pub fn tunnel(report: Report) -> DataFusionError {
    DataFusionError::External(Box::new(report))
}

/// A failure of DataFusion back into a report: the one a tunnel carried, whole; or the condition of one of
/// DataFusion's own errors.
///
/// # Errors
///
/// [`Undecoded`] when the table names a condition the values do not fill.
pub fn decode(error: DataFusionError) -> Result<Inbound, Undecoded> {
    if Report::downcast(&error).is_some() {
        return take(error).map(Inbound::Report);
    }
    own(&error)
}

/// A failure of DataFusion back into a report, whatever it is: what [`decode`] gives, or, should it not decode, the
/// reserve condition of DataFusion's own errors with DataFusion's text as the cause. What a `?` or a `map_err` on a
/// DataFusion error passes to the capsule.
#[must_use]
pub fn report(error: DataFusionError) -> Report {
    let text = error.to_string();
    match decode(error) {
        Ok(Inbound::Report(report)) => report,
        _ => Report::new(metalake_errors::DatafusionError::new(metalake_errors::Cause::foreign(
            text,
        ))),
    }
}

/// The report a tunnel carried, by value: the one place that unwraps DataFusion's containers.
fn take(error: DataFusionError) -> Result<Report, Undecoded> {
    match error {
        DataFusionError::External(inner) => match inner.downcast::<Report>() {
            Ok(report) => Ok(*report),
            Err(other) => rebuilt(other.as_ref()),
        },
        DataFusionError::Context(_, inner) | DataFusionError::Diagnostic(_, inner) => take(*inner),
        DataFusionError::Shared(inner) => match Arc::try_unwrap(inner) {
            Ok(inner) => take(inner),
            Err(shared) => rebuilt(&SharedError(shared)),
        },
        DataFusionError::ArrowError(inner, _) => match *inner {
            arrow_schema::ArrowError::ExternalError(e) => match e.downcast::<Report>() {
                Ok(report) => Ok(*report),
                Err(other) => rebuilt(other.as_ref()),
            },
            other => rebuilt(&other),
        },
        other => rebuilt(&other),
    }
}

/// A report that cannot be moved out (still shared, or nested in a foreign error): a clone, whole, its foreign cause
/// included (the catalog's `Cause` shares the error it holds).
fn rebuilt(error: &(dyn std::error::Error + 'static)) -> Result<Report, Undecoded> {
    Report::downcast(error)
        .cloned()
        .ok_or_else(|| Undecoded::Malformed("the tunnel carries no report".into()))
}

/// A `DataFusionError` that is still shared, as an error of its own.
#[derive(Debug)]
struct SharedError(Arc<DataFusionError>);

impl std::fmt::Display for SharedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for SharedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

/// DataFusion's own error, out of the containers DataFusion wraps it in on the way (`Context`, `Diagnostic`, `Shared`):
/// its variant (the slot `variantes-propias`) and its message (the slot `mensaje`) decide the condition by the rows of
/// `[[boundary.datafusion.match]]`; what the template's groups and the error's fields name are the values. The text
/// DataFusion said, whole, is the cause.
fn own(error: &DataFusionError) -> Result<Inbound, Undecoded> {
    let cause = error.to_string();
    let error = root(error);
    let variant = variant(error);
    let message = message(error);
    let (target, captured) = decide_with(&MATCH, |slot| match slot {
        "variantes-propias" => Some(Value::Text(&variant)),
        "mensaje" => Some(Value::Text(&message)),
        _ => None,
    })
    .ok_or_else(|| unforeseen("datafusion"))?;
    let mut values = vec![("cause", cause)];
    values.extend(captured);
    if let DataFusionError::SchemaError(schema, _) = error
        && let SchemaError::FieldNotFound { field, .. } = schema.as_ref()
    {
        values.push(("column", field.name.clone()));
        if let Some(relation) = &field.relation {
            values.push(("table", relation.to_string()));
        }
    }
    build(target, &values)
}

/// The error a container holds, down to the first that is none: what DataFusion itself said.
fn root(error: &DataFusionError) -> &DataFusionError {
    match error {
        DataFusionError::Context(_, inner) | DataFusionError::Diagnostic(_, inner) => root(inner),
        DataFusionError::Shared(inner) => root(inner),
        other => other,
    }
}

/// The message of an error of DataFusion as its variant holds it, without the prefix its `Display` adds: what the
/// inventory's templates are the templates of.
fn message(error: &DataFusionError) -> String {
    match error {
        DataFusionError::Plan(s)
        | DataFusionError::Execution(s)
        | DataFusionError::NotImplemented(s)
        | DataFusionError::Internal(s)
        | DataFusionError::Configuration(s)
        | DataFusionError::ResourcesExhausted(s) => s.clone(),
        DataFusionError::SchemaError(e, _) => e.to_string(),
        other => other.to_string(),
    }
}

/// The variant of an error of DataFusion as the contract names it: `Variant`, or `Variant::Inner` when its first
/// field is an enum (`SchemaError::FieldNotFound`, `SQL::ParserError`). Read from its `Debug` form, which is the
/// variant's name followed by its fields.
fn variant(error: &DataFusionError) -> String {
    let debug = format!("{error:?}");
    let ident = |s: &str| {
        s.chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect::<String>()
    };
    let outer = ident(&debug);
    let inner = debug[outer.len()..].strip_prefix('(').map(ident).unwrap_or_default();
    if inner.starts_with(|c: char| c.is_ascii_uppercase()) {
        format!("{outer}::{inner}")
    } else {
        outer
    }
}
