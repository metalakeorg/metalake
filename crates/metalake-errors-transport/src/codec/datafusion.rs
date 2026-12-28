use std::sync::Arc;

use datafusion_common::{DataFusionError, SchemaError};

use crate::codec::Undecoded;
use crate::codec::entrada::{Inbound, Value, build, decide_with, unforeseen};
use crate::generado::datafusion::MATCH;
use crate::report::Report;

#[must_use]
pub fn tunnel(report: Report) -> DataFusionError {
    DataFusionError::External(Box::new(report))
}

pub fn decode(error: DataFusionError) -> Result<Inbound, Undecoded> {
    if Report::downcast(&error).is_some() {
        return take(error).map(Inbound::Report);
    }
    own(&error)
}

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

fn rebuilt(error: &(dyn std::error::Error + 'static)) -> Result<Report, Undecoded> {
    Report::downcast(error)
        .cloned()
        .ok_or_else(|| Undecoded::Malformed("the tunnel carries no report".into()))
}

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

fn root(error: &DataFusionError) -> &DataFusionError {
    match error {
        DataFusionError::Context(_, inner) | DataFusionError::Diagnostic(_, inner) => root(inner),
        DataFusionError::Shared(inner) => root(inner),
        other => other,
    }
}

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
