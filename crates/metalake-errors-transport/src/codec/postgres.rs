//! The postgres codec, written by hand: an error of Postgres back into a report (CT1). The protocol's own errors
//! carry the condition's `Raw` in `D` (raised by the generated `raise_<condition>` functions, `sql/raise.sql`) and
//! come back whole; any other error of Postgres goes through the generated table of its SQLSTATE and the constraint it
//! broke.

use metalake_errors::{Cause, Error, Raw};
use serde_json::Value;

use crate::codec::Undecoded;
use crate::codec::entrada::{Inbound, Value as Slot, build, decide, unforeseen, unknown};
use crate::generado::concept::Concept;
use crate::generado::postgres::MATCH;
use crate::report::{FrameKind, Report};

/// What the driver gives of a failure: the fields of an `ErrorResponse`, a lost connection, or no connection.
#[derive(Debug)]
pub enum Failure<'a> {
    /// An `ErrorResponse`: `C`, `M`, and `D` when there is one.
    Response {
        /// `C`: the SQLSTATE.
        sqlstate: &'a str,
        /// `M`: the message.
        message: &'a str,
        /// `D`: the detail.
        detail: Option<&'a str>,
        /// `n`: the constraint a 23xxx broke, when there is one.
        constraint: Option<&'a str>,
    },
    /// The connection was lost.
    Closed(Cause),
}

/// The report of a failure of Postgres.
///
/// # Errors
///
/// [`Undecoded`] when `D` looks like a `Raw` but does not decode into a condition of this catalog, or the table
/// names a condition the values do not fill.
pub fn decode(failure: Failure<'_>) -> Result<Inbound, Undecoded> {
    match failure {
        Failure::Response {
            sqlstate,
            message,
            detail,
            constraint,
        } => {
            if let Some(raw) = detail.and_then(raw_of) {
                let condition = Error::decode(&raw).unwrap_or_else(|_| unknown(&raw));
                // What the wire says beside the condition: the specification's SQLSTATE, and the rule it applies.
                let mut report = Report::new(condition).attach(FrameKind::object(Concept::Sqlstate, sqlstate));
                if let Some(rule) = detail.and_then(rule_of) {
                    report = report.attach(FrameKind::object(Concept::Rule, rule));
                }
                return Ok(Inbound::Report(report));
            }
            let target = decide(&MATCH, |slot| match slot {
                "C" => Some(Slot::Text(sqlstate)),
                "n" => constraint.map(Slot::Text),
                _ => None,
            })
            .ok_or_else(|| unforeseen("postgres"))?;
            let mut values = vec![
                ("postgres_sqlstate", sqlstate.to_owned()),
                ("cause", message.to_owned()),
            ];
            // The protocol's rule (`CMT-7`, `DV-4`) when `D` is one: what code that decides by a refusal reads.
            let rule = detail.filter(|d| is_rule(d));
            if let Some(rule) = rule {
                values.push(("rule", rule.to_owned()));
            }
            // The same frames as a refusal of a condition: one way to read the wire, whichever it is.
            Ok(match build(target, &values)? {
                Inbound::Report(report) => {
                    let report = report.attach(FrameKind::object(Concept::Sqlstate, sqlstate));
                    Inbound::Report(match rule {
                        Some(rule) => report.attach(FrameKind::object(Concept::Rule, rule)),
                        None => report,
                    })
                }
                gap @ Inbound::Gap { .. } => gap,
            })
        }
        Failure::Closed(cause) => {
            let target = decide(&MATCH, |_| None).ok_or_else(|| unforeseen("postgres"))?;
            build(target, &[("cause", cause.to_string())])
        }
    }
}

/// The `Raw` in a `D`: `{"condition": …, "params": {…}}`, or nothing when `D` is something else.
fn raw_of(detail: &str) -> Option<Raw> {
    let value: Value = serde_json::from_str(detail).ok()?;
    let name = value.get("condition")?.as_str()?.to_owned();
    let params = value
        .get("params")?
        .as_object()?
        .iter()
        .map(|(n, v)| Some((n.clone(), v.as_str()?.to_owned())))
        .collect::<Option<Vec<_>>>()?;
    Some(Raw { name, params })
}

/// The rule a `D` that holds a condition carries beside it, if it does.
fn rule_of(detail: &str) -> Option<String> {
    let value: Value = serde_json::from_str(detail).ok()?;
    value.get("rule")?.as_str().map(str::to_owned)
}

/// Whether a `D` is a rule of the protocol's specification: `CMT-7`, `TT-1`, `MRG-12`.
fn is_rule(detail: &str) -> bool {
    detail.split_once('-').is_some_and(|(a, n)| {
        !a.is_empty()
            && a.chars().all(|c| c.is_ascii_uppercase())
            && !n.is_empty()
            && n.chars().all(|c| c.is_ascii_digit())
    })
}
