use metalake_errors::{Cause, Error, Raw};
use serde_json::Value;

use crate::codec::Undecoded;
use crate::codec::entrada::{Inbound, Value as Slot, build, decide, unforeseen, unknown};
use crate::generado::concept::Concept;
use crate::generado::postgres::MATCH;
use crate::report::{FrameKind, Report};

#[derive(Debug)]
pub enum Failure<'a> {
    Response {
        sqlstate: &'a str,
        message: &'a str,
        detail: Option<&'a str>,
        constraint: Option<&'a str>,
    },
    Closed(Cause),
}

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
            let rule = detail.filter(|d| is_rule(d));
            if let Some(rule) = rule {
                values.push(("rule", rule.to_owned()));
            }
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

fn rule_of(detail: &str) -> Option<String> {
    let value: Value = serde_json::from_str(detail).ok()?;
    value.get("rule")?.as_str().map(str::to_owned)
}

fn is_rule(detail: &str) -> bool {
    detail.split_once('-').is_some_and(|(a, n)| {
        !a.is_empty()
            && a.chars().all(|c| c.is_ascii_uppercase())
            && !n.is_empty()
            && n.chars().all(|c| c.is_ascii_digit())
    })
}
