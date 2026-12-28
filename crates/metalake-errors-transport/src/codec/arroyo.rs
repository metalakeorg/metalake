use serde_json::Value;

use crate::codec::entrada::{Inbound, build, decide, unforeseen};
use crate::codec::predicado::value;
use crate::codec::{Undecoded, problem};
use crate::generado::arroyo::{BUDGET, MARK, MATCH, PROJECT};
use crate::report::Report;

#[derive(Debug, PartialEq)]
pub struct Connector {
    pub domain: &'static str,
    pub retry: &'static str,
    pub error: String,
}

#[must_use]
pub fn encode(report: &Report) -> Connector {
    let c = report.condition();
    Connector {
        domain: value(&PROJECT, "DataflowError.domain", report),
        retry: value(&PROJECT, "DataflowError.retry", report),
        error: format!("{}\n{}", c.message(), line(report)),
    }
}

const OMITTED: [&str; 4] = ["detail", "params", "frames", "causes"];

#[must_use]
pub fn line(report: &Report) -> String {
    let body = problem::ordered(report);
    let whole = format!("{MARK}{body}");
    if whole.len() <= BUDGET {
        return whole;
    }
    let mut short = body;
    for member in OMITTED {
        short.remove(member);
    }
    short.push(
        "omitted",
        problem::Json::List(OMITTED.iter().map(|m| problem::Json::Text((*m).to_owned())).collect()),
    );
    format!("{MARK}{short}")
}

pub fn decode(log: &str) -> Result<Inbound, Undecoded> {
    let plain = without_escapes(log);
    let Some(found) = plain
        .lines()
        .rev()
        .find_map(|l| l.find(MARK).map(|at| &l[at + MARK.len()..]))
    else {
        let target = decide(&MATCH, |_| None).ok_or_else(|| unforeseen("arroyo"))?;
        return build(target, &[("cause", plain.trim().to_owned())]);
    };
    let value: Value = serde_json::from_str(found).map_err(|e| Undecoded::Malformed(format!("the capsule: {e}")))?;
    if value.get("omitted").is_some() {
        return Err(Undecoded::Malformed("the capsule left its parameters out (R6)".into()));
    }
    problem::decode(&value).map(Inbound::Report)
}

fn without_escapes(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            for c in chars.by_ref() {
                if c.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}
