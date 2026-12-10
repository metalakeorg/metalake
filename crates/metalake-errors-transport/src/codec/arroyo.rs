//! The arroyo codec, written by hand (CT1): a report into what the connector hands Arroyo, and back from the log
//! MetaLake reads. The capsule crosses the process as one line, the mark and the problem object; Arroyo's domain and
//! retry come from the condition (R4), and nothing reads the meaning of the log's text (CT10).

use serde_json::Value;

use crate::codec::entrada::{Inbound, build, decide, unforeseen};
use crate::codec::predicado::value;
use crate::codec::{Undecoded, problem};
use crate::generado::arroyo::{BUDGET, MARK, MATCH, PROJECT};
use crate::report::Report;

/// What the connector hands Arroyo: the parts of a `DataflowError::ConnectorError`.
#[derive(Debug, PartialEq)]
pub struct Connector {
    /// `domain`.
    pub domain: &'static str,
    /// `retry`.
    pub retry: &'static str,
    /// `error`: the message, then the line with the capsule.
    pub error: String,
}

/// A report as what the connector hands Arroyo.
#[must_use]
pub fn encode(report: &Report) -> Connector {
    let c = report.condition();
    Connector {
        domain: value(&PROJECT, "DataflowError.domain", report),
        retry: value(&PROJECT, "DataflowError.retry", report),
        error: format!("{}\n{}", c.message(), line(report)),
    }
}

/// What is left out of a line beyond its budget: the parameters and the message they render, the frames, the causes.
const OMITTED: [&str; 4] = ["detail", "params", "frames", "causes"];

/// The line that carries the capsule: the mark and the problem object, within the budget (R6). Beyond it, the
/// parameters (and the message that renders them), the frames and the causes are left out whole, never cut, and
/// `omitted` says so.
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

/// The report in a log: the last line that carries a capsule. Arroyo's colours (`ESC [ … m`) are taken out first.
///
/// # Errors
///
/// [`Undecoded`] when the capsule was cut to its budget, or it does not decode. A log without a capsule is an error of
/// Arroyo itself: what `[[boundary.arroyo.match]]` says of it (`PIPELINE_ENGINE_FAILED`), with the log as it came.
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
