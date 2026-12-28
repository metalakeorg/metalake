use serde_json::Value;

use crate::codec::Undecoded;
use crate::codec::entrada::{Inbound, Match, Value as Slot, build, decide, unforeseen};
use crate::generado::{credenciales_nube, flink, trino};

#[derive(Debug)]
pub struct Answer<'a> {
    pub engine: &'a str,
    pub url: &'a str,
    pub status: Option<u16>,
    pub body: &'a str,
}

pub fn decode(answer: &Answer<'_>) -> Result<Inbound, Undecoded> {
    by(&trino::MATCH, "trino", answer)
}

pub fn flink(answer: &Answer<'_>) -> Result<Inbound, Undecoded> {
    by(&flink::MATCH, "flink", answer)
}

pub fn cloud(answer: &Answer<'_>) -> Result<Inbound, Undecoded> {
    by(&credenciales_nube::MATCH, "credenciales-nube", answer)
}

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
    if let Some(name) = error_name(answer.body) {
        values.push(("error_class", name));
    }
    build(target, &values)
}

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

fn error_name(body: &str) -> Option<String> {
    let value = serde_json::from_str::<Value>(body).ok()?;
    Some(value.get("error")?.get("errorName")?.as_str()?.to_owned())
}
