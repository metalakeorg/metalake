//! The vectors' emitter: `vectores.json`, the contract's `[vector]` rows as data every language's runner reads (paso
//! 8). The runners, one per language and written by hand, put each vector through their codec: the generator gives
//! the expectations, never the code that meets them (CT1).

use std::fmt::Write as _;

use crate::transport::read::{Contract, Vector};

/// A JSON string.
fn text(s: &str) -> String {
    let mut o = String::from('"');
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            '\n' => o.push_str("\\n"),
            c if u32::from(c) < 0x20 => {
                let _ = write!(o, "\\u{:04x}", u32::from(c));
            }
            c => o.push(c),
        }
    }
    o.push('"');
    o
}

fn object(pairs: &[(String, String)]) -> String {
    let fields: Vec<String> = pairs.iter().map(|(k, v)| format!("{}: {}", text(k), text(v))).collect();
    format!("{{{}}}", fields.join(", "))
}

fn vector(v: &Vector) -> String {
    let codec: Vec<String> = v.codec.iter().map(|c| text(c)).collect();
    format!(
        "{{\"id\": {}, \"boundary\": {}, \"condition\": {}, \"codec\": [{}], \"params\": {}, \"slot\": {}}}",
        text(&v.id),
        text(&v.boundary),
        text(&v.condition),
        codec.join(", "),
        object(&v.params),
        object(&v.slot)
    )
}

/// `vectores.json`: one vector per line, in the order of the contract.
#[must_use]
pub fn file(contract: &Contract) -> String {
    let rows: Vec<String> = contract.vectors.iter().map(|v| format!("  {}", vector(v))).collect();
    format!("{{\"vectors\": [\n{}\n]}}\n", rows.join(",\n"))
}
