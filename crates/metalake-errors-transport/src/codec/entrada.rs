use metalake_errors::{CATALOG, Cause, Error, Raw, UnknownCondition};

use crate::codec::Undecoded;
pub use crate::codec::predicado::{Example, Match, Target, Value, When, decide, decide_with};
use crate::report::Report;

#[derive(Debug, PartialEq)]
pub enum Inbound {
    Report(Report),
    Gap {
        gap: &'static str,
        fields: Vec<(String, String)>,
    },
}

#[must_use]
pub fn unforeseen(boundary: &str) -> Undecoded {
    Undecoded::Malformed(format!("{boundary}: no match of transport.toml holds"))
}

pub fn build(target: Target, values: &[(&str, String)]) -> Result<Inbound, Undecoded> {
    let name = match target {
        Target::Gap(gap) => {
            let fields = values.iter().map(|(n, v)| ((*n).to_owned(), v.clone())).collect();
            return Ok(Inbound::Gap { gap, fields });
        }
        Target::Condition(name) => name,
    };
    let (base, reason) = name.split_once('.').map_or((name, None), |(b, r)| (b, Some(r)));
    let spec = CATALOG
        .iter()
        .find(|s| s.name == base)
        .ok_or_else(|| Undecoded::Malformed(format!("{name} is not a condition of the catalog")))?;
    let sub = reason.and_then(|r| spec.subs.iter().find(|s| s.name == r));
    let declared: Vec<&str> = spec
        .params
        .iter()
        .chain(sub.map_or(&[][..], |s| s.params))
        .map(|p| p.name)
        .collect();
    let params = values
        .iter()
        .filter(|(n, _)| declared.contains(n))
        .map(|(n, v)| ((*n).to_owned(), v.clone()))
        .collect();
    let raw = Raw {
        name: name.to_owned(),
        params,
    };
    match Error::decode(&raw) {
        Ok(condition) => Ok(Inbound::Report(Report::new(condition))),
        Err(e) => Err(Undecoded::Malformed(format!("{name}: {e}"))),
    }
}

#[must_use]
pub fn unknown(raw: &Raw) -> Error {
    let condition = UnknownCondition::new(raw.name.as_str());
    let params: Vec<String> = raw.params.iter().map(|(n, v)| format!("{n}={v}")).collect();
    if params.is_empty() {
        condition.into()
    } else {
        condition.cause(Cause::foreign(params.join(", "))).into()
    }
}
