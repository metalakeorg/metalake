//! What every inbound table needs, written by hand (CT1, CT11): the predicates on a boundary's discriminator, what a
//! rule leads to, and the one builder that turns what a boundary brought into the report of a condition.
//!
//! A generated table is data: rules of `(predicate, target)`. The builder fills the parameters the condition
//! declares, by name, from the values the boundary brought, and lets [`Error::decode`] check them: no code per
//! condition, and no reading of the meaning of a message (CT10).

use metalake_errors::{CATALOG, Cause, Error, Raw, UnknownCondition};

use crate::codec::Undecoded;
pub use crate::codec::predicado::{Example, Match, Target, Value, When, decide, decide_with};
use crate::report::Report;

/// What an inbound codec gives.
#[derive(Debug, PartialEq)]
pub enum Inbound {
    /// The report of a condition.
    Report(Report),
    /// A gap: no condition yet; the values the boundary brought, whole, for when there is one.
    Gap {
        /// The gap of `transport.toml`.
        gap: &'static str,
        /// The values the boundary brought.
        fields: Vec<(String, String)>,
    },
}

/// What a codec gives when no row holds: the boundary brought something its table does not foresee.
#[must_use]
pub fn unforeseen(boundary: &str) -> Undecoded {
    Undecoded::Malformed(format!("{boundary}: no match of transport.toml holds"))
}

/// The inbound result of a target, from the values the boundary brought: the condition's parameters are taken from
/// them by name; values the condition does not declare stay out.
///
/// # Errors
///
/// [`Undecoded`] when the target names no condition of the catalog, or the values lack a required parameter.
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

/// The condition of a wire form this catalog does not know (a name of another version, H8): `UNKNOWN_CONDITION`, with
/// the name as it came and its parameters as its cause, so that nothing of it is lost.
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
