//! The rows of `transport.toml`, written by hand (CT1, CT11): the predicates of its `match` rows (on a slot of what
//! a boundary brought) and of its `project` rows (on a part of the capsule), and the one reader of each table. A
//! generated table is data; these read it.

use crate::generado::vocabulario;
use crate::report::Report;

/// The value a boundary brought in one slot of its discriminator: text or an integer, the shapes `is` compares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Value<'a> {
    /// A text slot (`C`, `errorClass`, …).
    Text(&'a str),
    /// An integer slot (`status-http`, `code`, `estado-de-salida`).
    Integer(i64),
}

/// The predicate of a `match` row of `transport.toml` (CT11).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum When {
    /// `is`: the slot's value is one of these.
    Is(&'static [Value<'static>]),
    /// `mark`: the slot's text starts with this.
    Mark(&'static str),
    /// `present`: the slot came (`true`) or did not (`false`).
    Present(bool),
    /// `otherwise`: always; the last row.
    Otherwise,
}

impl When {
    /// Whether the slot's value (or its absence) satisfies the predicate.
    #[must_use]
    pub fn holds(self, value: Option<Value<'_>>) -> bool {
        match self {
            Self::Is(values) => value.is_some_and(|v| values.contains(&v)),
            Self::Mark(mark) => matches!(value, Some(Value::Text(t)) if t.starts_with(mark)),
            Self::Present(present) => value.is_some() == present,
            Self::Otherwise => true,
        }
    }
}

/// Where an inbound rule leads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    /// The condition of this name (`NAME` or `NAME.REASON`).
    Condition(&'static str),
    /// A gap of the contract: the condition the catalog does not have yet (`transport.toml`, `[gap]`).
    Gap(&'static str),
}

/// A `match` row: the slot it tests (none for `otherwise`), its predicate, and where it leads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Match {
    /// The slot of the discriminator.
    pub slot: Option<&'static str>,
    /// The predicate.
    pub when: When,
    /// Its `condition` or its `gap`.
    pub target: Target,
}

/// The target of the first row that holds, given the value of each slot; none when no row holds (the codec says
/// so: it does not guess, CT10).
#[must_use]
pub fn decide<'a>(rows: &[Match], slot: impl Fn(&str) -> Option<Value<'a>>) -> Option<Target> {
    rows.iter()
        .find(|row| row.when.holds(row.slot.and_then(&slot)))
        .map(|row| row.target)
}

/// A `project` row: the slot it gives a value to, the part of the capsule it tests (none for `otherwise`), its
/// predicate, and the value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Project<T: 'static> {
    /// The slot of the boundary's standard.
    pub slot: &'static str,
    /// The part of the capsule.
    pub part: Option<&'static str>,
    /// The predicate.
    pub when: When,
    /// The slot's value.
    pub value: T,
}

/// The value of a part of the capsule that a `project` row can test: the five with closed values (K13), as they
/// travel (the glossary's words, CT8; the HTTP status as an integer).
#[must_use]
pub fn part(report: &Report, part: &str) -> Option<Value<'static>> {
    let c = report.condition();
    Some(match part {
        "condition.name" => Value::Text(c.spec().name),
        "condition.kind" => Value::Text(vocabulario::kind(c.kind())),
        "condition.retry" => Value::Text(vocabulario::retry(c.retry())),
        "condition.class" => Value::Text(vocabulario::class(c.class())),
        "condition.http" => Value::Integer(c.http().into()),
        _ => return None,
    })
}

/// The value a report gives a slot: that of the first row for the slot that holds.
///
/// # Panics
///
/// Never for a table the generator wrote: a projection of `transport.toml` is total (K13), and the generator refuses
/// one that is not.
#[must_use]
pub fn value<T: Copy>(rows: &[Project<T>], slot: &str, report: &Report) -> T {
    rows.iter()
        .filter(|row| row.slot == slot)
        .find(|row| row.when.holds(row.part.and_then(|p| part(report, p))))
        .map(|row| row.value)
        .expect("K13: a projection of transport.toml is total")
}
