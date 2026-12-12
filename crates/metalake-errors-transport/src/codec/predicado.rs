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

/// A `match` row: the slot it tests (none for `otherwise`), its predicate, and where it leads. A row may also hold a
/// `pattern` on the text of the slot `on`: the template of a foreign error, as the inventory of its pinned version
/// gives it, whose groups give the `params` they name, in order (a template is matched whole, never read for meaning).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Match {
    /// The slot of the discriminator.
    pub slot: Option<&'static str>,
    /// The predicate.
    pub when: When,
    /// The slot whose text `pattern` is matched against.
    pub on: Option<&'static str>,
    /// The template, as a regular expression matched whole.
    pub pattern: Option<&'static str>,
    /// The parameters its groups give, in order.
    pub params: &'static [&'static str],
    /// Its `condition` or its `gap`.
    pub target: Target,
}

/// A `match` row with a pattern, as the inventory gave it: what the slot holds, an example of the text, and the
/// values its groups give. The generator writes them; a test puts each through [`decide_with`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Example {
    /// The row of `MATCH` it is for.
    pub row: usize,
    /// The value of the row's slot (its first `is`).
    pub slot: &'static str,
    /// The example of the text.
    pub text: &'static str,
    /// The parameters the row gives for it.
    pub params: &'static [(&'static str, &'static str)],
}

/// The target of the first row that holds, given the value of each slot; none when no row holds (the codec says
/// so: it does not guess, CT10).
#[must_use]
pub fn decide<'a>(rows: &[Match], slot: impl Fn(&str) -> Option<Value<'a>>) -> Option<Target> {
    decide_with(rows, slot).map(|(target, _)| target)
}

/// [`decide`], with the values the groups of the row's pattern gave, by the parameter each names.
#[must_use]
pub fn decide_with<'a>(
    rows: &[Match],
    slot: impl Fn(&str) -> Option<Value<'a>>,
) -> Option<(Target, Vec<(&'static str, String)>)> {
    rows.iter().find_map(|row| {
        if !row.when.holds(row.slot.and_then(&slot)) {
            return None;
        }
        let Some(pattern) = row.pattern else {
            return Some((row.target, Vec::new()));
        };
        let Some(Value::Text(text)) = row.on.and_then(&slot) else {
            return None;
        };
        let captures = compiled(pattern).captures(text)?;
        let values = row
            .params
            .iter()
            .enumerate()
            .filter_map(|(i, name)| captures.get(i + 1).map(|m| (*name, m.as_str().to_owned())))
            .collect();
        Some((row.target, values))
    })
}

/// A pattern of a generated table, compiled once. The generator compiled each already, and refuses one that does not.
fn compiled(pattern: &'static str) -> regex::Regex {
    static CACHE: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<&'static str, regex::Regex>>> =
        std::sync::LazyLock::new(Default::default);
    let mut cache = CACHE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    cache
        .entry(pattern)
        .or_insert_with(|| regex::Regex::new(pattern).expect("the generator compiled every pattern"))
        .clone()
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
