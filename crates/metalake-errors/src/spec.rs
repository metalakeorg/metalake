//! The catalog row of a condition: everything `conditions.toml` says about it, as constant data.

/// Which part of MetaLake a condition belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Class {
    /// A condition a user or an operator can act on.
    Condition,
    /// A broken invariant of MetaLake: a bug.
    Internal,
    /// A failure of a foreign system at MetaLake's boundary.
    Boundary,
}

/// What kind of failure a condition is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Kind {
    /// The request is wrong: the caller fixes it.
    Usage,
    /// Another writer changed what this one read.
    Conflict,
    /// Something failed that the caller cannot fix by changing the request.
    Failed,
    /// It is not known whether the operation took effect.
    Unknown,
}

/// Whether repeating helps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Retry {
    /// Repeating gives the same error.
    Never,
    /// Repeat the whole transaction.
    Transaction,
    /// Repeat the call.
    Call,
}

/// A piece of a message template, already parsed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Seg {
    /// Literal text.
    Lit(&'static str),
    /// The value of the parameter at this index (the condition's parameters, then its subcondition's).
    Mark(usize),
    /// A part that is left out when a parameter inside it has no value (`[...]` in the template).
    Opt(&'static [Seg]),
}

/// A parameter of a condition or of a subcondition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParamSpec {
    /// Its name in the contract.
    pub name: &'static str,
    /// Its vocabulary type.
    pub ty: &'static str,
    /// Whether it can be absent.
    pub optional: bool,
}

/// A subcondition: a reason inside a condition, with its message and the parameters it adds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubSpec {
    /// Its reason, the part of the name after the dot.
    pub name: &'static str,
    /// Its message template.
    pub message: &'static [Seg],
    /// The parameters it adds to the condition's.
    pub params: &'static [ParamSpec],
}

/// The catalog row of a condition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Spec {
    /// The stable name.
    pub name: &'static str,
    /// Condition, internal or boundary.
    pub class: Class,
    /// The area of MetaLake it belongs to.
    pub area: &'static str,
    /// The SQLSTATE.
    pub sqlstate: &'static str,
    /// The kind of failure.
    pub kind: Kind,
    /// Whether repeating helps.
    pub retry: Retry,
    /// The HTTP status.
    pub http: u16,
    /// A condition of another system with exactly this meaning (`spark:COLUMN_NOT_FOUND`).
    pub aligned: Option<&'static str>,
    /// The rules of the specification its refusals break (`CMT-6`), none for a condition no rule governs.
    pub rules: &'static [&'static str],
    /// The message template.
    pub message: &'static [Seg],
    /// The parameters, in canonical order.
    pub params: &'static [ParamSpec],
    /// The subconditions.
    pub subs: &'static [SubSpec],
}

impl Spec {
    /// The subcondition with this reason.
    #[must_use]
    pub fn sub(&self, name: &str) -> Option<&'static SubSpec> {
        self.subs.iter().find(|s| s.name == name)
    }
}
