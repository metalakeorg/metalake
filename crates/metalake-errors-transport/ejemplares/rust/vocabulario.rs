// Generated from glossary.toml by metalake-errors-gen: do not edit.
// Boundary: all.

// The `values` of `glossary.toml`: the words of the catalog's enumerations on the wire.

use metalake_errors::{Class, Kind, Retry};

/// The word of a kind.
#[must_use]
pub fn kind(kind: Kind) -> &'static str {
    match kind {
        Kind::Usage => "usage",
        Kind::Conflict => "conflict",
        Kind::Failed => "failed",
        Kind::Unknown => "unknown",
    }
}

/// The word of a retry.
#[must_use]
pub fn retry(retry: Retry) -> &'static str {
    match retry {
        Retry::Never => "never",
        Retry::Call => "call",
        Retry::Transaction => "transaction",
    }
}

/// The word of a class.
#[must_use]
pub fn class(class: Class) -> &'static str {
    match class {
        Class::Condition => "condition",
        Class::Internal => "internal",
        Class::Boundary => "boundary",
    }
}
