//! What every condition is, whatever its parameters: the trait the generated blocks implement, and the
//! behaviour written once on top of it.

use std::fmt;

use crate::error::Raw;
use crate::render::render;
use crate::spec::{Class, Kind, Retry, Spec, SubSpec};
use crate::types::{Cause, display};

/// Where an error was built: the file and line of the constructor's caller (`#[track_caller]`).
///
/// It is provenance, not identity: two errors that differ only in their site are equal.
#[derive(Debug, Clone, Copy)]
pub struct Site {
    file: &'static str,
    line: u32,
}

impl Site {
    /// The site of a decoded error, which was not built here.
    pub const UNKNOWN: Site = Site { file: "", line: 0 };

    #[track_caller]
    pub(crate) fn here() -> Self {
        let l = std::panic::Location::caller();
        Self {
            file: l.file(),
            line: l.line(),
        }
    }

    /// The source file, empty when unknown.
    #[must_use]
    pub fn file(&self) -> &'static str {
        self.file
    }

    /// The line, 0 when unknown.
    #[must_use]
    pub fn line(&self) -> u32 {
        self.line
    }
}

impl PartialEq for Site {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

/// A condition of the catalog. Implemented by the generated blocks; everything else is provided here.
pub trait Condition: fmt::Debug + fmt::Display + Send + Sync + 'static {
    /// The catalog row.
    fn spec(&self) -> &'static Spec;
    /// The subcondition, if any.
    fn sub(&self) -> Option<&'static SubSpec>;
    /// The parameter values in their wire form (lossless): the condition's in canonical order, then the
    /// subcondition's.
    fn values(&self) -> Vec<Option<String>>;
    /// The `cause` parameter, if the condition has one and it is set (named so that it does not clash with the
    /// `cause` setter of those conditions).
    fn caused_by(&self) -> Option<&Cause> {
        None
    }
    /// Where it was built.
    fn site(&self) -> Site;

    /// The full name: `NAME` or `NAME.REASON`.
    fn name(&self) -> String {
        match self.sub() {
            Some(s) => format!("{}.{}", self.spec().name, s.name),
            None => self.spec().name.to_owned(),
        }
    }
    /// The SQLSTATE.
    fn sqlstate(&self) -> &'static str {
        self.spec().sqlstate
    }
    /// The kind of failure.
    fn kind(&self) -> Kind {
        self.spec().kind
    }
    /// Whether repeating helps.
    fn retry(&self) -> Retry {
        self.spec().retry
    }
    /// The HTTP status.
    fn http(&self) -> u16 {
        self.spec().http
    }
    /// Condition, internal or boundary.
    fn class(&self) -> Class {
        self.spec().class
    }
    /// The message: the template of the subcondition (or of the condition) with the values in, each as people read
    /// it (a list's items separated by `, `).
    fn message(&self) -> String {
        let types = self
            .spec()
            .params
            .iter()
            .chain(self.sub().map_or(&[][..], |s| s.params))
            .map(|p| p.ty);
        let shown: Vec<Option<String>> = types
            .zip(self.values())
            .map(|(ty, v)| v.map(|v| display(ty, &v)))
            .collect();
        render(self.sub().map_or(self.spec().message, |s| s.message), &shown)
    }
    /// The parameters that have a value, as `(name, wire form)` pairs in contract order.
    fn params(&self) -> Vec<(&'static str, String)> {
        let names = self
            .spec()
            .params
            .iter()
            .chain(self.sub().map_or(&[][..], |s| s.params))
            .map(|p| p.name);
        names
            .zip(self.values())
            .filter_map(|(n, v)| v.map(|v| (n, v)))
            .collect()
    }
    /// The wire form: the name and the parameters' wire forms, which [`Error::decode`](crate::Error::decode) reads back
    /// without loss.
    fn to_raw(&self) -> Raw {
        Raw {
            name: self.name(),
            params: self.params().into_iter().map(|(n, v)| (n.to_owned(), v)).collect(),
        }
    }
}
