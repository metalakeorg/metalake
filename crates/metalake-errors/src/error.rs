//! The wire form of a condition and its decoding, written once. The `Error` enum itself is generated (in
//! `conditions.rs`), because it has one variant per condition.

use std::fmt;

use crate::spec::{Spec, SubSpec};
use crate::types::{ParamValue, ParseError};

pub use crate::conditions::Error;

/// A condition as text: its full name and its parameters. What travels in Postgres' `detail`, in the API and in
/// logs, and what [`Error::decode`] reads back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Raw {
    /// `NAME` or `NAME.REASON` (an obsolete name is resolved through the aliases).
    pub name: String,
    /// `(parameter, text)` pairs.
    pub params: Vec<(String, String)>,
}

/// Why a wire form does not decode into a condition.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DecodeError {
    /// No condition has this name, and no alias leads to one.
    UnknownCondition(String),
    /// The condition has no subcondition with this reason.
    UnknownSub {
        /// The condition.
        condition: &'static str,
        /// The reason that is not one of its subconditions.
        sub: String,
    },
    /// The condition requires a subcondition (an internal one) and none was given.
    MissingSub(&'static str),
    /// A parameter the condition (or its subcondition) does not have.
    UnknownParam {
        /// The condition.
        condition: &'static str,
        /// The parameter.
        param: String,
    },
    /// A required parameter is missing.
    MissingParam {
        /// The condition.
        condition: &'static str,
        /// The parameter.
        param: &'static str,
    },
    /// A parameter's text is not a value of its type.
    BadValue {
        /// The condition.
        condition: &'static str,
        /// The parameter.
        param: &'static str,
        /// Why.
        error: ParseError,
    },
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownCondition(n) => write!(f, "unknown condition {n}"),
            Self::UnknownSub { condition, sub } => write!(f, "{condition} has no subcondition {sub}"),
            Self::MissingSub(c) => write!(f, "{c} requires a subcondition"),
            Self::UnknownParam { condition, param } => write!(f, "{condition} has no parameter {param}"),
            Self::MissingParam { condition, param } => write!(f, "{condition} requires {param}"),
            Self::BadValue {
                condition,
                param,
                error,
            } => write!(f, "{condition}: {param}: {error}"),
        }
    }
}

impl std::error::Error for DecodeError {}

/// The parameters of a wire form, checked against the condition (and subcondition) they decode into.
pub(crate) struct Params<'a> {
    spec: &'static Spec,
    pairs: &'a [(String, String)],
}

impl<'a> Params<'a> {
    pub(crate) fn new(
        spec: &'static Spec,
        sub: Option<&'static SubSpec>,
        pairs: &'a [(String, String)],
    ) -> Result<Self, DecodeError> {
        let known = |n: &str| {
            spec.params
                .iter()
                .chain(sub.map_or(&[][..], |s| s.params))
                .any(|p| p.name == n)
        };
        if let Some((n, _)) = pairs.iter().find(|(n, _)| !known(n)) {
            return Err(DecodeError::UnknownParam {
                condition: spec.name,
                param: n.clone(),
            });
        }
        Ok(Self { spec, pairs })
    }

    /// An optional parameter.
    pub(crate) fn take<T: ParamValue>(&self, name: &'static str) -> Result<Option<T>, DecodeError> {
        match self.pairs.iter().find(|(n, _)| n == name) {
            None => Ok(None),
            Some((_, text)) => T::parse(text).map(Some).map_err(|error| DecodeError::BadValue {
                condition: self.spec.name,
                param: name,
                error,
            }),
        }
    }

    /// A required parameter.
    pub(crate) fn need<T: ParamValue>(&self, name: &'static str) -> Result<T, DecodeError> {
        self.take(name)?.ok_or(DecodeError::MissingParam {
            condition: self.spec.name,
            param: name,
        })
    }
}

/// The subcondition a reason names, for a condition.
pub(crate) fn sub_of(spec: &'static Spec, sub: Option<&str>) -> Result<Option<&'static SubSpec>, DecodeError> {
    match sub {
        None => Ok(None),
        Some(s) => spec.sub(s).map(Some).ok_or_else(|| DecodeError::UnknownSub {
            condition: spec.name,
            sub: s.to_owned(),
        }),
    }
}
