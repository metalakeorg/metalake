use std::fmt;

use crate::spec::{Spec, SubSpec};
use crate::types::{ParamValue, ParseError};

pub use crate::conditions::Error;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Raw {
    pub name: String,
    pub params: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DecodeError {
    UnknownCondition(String),
    UnknownSub {
        condition: &'static str,
        sub: String,
    },
    MissingSub(&'static str),
    UnknownParam {
        condition: &'static str,
        param: String,
    },
    MissingParam {
        condition: &'static str,
        param: &'static str,
    },
    BadValue {
        condition: &'static str,
        param: &'static str,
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

    pub(crate) fn need<T: ParamValue>(&self, name: &'static str) -> Result<T, DecodeError> {
        self.take(name)?.ok_or(DecodeError::MissingParam {
            condition: self.spec.name,
            param: name,
        })
    }
}

pub(crate) fn sub_of(spec: &'static Spec, sub: Option<&str>) -> Result<Option<&'static SubSpec>, DecodeError> {
    match sub {
        None => Ok(None),
        Some(s) => spec.sub(s).map(Some).ok_or_else(|| DecodeError::UnknownSub {
            condition: spec.name,
            sub: s.to_owned(),
        }),
    }
}
