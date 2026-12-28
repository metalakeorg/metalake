use std::fmt;

use crate::error::Raw;
use crate::render::render;
use crate::spec::{Class, Kind, Retry, Spec, SubSpec};
use crate::types::{Cause, display};

#[derive(Debug, Clone, Copy)]
pub struct Site {
    file: &'static str,
    line: u32,
}

impl Site {
    pub const UNKNOWN: Site = Site { file: "", line: 0 };

    #[track_caller]
    pub(crate) fn here() -> Self {
        let l = std::panic::Location::caller();
        Self {
            file: l.file(),
            line: l.line(),
        }
    }

    #[must_use]
    pub fn file(&self) -> &'static str {
        self.file
    }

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

pub trait Condition: fmt::Debug + fmt::Display + Send + Sync + 'static {
    fn spec(&self) -> &'static Spec;
    fn sub(&self) -> Option<&'static SubSpec>;
    fn values(&self) -> Vec<Option<String>>;
    fn caused_by(&self) -> Option<&Cause> {
        None
    }
    fn site(&self) -> Site;

    fn name(&self) -> String {
        match self.sub() {
            Some(s) => format!("{}.{}", self.spec().name, s.name),
            None => self.spec().name.to_owned(),
        }
    }
    fn sqlstate(&self) -> &'static str {
        self.spec().sqlstate
    }
    fn kind(&self) -> Kind {
        self.spec().kind
    }
    fn retry(&self) -> Retry {
        self.spec().retry
    }
    fn http(&self) -> u16 {
        self.spec().http
    }
    fn class(&self) -> Class {
        self.spec().class
    }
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
    fn to_raw(&self) -> Raw {
        Raw {
            name: self.name(),
            params: self.params().into_iter().map(|(n, v)| (n.to_owned(), v)).collect(),
        }
    }
}
