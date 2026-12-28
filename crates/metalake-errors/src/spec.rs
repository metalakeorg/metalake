#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Class {
    Condition,
    Internal,
    Boundary,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Kind {
    Usage,
    Conflict,
    Failed,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Retry {
    Never,
    Transaction,
    Call,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Seg {
    Lit(&'static str),
    Mark(usize),
    Opt(&'static [Seg]),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParamSpec {
    pub name: &'static str,
    pub ty: &'static str,
    pub optional: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubSpec {
    pub name: &'static str,
    pub message: &'static [Seg],
    pub params: &'static [ParamSpec],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Spec {
    pub name: &'static str,
    pub class: Class,
    pub area: &'static str,
    pub sqlstate: &'static str,
    pub kind: Kind,
    pub retry: Retry,
    pub http: u16,
    pub aligned: Option<&'static str>,
    pub rules: &'static [&'static str],
    pub message: &'static [Seg],
    pub params: &'static [ParamSpec],
    pub subs: &'static [SubSpec],
}

impl Spec {
    #[must_use]
    pub fn sub(&self, name: &str) -> Option<&'static SubSpec> {
        self.subs.iter().find(|s| s.name == name)
    }
}
