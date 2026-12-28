use std::borrow::Cow;
use std::error::Error as StdError;
use std::fmt;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::panic::Location;
use std::sync::atomic::{AtomicU64, Ordering};

use metalake_errors::{Condition, Error};

use crate::generado::concept::Concept;

#[derive(Clone)]
pub struct Report(Box<Inner>);

#[derive(Clone)]
struct Inner {
    condition: Error,
    frames: Vec<Frame>,
    cause: Option<Report>,
    instance: Instance,
    origin: Option<String>,
}

const _: () = assert!(size_of::<Report>() == size_of::<usize>());

impl Report {
    #[must_use]
    pub fn new(condition: impl Into<Error>) -> Self {
        Self::of(condition.into(), None, Instance::new())
    }

    #[must_use]
    pub fn with_cause(condition: impl Into<Error>, cause: Report) -> Self {
        Self::of(condition.into(), Some(cause), Instance::new())
    }

    #[must_use]
    pub fn decoded(condition: Error, frames: Vec<Frame>, cause: Option<Report>, instance: Instance) -> Self {
        Self(Box::new(Inner {
            condition,
            frames,
            cause,
            instance,
            origin: None,
        }))
    }

    #[must_use]
    pub fn with_origin(mut self, site: String) -> Self {
        self.0.origin = Some(site);
        self
    }

    #[must_use]
    pub fn origin(&self) -> Option<&str> {
        self.0.origin.as_deref()
    }

    fn of(condition: Error, cause: Option<Report>, instance: Instance) -> Self {
        Self::decoded(condition, Vec::new(), cause, instance)
    }

    #[must_use]
    #[track_caller]
    pub fn attach(mut self, kind: impl Into<FrameKind>) -> Self {
        let at = Location::caller();
        self.0.frames.push(Frame {
            kind: kind.into(),
            site: (portable(at.file()), at.line()),
        });
        self
    }

    #[must_use]
    pub fn condition(&self) -> &dyn Condition {
        self.0.condition.condition()
    }

    #[must_use]
    pub fn is(&self, name: &str) -> bool {
        let raised = self.condition().name();
        raised == name || raised.strip_prefix(name).is_some_and(|rest| rest.starts_with('.'))
    }

    #[must_use]
    pub fn param(&self, name: &str) -> Option<String> {
        self.condition()
            .params()
            .into_iter()
            .find(|(n, _)| *n == name)
            .map(|(_, v)| v)
    }

    #[must_use]
    pub fn error(&self) -> &Error {
        &self.0.condition
    }

    #[must_use]
    pub fn object(&self, concept: Concept) -> Option<&str> {
        self.object_of(concept)
    }

    #[must_use]
    pub fn rule(&self) -> Option<&str> {
        self.object_of(Concept::Rule)
    }

    #[must_use]
    pub fn wire_sqlstate(&self) -> Option<&str> {
        self.object_of(Concept::Sqlstate)
    }

    fn object_of(&self, concept: Concept) -> Option<&str> {
        self.frames().iter().find_map(|f| match f.kind() {
            FrameKind::Object { concept: c, value } if *c == concept => Some(value.as_str()),
            _ => None,
        })
    }

    #[must_use]
    pub fn frames(&self) -> &[Frame] {
        &self.0.frames
    }

    #[must_use]
    pub fn cause(&self) -> Option<&Report> {
        self.0.cause.as_ref()
    }

    #[must_use]
    pub fn instance(&self) -> Instance {
        self.0.instance
    }

    pub fn chain(&self) -> impl Iterator<Item = &Report> {
        std::iter::successors(Some(self), |r| Report::cause(r))
    }

    #[must_use]
    pub fn downcast<'a>(error: &'a (dyn StdError + 'static)) -> Option<&'a Report> {
        let mut current = Some(error);
        while let Some(e) = current {
            if let Some(found) = Self::held(e) {
                return Some(found);
            }
            if let Some(found) = e.downcast_ref::<std::io::Error>().and_then(std::io::Error::get_ref) {
                let found: &(dyn StdError + 'static) = found;
                if let Some(report) = Self::held(found) {
                    return Some(report);
                }
            }
            current = e.source();
        }
        None
    }

    fn held<'a>(error: &'a (dyn StdError + 'static)) -> Option<&'a Report> {
        error
            .downcast_ref::<Report>()
            .or_else(|| error.downcast_ref::<std::sync::Arc<Report>>().map(AsRef::as_ref))
    }
}

impl PartialEq for Report {
    fn eq(&self, other: &Self) -> bool {
        let (a, b) = (&self.0, &other.0);
        a.condition == b.condition && a.frames == b.frames && a.cause == b.cause && a.instance == b.instance
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.condition().message())
    }
}

impl fmt::Debug for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Report")
            .field("condition", &self.condition().name())
            .field("params", &self.condition().params())
            .field("frames", &self.0.frames)
            .field("cause", &self.0.cause)
            .field("instance", &self.0.instance)
            .finish()
    }
}

impl StdError for Report {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match &self.0.cause {
            Some(report) => Some(report),
            None => self
                .condition()
                .caused_by()
                .and_then(|c| c.error())
                .map(|e| e as &(dyn StdError + 'static)),
        }
    }
}

#[must_use]
pub fn portable(file: &'static str) -> Cow<'static, str> {
    if file.contains('\\') {
        Cow::Owned(file.replace('\\', "/"))
    } else {
        Cow::Borrowed(file)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Frame {
    kind: FrameKind,
    site: (Cow<'static, str>, u32),
}

impl Frame {
    #[must_use]
    pub fn decoded(kind: FrameKind, file: String, line: u32) -> Self {
        Self {
            kind,
            site: (Cow::Owned(file), line),
        }
    }

    #[must_use]
    pub fn kind(&self) -> &FrameKind {
        &self.kind
    }

    #[must_use]
    pub fn site(&self) -> (&str, u32) {
        (&self.site.0, self.site.1)
    }
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum FrameKind {
    Object { concept: Concept, value: String },
    Operation(String),
    Span { line: u32, column: u32 },
}

impl FrameKind {
    #[must_use]
    pub fn object(concept: Concept, value: impl Into<String>) -> Self {
        Self::Object {
            concept,
            value: value.into(),
        }
    }

    #[must_use]
    pub fn operation(text: impl Into<String>) -> Self {
        Self::Operation(text.into())
    }

    #[must_use]
    pub fn span(line: u32, column: u32) -> Self {
        Self::Span { line, column }
    }
}

impl fmt::Display for FrameKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Object { concept, value } => write!(f, "{} {value}", concept.name()),
            Self::Operation(text) => f.write_str(text),
            Self::Span { line, column } => write!(f, "line {line}, column {column}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Instance(u128);

impl Instance {
    #[must_use]
    pub fn new() -> Self {
        static COUNT: AtomicU64 = AtomicU64::new(0);
        let n = COUNT.fetch_add(1, Ordering::Relaxed);
        let half = |salt: u64| {
            let mut h = RandomState::new().build_hasher();
            h.write_u64(n);
            h.write_u64(salt);
            u128::from(h.finish())
        };
        Self((half(0) << 64) | half(1))
    }

    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        (text.len() == 32)
            .then(|| u128::from_str_radix(text, 16).ok())
            .flatten()
            .map(Self)
    }
}

impl Default for Instance {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for Instance {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}", self.0)
    }
}
