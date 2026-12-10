//! The core of the transport, written by hand (CT2): the capsule that carries one condition up through every layer.
//!
//! A [`Report`] holds a condition, the frames the layers attach on the way up, the report it was caused by, and the
//! instance of this occurrence. It is one pointer wide, it is the error type of every layer (`?` only passes it),
//! and it survives any tunnel: [`Report::downcast`] finds it again in a chain of `source()`.
//!
//! The condition never changes (I3): there is no setter and no `&mut` to it. Frames only grow (I4). The text of a
//! report is the message of its condition and nothing else (CT5); a codec puts the frames and the causes in their
//! slots.

use std::borrow::Cow;
use std::error::Error as StdError;
use std::fmt;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::panic::Location;
use std::sync::atomic::{AtomicU64, Ordering};

use metalake_errors::{Condition, Error};

use crate::generado::concept::Concept;

/// The capsule: one condition, the frames the layers attached, and the report it was caused by.
#[derive(Clone)]
pub struct Report(Box<Inner>);

#[derive(Clone)]
struct Inner {
    condition: Error,
    frames: Vec<Frame>,
    cause: Option<Report>,
    instance: Instance,
    /// Where the condition was built, as a codec received it (`file:line`): a decoded condition's own site is
    /// unknown, and this keeps the one that travelled.
    origin: Option<String>,
}

// I1: one pointer wide, so that `Result<T, Report>` costs what `Result<T, Box<_>>` does.
const _: () = assert!(size_of::<Report>() == size_of::<usize>());

impl Report {
    /// A report of this condition, with no frame, no cause and a new instance.
    #[must_use]
    pub fn new(condition: impl Into<Error>) -> Self {
        Self::of(condition.into(), None, Instance::new())
    }

    /// A report of this condition caused by another report: the one below stays whole, as the cause.
    #[must_use]
    pub fn with_cause(condition: impl Into<Error>, cause: Report) -> Self {
        Self::of(condition.into(), Some(cause), Instance::new())
    }

    /// A report as a codec decodes it: every part as it came, the instance included.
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

    /// The same report, with where its condition was built as it was received (`file:line`).
    #[must_use]
    pub fn with_origin(mut self, site: String) -> Self {
        self.0.origin = Some(site);
        self
    }

    /// Where the condition was built, when a codec received it: the decoded condition's own site is unknown.
    #[must_use]
    pub fn origin(&self) -> Option<&str> {
        self.0.origin.as_deref()
    }

    fn of(condition: Error, cause: Option<Report>, instance: Instance) -> Self {
        Self::decoded(condition, Vec::new(), cause, instance)
    }

    /// Adds a frame: what this layer knows (I4). The condition does not change (I3).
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

    /// The condition, through its trait: name, SQLSTATE, kind, retry, HTTP status, message, parameters.
    #[must_use]
    pub fn condition(&self) -> &dyn Condition {
        self.0.condition.condition()
    }

    /// Whether it is the condition `name`: `NAME` matches the condition and each of its reasons, `NAME.REASON` that
    /// reason alone. What code that decides by an error asks.
    #[must_use]
    pub fn is(&self, name: &str) -> bool {
        let raised = self.condition().name();
        raised == name || raised.strip_prefix(name).is_some_and(|rest| rest.starts_with('.'))
    }

    /// The wire form of one parameter of its condition, if it has a value: with [`Condition::name`], what a test
    /// checks to know which condition was raised, and on what.
    #[must_use]
    pub fn param(&self, name: &str) -> Option<String> {
        self.condition()
            .params()
            .into_iter()
            .find(|(n, _)| *n == name)
            .map(|(_, v)| v)
    }

    /// The condition as the enum of the catalog, to match on.
    #[must_use]
    pub fn error(&self) -> &Error {
        &self.0.condition
    }

    /// The value of the first object frame of `concept`: what a layer said of the failure, as `RULE CMT-7` or
    /// `SQLSTATE 40001`, which a boundary's codec adds beside the condition.
    #[must_use]
    pub fn object(&self, concept: Concept) -> Option<&str> {
        self.object_of(concept)
    }

    /// The rule of the specification a refusal of the protocol applies, as the wire says it (its RULE frame).
    #[must_use]
    pub fn rule(&self) -> Option<&str> {
        self.object_of(Concept::Rule)
    }

    /// The SQLSTATE a refusal came with on the wire, the specification's (its SQLSTATE frame), which a condition's own
    /// SQLSTATE need not be.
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

    /// The frames, in the order they were attached.
    #[must_use]
    pub fn frames(&self) -> &[Frame] {
        &self.0.frames
    }

    /// The report this one was caused by.
    #[must_use]
    pub fn cause(&self) -> Option<&Report> {
        self.0.cause.as_ref()
    }

    /// The instance of this occurrence.
    #[must_use]
    pub fn instance(&self) -> Instance {
        self.0.instance
    }

    /// The reports from this one down to the deepest cause.
    pub fn chain(&self) -> impl Iterator<Item = &Report> {
        std::iter::successors(Some(self), |r| Report::cause(r))
    }

    /// The report in a chain of errors, wherever a tunnel put it (I6): walks `source()` from the top and stops at
    /// the first report, whether it is the error itself or held in an `Arc`.
    #[must_use]
    pub fn downcast<'a>(error: &'a (dyn StdError + 'static)) -> Option<&'a Report> {
        let mut current = Some(error);
        while let Some(e) = current {
            if let Some(found) = Self::held(e) {
                return Some(found);
            }
            // `io::Error::other(report)` is a tunnel too, but its `source()` skips the error it holds and gives that
            // error's source: the report is reached through `get_ref()`.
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

    /// The report this error is, or holds in an `Arc`.
    fn held<'a>(error: &'a (dyn StdError + 'static)) -> Option<&'a Report> {
        error
            .downcast_ref::<Report>()
            .or_else(|| error.downcast_ref::<std::sync::Arc<Report>>().map(AsRef::as_ref))
    }
}

/// Two reports are equal when their conditions, frames, causes and instances are: where the condition was built is
/// provenance, not identity.
impl PartialEq for Report {
    fn eq(&self, other: &Self) -> bool {
        let (a, b) = (&self.0, &other.0);
        a.condition == b.condition && a.frames == b.frames && a.cause == b.cause && a.instance == b.instance
    }
}

/// The text of a report is its condition's message, and nothing else (CT5).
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

/// The source is the report below, or else the foreign error the condition keeps in its `cause` (CT3, I7).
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

/// A source path as it travels: with `/`, whatever the system that compiled it (it allocates only where the
/// separator is `\`).
#[must_use]
pub fn portable(file: &'static str) -> Cow<'static, str> {
    if file.contains('\\') {
        Cow::Owned(file.replace('\\', "/"))
    } else {
        Cow::Borrowed(file)
    }
}

/// What a layer attached to a report, and where.
#[derive(Debug, Clone, PartialEq)]
pub struct Frame {
    kind: FrameKind,
    site: (Cow<'static, str>, u32),
}

impl Frame {
    /// A frame as a codec decodes it.
    #[must_use]
    pub fn decoded(kind: FrameKind, file: String, line: u32) -> Self {
        Self {
            kind,
            site: (Cow::Owned(file), line),
        }
    }

    /// What the frame says.
    #[must_use]
    pub fn kind(&self) -> &FrameKind {
        &self.kind
    }

    /// The file and line of the layer that attached it.
    #[must_use]
    pub fn site(&self) -> (&str, u32) {
        (&self.site.0, self.site.1)
    }
}

/// What a frame says: an object of the catalog's glossary with its value, an operation, or a span in a statement.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum FrameKind {
    /// A concept of the catalog's glossary and its value: `TABLE demo.t`, `REF main`.
    Object {
        /// The concept.
        concept: Concept,
        /// Its value, in its wire form.
        value: String,
    },
    /// What the layer was doing.
    Operation(String),
    /// Where in a statement, 1-based.
    Span {
        /// The line.
        line: u32,
        /// The column.
        column: u32,
    },
}

impl FrameKind {
    /// An object frame.
    #[must_use]
    pub fn object(concept: Concept, value: impl Into<String>) -> Self {
        Self::Object {
            concept,
            value: value.into(),
        }
    }

    /// An operation frame.
    #[must_use]
    pub fn operation(text: impl Into<String>) -> Self {
        Self::Operation(text.into())
    }

    /// A span frame.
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

/// The identifier of one occurrence: 128 bits, written as 32 hexadecimal digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Instance(u128);

impl Instance {
    /// A new instance: unique in the process and unpredictable across processes.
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

    /// The instance a codec read back.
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
