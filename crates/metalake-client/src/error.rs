//! Every way a verb fails, as what a person reads and what a program acts on. A face decides how each kind shows: an
//! exit code, an exception.

use std::fmt;
use std::io;

use datafusion::arrow::error::ArrowError;
use datafusion::error::DataFusionError;
use metalake_errors::Retry;
use metalake_errors_transport::report::Report;
use metalake_pg::ErrorKind;

pub type Result<T> = std::result::Result<T, Error>;

/// What a failure means to whoever called. These do not change, since programs act on them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Failed,
    Usage,
    /// A write that conflicts with another was refused; nothing changed. Writing again is the caller's choice.
    Conflict,
    /// The connection was lost, and a write that was sent may or may not have taken effect.
    Unknown,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Kind::Failed => "failed",
            Kind::Usage => "usage",
            Kind::Conflict => "conflict",
            Kind::Unknown => "unknown",
        }
    }
}

#[derive(Debug)]
pub struct Error {
    pub kind: Kind,
    pub message: String,
    pub rule: Option<String>,
    pub code: Option<String>,
    pub retryable: bool,
    /// The condition of the catalog this error carries, when it was raised as one: the faces project it in place
    /// of the fields above as the transport reaches them.
    pub report: Option<Report>,
}

impl Error {
    pub fn new(kind: Kind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            rule: None,
            code: None,
            retryable: false,
            report: None,
        }
    }

    /// The error of a condition of the catalog (the bridge to conditions, until the transport carries every error):
    /// its kind, message, SQLSTATE and retry policy are the condition's.
    #[track_caller]
    pub fn condition(condition: impl Into<metalake_errors::Error>) -> Self {
        Self::of(Report::new(condition))
    }

    /// The error of a report, kept whole.
    pub fn of(report: Report) -> Self {
        let c = report.condition();
        Self {
            kind: match c.kind() {
                metalake_errors::Kind::Usage => Kind::Usage,
                metalake_errors::Kind::Conflict => Kind::Conflict,
                metalake_errors::Kind::Failed => Kind::Failed,
                metalake_errors::Kind::Unknown => Kind::Unknown,
            },
            // What each layer knew, its frames, as lines after the condition's message, until the faces project it.
            message: std::iter::once(c.message())
                .chain(report.frames().iter().map(|frame| frame.kind().to_string()))
                .collect::<Vec<_>>()
                .join("\n"),
            rule: None,
            code: Some(c.sqlstate().to_owned()),
            retryable: c.retry() != Retry::Never,
            report: Some(report),
        }
    }

    pub fn failed(message: impl Into<String>) -> Self {
        Self::new(Kind::Failed, message)
    }

    pub fn usage(message: impl Into<String>) -> Self {
        Self::new(Kind::Usage, message)
    }

    /// A write that would conflict, by this rule.
    pub fn conflict(rule: Option<String>, message: impl Into<String>) -> Self {
        Self {
            rule,
            ..Self::new(Kind::Conflict, message)
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Error {}

impl From<&metalake::Error> for Error {
    fn from(e: &metalake::Error) -> Self {
        if let Some(report) = e.report() {
            return Self::of(report.clone());
        }
        let mut error = Error::failed(e.to_string());
        if let metalake::Error::Protocol(p) = e {
            error.kind = match p.kind() {
                ErrorKind::Conflict | ErrorKind::Serialization => Kind::Conflict,
                ErrorKind::Unknown => Kind::Unknown,
                _ => Kind::Failed,
            };
            error.rule = p.rule().map(str::to_string);
            error.code = p.code().map(str::to_string);
            error.retryable = p.is_retryable();
        }
        error
    }
}

/// A table named wrongly is a wrong use, as any other argument.
impl From<metalake::InvalidPath> for Error {
    fn from(e: metalake::InvalidPath) -> Self {
        Error::usage(e.to_string())
    }
}

impl From<metalake::Error> for Error {
    fn from(e: metalake::Error) -> Self {
        Self::from(&e)
    }
}

impl From<DataFusionError> for Error {
    /// What DataFusion carries of the core's, wrapped as it may be, so that a statement fails as a verb does.
    fn from(e: DataFusionError) -> Self {
        if let DataFusionError::External(inner) = e.find_root()
            && let Some(core) = inner.downcast_ref::<metalake::Error>()
        {
            return core.into();
        }
        if let Some(report) = Report::downcast(&e) {
            return Self::of(report.clone());
        }
        Error::failed(e.to_string())
    }
}

impl From<metalake_local::Error> for Error {
    fn from(e: metalake_local::Error) -> Self {
        if let metalake_local::Error::Condition(report) = e {
            return Self::of(report);
        }
        Error::failed(e.to_string())
    }
}

impl From<ArrowError> for Error {
    fn from(e: ArrowError) -> Self {
        if let Some(report) = Report::downcast(&e) {
            return Self::of(report.clone());
        }
        Error::failed(e.to_string())
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        if let Some(report) = Report::downcast(&e) {
            return Self::of(report.clone());
        }
        Error::failed(e.to_string())
    }
}
