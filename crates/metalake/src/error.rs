//! The core's error: the protocol's, as the SDK classified it, or one of the core's own.

use metalake_errors_transport::report::Report;

/// An error of the core.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The protocol, or Postgres, refused or failed; its kind says what to do.
    #[error(transparent)]
    Protocol(#[from] metalake_pg::Error),
    /// No ref, table or object of that name.
    #[error("not found: {0}")]
    NotFound(String),
    /// A definition the core cannot turn into Arrow, or the reverse.
    #[error("schema: {0}")]
    Schema(String),
    /// Object storage failed.
    #[error(transparent)]
    Storage(#[from] object_store::Error),
    /// A request the format does not allow, refused before reaching the protocol.
    #[error("invalid: {0}")]
    Invalid(String),
    /// Bytes that are not what the catalog says they are.
    #[error("corrupt: {0}")]
    Corrupt(String),
    /// Something the format allows that this version of the core does not do yet.
    #[error("unsupported: {0}")]
    Unsupported(String),
    /// A location or path that is not one the storage of a table can hold.
    #[error("location: {0}")]
    Location(String),
    /// A condition of the catalog: what the core raises, as the migration to conditions reaches it.
    #[error(transparent)]
    Condition(Report),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// The error of a condition of the catalog (the bridge to conditions, until the transport carries every error).
    #[track_caller]
    pub fn condition(condition: impl Into<metalake_errors::Error>) -> Self {
        Self::Condition(Report::new(condition))
    }

    /// The report of the condition it was raised as, here or by the protocol.
    pub fn report(&self) -> Option<&Report> {
        match self {
            Self::Condition(report) => Some(report),
            Self::Protocol(protocol) => protocol.report(),
            _ => None,
        }
    }

    /// Whether it was raised as the condition `name`: `NAME` matches the condition and each of its reasons, `NAME.REASON`
    /// that reason alone. What code that decides by an error asks, in place of a legacy variant.
    pub fn is(&self, name: &str) -> bool {
        self.report().is_some_and(|report| {
            let raised = report.condition().name();
            raised == name || raised.strip_prefix(name).is_some_and(|rest| rest.starts_with('.'))
        })
    }

    /// Whether this is an object the store does not have.
    pub fn is_missing_object(&self) -> bool {
        matches!(self, Self::Storage(object_store::Error::NotFound { .. }))
    }
}
