use metalake_client::{Error, Kind};

use crate::out::Format;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    Failed = 1,
    Usage = 2,
    Conflict = 3,
    Unknown = 4,
}

impl From<Kind> for Exit {
    fn from(kind: Kind) -> Self {
        match kind {
            Kind::Failed => Exit::Failed,
            Kind::Usage => Exit::Usage,
            Kind::Conflict => Exit::Conflict,
            Kind::Unknown => Exit::Unknown,
        }
    }
}

pub fn report(error: &Error, format: Option<Format>) {
    match format {
        Some(Format::Json) => eprintln!(
            "{}",
            serde_json::json!({
                "error": error.kind.name(),
                "rule": error.rule,
                "code": error.code,
                "retryable": error.retryable,
                "message": error.message,
            })
        ),
        _ => eprintln!("metalake: {error}"),
    }
}
