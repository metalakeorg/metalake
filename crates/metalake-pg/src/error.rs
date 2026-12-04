use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorKind {
    Conflict,
    Serialization,
    Invalid,
    Unsupported,
    Corrupt,
    Permission,
    Unknown,
    Postgres,
}

#[derive(Debug, thiserror::Error)]
pub struct Error {
    kind: ErrorKind,
    code: Option<String>,
    rule: Option<String>,
    message: String,
    #[source]
    source: Option<tokio_postgres::Error>,
}

impl Error {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            code: None,
            rule: None,
            message: message.into(),
            source: None,
        }
    }

    pub(crate) fn with_rule(mut self, rule: &str) -> Self {
        self.rule = Some(rule.to_string());
        self
    }

    pub(crate) fn context(mut self, what: &str) -> Self {
        self.message = format!("{what}: {}", self.message);
        self
    }

    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    pub fn code(&self) -> Option<&str> {
        self.code.as_deref()
    }

    pub fn rule(&self) -> Option<&str> {
        self.rule.as_deref()
    }

    pub fn is_retryable(&self) -> bool {
        self.kind == ErrorKind::Serialization
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.kind)?;
        match (&self.code, &self.rule) {
            (Some(code), Some(rule)) => write!(f, " ({code}, {rule})")?,
            (Some(code), None) => write!(f, " ({code})")?,
            (None, Some(rule)) => write!(f, " ({rule})")?,
            (None, None) => {}
        }
        write!(f, ": {}", self.message)
    }
}

pub(crate) fn classify(code: &str, from_protocol: bool) -> ErrorKind {
    match code {
        "40001" if from_protocol => ErrorKind::Conflict,
        "40001" | "40P01" => ErrorKind::Serialization,
        "22023" => ErrorKind::Invalid,
        "0A000" => ErrorKind::Unsupported,
        "XX000" if from_protocol => ErrorKind::Corrupt,
        "42501" => ErrorKind::Permission,
        _ => ErrorKind::Postgres,
    }
}

impl From<tokio_postgres::Error> for Error {
    fn from(source: tokio_postgres::Error) -> Self {
        match source.as_db_error() {
            Some(db) => {
                let code = db.code().code().to_string();
                let from_protocol = db.message().starts_with("metalake");
                Self {
                    kind: classify(&code, from_protocol),
                    rule: db.detail().filter(|d| is_rule(d)).map(str::to_string),
                    message: db.message().to_string(),
                    code: Some(code),
                    source: Some(source),
                }
            }
            None => Self {
                kind: if source.is_closed() {
                    ErrorKind::Unknown
                } else {
                    ErrorKind::Postgres
                },
                code: None,
                rule: None,
                message: source.to_string(),
                source: Some(source),
            },
        }
    }
}

fn is_rule(detail: &str) -> bool {
    detail.split_once('-').is_some_and(|(a, n)| {
        !a.is_empty()
            && a.chars().all(|c| c.is_ascii_uppercase())
            && !n.is_empty()
            && n.chars().all(|c| c.is_ascii_digit())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_sqlstate() {
        assert_eq!(classify("40001", true), ErrorKind::Conflict);
        assert_eq!(classify("40001", false), ErrorKind::Serialization);
        assert_eq!(classify("40P01", false), ErrorKind::Serialization);
        assert_eq!(classify("22023", true), ErrorKind::Invalid);
        assert_eq!(classify("0A000", true), ErrorKind::Unsupported);
        assert_eq!(classify("XX000", true), ErrorKind::Corrupt);
        assert_eq!(classify("XX000", false), ErrorKind::Postgres);
        assert_eq!(classify("42501", false), ErrorKind::Permission);
        assert_eq!(classify("23505", false), ErrorKind::Postgres);
    }

    #[test]
    fn rule_id_format() {
        assert!(is_rule("CMT-7") && is_rule("TT-1") && is_rule("MRG-12"));
        assert!(!is_rule("cmt-7") && !is_rule("CMT-") && !is_rule("-7") && !is_rule("CMT-7a") && !is_rule("CMT7"));
    }

    #[test]
    fn retryable_error_kinds() {
        assert!(Error::new(ErrorKind::Serialization, "").is_retryable());
        for kind in [
            ErrorKind::Conflict,
            ErrorKind::Unknown,
            ErrorKind::Invalid,
            ErrorKind::Postgres,
        ] {
            assert!(!Error::new(kind, "").is_retryable());
        }
    }
}
