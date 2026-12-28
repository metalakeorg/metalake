use std::error::Error as StdError;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

pub trait ParamValue: Sized {
    const TYPE: &'static str;
    fn render(&self) -> String;
    fn encode(&self) -> String {
        self.render()
    }
    fn parse(text: &str) -> Result<Self, ParseError>;
}

pub(crate) fn display(ty: &str, wire: &str) -> String {
    match ty {
        "list" => <Vec<String> as ParamValue>::parse(wire).map_or_else(|_| wire.to_owned(), |v| v.render()),
        _ => wire.to_owned(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError {
    pub ty: &'static str,
    pub text: String,
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?} is not a {}", self.text, self.ty)
    }
}

impl StdError for ParseError {}

macro_rules! text_type {
    ($(#[$doc:meta])* $name:ident, $ty:literal) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(String);

        impl $name {
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl From<&str> for $name {
            fn from(s: &str) -> Self {
                Self(s.to_owned())
            }
        }

        impl From<String> for $name {
            fn from(s: String) -> Self {
                Self(s)
            }
        }

        impl From<&String> for $name {
            fn from(s: &String) -> Self {
                Self(s.clone())
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl ParamValue for $name {
            const TYPE: &'static str = $ty;
            fn render(&self) -> String {
                self.0.clone()
            }
            fn parse(text: &str) -> Result<Self, ParseError> {
                Ok(Self(text.to_owned()))
            }
        }
    };
}

text_type!(Identifier, "identifier");
text_type!(QualifiedName, "qualified_name");
text_type!(RefName, "ref_name");
text_type!(Point, "point");
text_type!(StoragePath, "path");
text_type!(Url, "url");
text_type!(Sql, "sql");
text_type!(TypeName, "type_name");
text_type!(Version, "version");
text_type!(Value, "value");
text_type!(Timestamp, "timestamp");

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CommitSeq(pub i64);

impl From<i64> for CommitSeq {
    fn from(n: i64) -> Self {
        Self(n)
    }
}

impl fmt::Display for CommitSeq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl ParamValue for CommitSeq {
    const TYPE: &'static str = "commit_seq";
    fn render(&self) -> String {
        self.0.to_string()
    }
    fn parse(text: &str) -> Result<Self, ParseError> {
        text.parse().map(Self).map_err(|_| ParseError {
            ty: Self::TYPE,
            text: text.to_owned(),
        })
    }
}

impl ParamValue for i64 {
    const TYPE: &'static str = "number";
    fn render(&self) -> String {
        self.to_string()
    }
    fn parse(text: &str) -> Result<Self, ParseError> {
        text.parse().map_err(|_| ParseError {
            ty: Self::TYPE,
            text: text.to_owned(),
        })
    }
}

impl ParamValue for u64 {
    const TYPE: &'static str = "size";
    fn render(&self) -> String {
        self.to_string()
    }
    fn parse(text: &str) -> Result<Self, ParseError> {
        text.parse().map_err(|_| ParseError {
            ty: Self::TYPE,
            text: text.to_owned(),
        })
    }
}

impl ParamValue for Duration {
    const TYPE: &'static str = "duration";
    fn render(&self) -> String {
        let nanos = self.subsec_nanos();
        if nanos == 0 {
            format!("{}s", self.as_secs())
        } else {
            let frac = format!("{nanos:09}");
            format!("{}.{}s", self.as_secs(), frac.trim_end_matches('0'))
        }
    }
    fn parse(text: &str) -> Result<Self, ParseError> {
        let err = || ParseError {
            ty: Self::TYPE,
            text: text.to_owned(),
        };
        if let Some(ms) = text.strip_suffix("ms") {
            return ms.parse().map(Duration::from_millis).map_err(|_| err());
        }
        let s = text.strip_suffix('s').ok_or_else(err)?;
        let (whole, frac) = s.split_once('.').unwrap_or((s, ""));
        if frac.len() > 9 || !frac.bytes().all(|b| b.is_ascii_digit()) {
            return Err(err());
        }
        let secs: u64 = whole.parse().map_err(|_| err())?;
        let nanos: u32 = if frac.is_empty() {
            0
        } else {
            format!("{frac:0<9}").parse().map_err(|_| err())?
        };
        Ok(Duration::new(secs, nanos))
    }
}

impl ParamValue for Vec<String> {
    const TYPE: &'static str = "list";
    fn render(&self) -> String {
        self.join(", ")
    }
    fn encode(&self) -> String {
        serde_json::to_string(self).expect("a list of strings is JSON")
    }
    fn parse(text: &str) -> Result<Self, ParseError> {
        serde_json::from_str(text).map_err(|_| ParseError {
            ty: Self::TYPE,
            text: text.to_owned(),
        })
    }
}

#[derive(Clone)]
pub struct Cause {
    text: String,
    source: Option<Arc<dyn StdError + Send + Sync>>,
}

impl Cause {
    pub fn of(error: impl StdError + Send + Sync + 'static) -> Self {
        Self {
            text: error.to_string(),
            source: Some(Arc::new(error)),
        }
    }

    pub fn of_chain(error: impl StdError + Send + Sync + 'static) -> Self {
        let mut text = error.to_string();
        let mut below = error.source();
        while let Some(e) = below {
            let said = e.to_string();
            if !text.contains(&said) {
                text.push_str(": ");
                text.push_str(&said);
            }
            below = e.source();
        }
        Self {
            text,
            source: Some(Arc::new(error)),
        }
    }

    pub fn foreign(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            source: None,
        }
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.text
    }

    #[must_use]
    pub fn error(&self) -> Option<&(dyn StdError + Send + Sync + 'static)> {
        self.source.as_deref()
    }
}

impl fmt::Debug for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Cause").field(&self.text).finish()
    }
}

impl PartialEq for Cause {
    fn eq(&self, other: &Self) -> bool {
        self.text == other.text
    }
}

impl fmt::Display for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

impl ParamValue for Cause {
    const TYPE: &'static str = "cause";
    fn render(&self) -> String {
        self.text.clone()
    }
    fn parse(text: &str) -> Result<Self, ParseError> {
        Ok(Self::foreign(text))
    }
}
