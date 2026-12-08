//! The parameter types of the vocabulary (`vocabulary.toml`): one type per vocabulary type, written by hand.
//! Never per condition: the generated blocks only name these types.
//!
//! | vocabulary | Rust |
//! |---|---|
//! | identifier, qualified_name, ref_name, point, path, url, sql, type_name, version, value, timestamp | a text newtype |
//! | commit_seq | [`CommitSeq`] |
//! | number, size | `i64`, `u64` |
//! | duration | `std::time::Duration` |
//! | list | `Vec<String>` |
//! | cause | [`Cause`] |

use std::error::Error as StdError;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

/// A value a condition parameter can hold: it renders as the text of the message and of the wire form, and
/// parses back from that text.
pub trait ParamValue: Sized {
    /// The vocabulary type this value stands for.
    const TYPE: &'static str;
    /// The text of the value, as it goes into the message and the wire form.
    fn render(&self) -> String;
    /// Parses the wire text back.
    ///
    /// # Errors
    /// [`ParseError`] when the text is not a value of this type.
    fn parse(text: &str) -> Result<Self, ParseError>;
}

/// A text that is not a value of the vocabulary type it was read as.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError {
    /// The vocabulary type.
    pub ty: &'static str,
    /// The text that did not parse.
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
            /// The text.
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
                if text.is_empty() {
                    Err(ParseError { ty: $ty, text: text.to_owned() })
                } else {
                    Ok(Self(text.to_owned()))
                }
            }
        }
    };
}

text_type!(
    /// A simple name: of an engine, a pipeline, an option.
    Identifier, "identifier"
);
text_type!(
    /// A name with its levels separated by dots: `catalog.schema.table`.
    QualifiedName, "qualified_name"
);
text_type!(
    /// The name of a ref (a branch or a tag).
    RefName, "ref_name"
);
text_type!(
    /// A ref at a sequence, written `ref@sequence`.
    Point, "point"
);
text_type!(
    /// A path or URL in storage.
    StoragePath, "path"
);
text_type!(
    /// The URL of a service (http, https).
    Url, "url"
);
text_type!(
    /// SQL text: a statement or a piece of one.
    Sql, "sql"
);
text_type!(
    /// The name of a data type.
    TypeName, "type_name"
);
text_type!(
    /// A version number.
    Version, "version"
);
text_type!(
    /// A value given by the user, as text.
    Value, "value"
);
text_type!(
    /// An instant, in RFC 3339.
    Timestamp, "timestamp"
);

/// A commit sequence number.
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
    /// Whole seconds as `30s`; otherwise milliseconds as `1500ms`.
    fn render(&self) -> String {
        if self.subsec_nanos() == 0 {
            format!("{}s", self.as_secs())
        } else {
            format!("{}ms", self.as_millis())
        }
    }
    fn parse(text: &str) -> Result<Self, ParseError> {
        let err = || ParseError {
            ty: Self::TYPE,
            text: text.to_owned(),
        };
        if let Some(ms) = text.strip_suffix("ms") {
            ms.parse().map(Duration::from_millis).map_err(|_| err())
        } else if let Some(s) = text.strip_suffix('s') {
            s.parse().map(Duration::from_secs).map_err(|_| err())
        } else {
            Err(err())
        }
    }
}

impl ParamValue for Vec<String> {
    const TYPE: &'static str = "list";
    /// The items, separated by `, `.
    fn render(&self) -> String {
        self.join(", ")
    }
    fn parse(text: &str) -> Result<Self, ParseError> {
        Ok(if text.is_empty() {
            Vec::new()
        } else {
            text.split(", ").map(str::to_owned).collect()
        })
    }
}

/// The error of a foreign system, kept as the cause: its text, and the error itself when there is one, so that
/// `source()` keeps the chain.
#[derive(Clone)]
pub struct Cause {
    text: String,
    source: Option<Arc<dyn StdError + Send + Sync>>,
}

impl Cause {
    /// A cause from a foreign error: keeps its text and the error.
    pub fn of(error: impl StdError + Send + Sync + 'static) -> Self {
        Self {
            text: error.to_string(),
            source: Some(Arc::new(error)),
        }
    }

    /// The text of the cause.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// The foreign error, when the cause was built from one.
    #[must_use]
    pub fn error(&self) -> Option<&(dyn StdError + Send + Sync + 'static)> {
        self.source.as_deref()
    }
}

impl From<&str> for Cause {
    fn from(s: &str) -> Self {
        Self {
            text: s.to_owned(),
            source: None,
        }
    }
}

impl From<String> for Cause {
    fn from(s: String) -> Self {
        Self { text: s, source: None }
    }
}

impl fmt::Debug for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Cause").field(&self.text).finish()
    }
}

/// Two causes are equal when they say the same: the foreign error object is not compared.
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
        Ok(Self::from(text))
    }
}
