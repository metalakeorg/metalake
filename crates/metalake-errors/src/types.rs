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

/// A value a condition parameter can hold. It has two texts: its wire form ([`encode`](Self::encode)), which
/// [`parse`](Self::parse) reads back without loss, and the text it takes in a message ([`render`](Self::render)),
/// which is for people and can lose what the wire form keeps (a list's item boundaries, say).
pub trait ParamValue: Sized {
    /// The vocabulary type this value stands for.
    const TYPE: &'static str;
    /// The text of the value in a message.
    fn render(&self) -> String;
    /// The wire form of the value: what travels in Postgres' `detail`, the API and logs. `parse(encode(v)) == v`.
    fn encode(&self) -> String {
        self.render()
    }
    /// Parses the wire form back.
    ///
    /// # Errors
    /// [`ParseError`] when the text is not the wire form of a value of this type.
    fn parse(text: &str) -> Result<Self, ParseError>;
}

/// The text a wire value takes in a message, by its vocabulary type: a list's items, separated by `, `; any other
/// value as it is.
pub(crate) fn display(ty: &str, wire: &str) -> String {
    match ty {
        "list" => <Vec<String> as ParamValue>::parse(wire).map_or_else(|_| wire.to_owned(), |v| v.render()),
        _ => wire.to_owned(),
    }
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
            /// Any text, the empty one included: a value that breaks a rule is still the value given.
            fn parse(text: &str) -> Result<Self, ParseError> {
                Ok(Self(text.to_owned()))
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
    /// Seconds, exact to the nanosecond: `30s`, `1.5s`, `0.0015s`.
    fn render(&self) -> String {
        let nanos = self.subsec_nanos();
        if nanos == 0 {
            format!("{}s", self.as_secs())
        } else {
            let frac = format!("{nanos:09}");
            format!("{}.{}s", self.as_secs(), frac.trim_end_matches('0'))
        }
    }
    /// `30s`, `1.5s` (up to nine decimals), or `1500ms`.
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
    /// The items, separated by `, `: for people; the boundaries travel in the wire form.
    fn render(&self) -> String {
        self.join(", ")
    }
    /// A JSON array of strings: every item keeps its boundaries, commas and emptiness included.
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

    /// A cause from a foreign error whose own text leaves out why (a driver's "error performing TLS handshake"): its
    /// text followed by each error below it, `: ` between them, and the error kept.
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

    /// A cause that is a foreign system's own words, with no error object to keep: what a process printed, what a
    /// service answered, what a library said as text. Never a sentence of ours: a situation of ours is a condition, its
    /// reason or a parameter, so there is no `From<&str>` and `.cause("…")` does not compile.
    pub fn foreign(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            source: None,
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
        Ok(Self::foreign(text))
    }
}
