//! The problem codec, written by hand (CT1): a [`Report`] as RFC 9457 `problem+json` and back, without loss. It is
//! the ui-api codec, and the object the CLI prints and the Arroyo line carries (they say "the same problem object").

use metalake_errors::{Error, Raw};
use serde_json::Value;

use crate::codec::Undecoded;
use crate::generado::concept::Concept;
use crate::generado::ui_api::{MARK, MEMBERS, Member};
use crate::generado::vocabulario;
use crate::report::{Frame, FrameKind, Instance, Report, portable};

/// A report as the HTTP answer of the ui-api: its status and its `problem+json` body.
#[must_use]
pub fn project(report: &Report) -> (u16, Value) {
    (report.condition().http(), body(report))
}

/// A JSON value whose objects keep the order they are built in: the order of the wire (G4). `serde_json`'s
/// `preserve_order` would give it too, but as a feature it would change the order of every crate's JSON.
#[derive(Debug, Clone, PartialEq)]
pub enum Json {
    /// A string.
    Text(String),
    /// An integer.
    Integer(i64),
    /// An array.
    List(Vec<Json>),
    /// An object, in order.
    Object(Vec<(String, Json)>),
}

impl Json {
    /// The same value as a [`Value`] (whose objects do not keep the order).
    #[must_use]
    pub fn to_value(&self) -> Value {
        match self {
            Self::Text(s) => Value::from(s.as_str()),
            Self::Integer(i) => Value::from(*i),
            Self::List(l) => Value::Array(l.iter().map(Self::to_value).collect()),
            Self::Object(o) => Value::Object(o.iter().map(|(k, v)| (k.clone(), v.to_value())).collect()),
        }
    }

    /// Takes the member of this name out of an object.
    pub fn remove(&mut self, name: &str) {
        if let Self::Object(o) = self {
            o.retain(|(k, _)| k != name);
        }
    }

    /// Adds a member at the end of an object.
    pub fn push(&mut self, name: &str, value: Self) {
        if let Self::Object(o) = self {
            o.push((name.to_owned(), value));
        }
    }
}

impl std::fmt::Display for Json {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Text(s) => write!(f, "{}", Value::from(s.as_str())),
            Self::Integer(i) => write!(f, "{i}"),
            Self::List(l) => {
                f.write_str("[")?;
                for (i, v) in l.iter().enumerate() {
                    if i > 0 {
                        f.write_str(",")?;
                    }
                    write!(f, "{v}")?;
                }
                f.write_str("]")
            }
            Self::Object(o) => {
                f.write_str("{")?;
                for (i, (k, v)) in o.iter().enumerate() {
                    if i > 0 {
                        f.write_str(",")?;
                    }
                    write!(f, "{}:{v}", Value::from(k.as_str()))?;
                }
                f.write_str("}")
            }
        }
    }
}

fn text(s: impl Into<String>) -> Json {
    Json::Text(s.into())
}

fn object(members: Vec<(&str, Json)>) -> Json {
    Json::Object(members.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
}

/// A report as a problem object, its causes nested in `causes`, its members in the order of the wire.
#[must_use]
pub fn ordered(report: &Report) -> Json {
    let condition = report.condition();
    let raw = condition.to_raw();
    let mut out: Vec<(&str, Json)> = Vec::new();
    for member in MEMBERS {
        match member {
            Member::Type => out.push(("type", text(format!("{MARK}{}", condition.name())))),
            Member::Detail => out.push(("detail", text(condition.message()))),
            Member::Instance => out.push(("instance", text(report.instance().to_string()))),
            Member::Condition => out.push(("condition", text(raw.name.clone()))),
            Member::Params => {
                let params = raw.params.iter().map(|(n, v)| (n.clone(), text(v.clone()))).collect();
                out.push(("params", Json::Object(params)));
            }
            // The rule this refusal applies, as the wire said it; else the catalog's, when it is the condition's only.
            Member::Rule => {
                let rule = report.rule().or(match condition.spec().rules {
                    [one] => Some(*one),
                    _ => None,
                });
                if let Some(rule) = rule {
                    out.push(("rule", text(rule.to_owned())));
                }
            }
            // H2: the catalog has no remedy yet; the member joins when it does.
            Member::Hint => {}
            Member::Sqlstate => out.push(("sqlstate", text(condition.sqlstate()))),
            Member::Kind => out.push(("kind", text(vocabulario::kind(condition.kind())))),
            Member::Retry => out.push(("retry", text(vocabulario::retry(condition.retry())))),
            Member::Class => out.push(("class", text(vocabulario::class(condition.class())))),
            Member::Frames => out.push(("frames", Json::List(report.frames().iter().map(frame).collect()))),
            Member::Site => out.push(("site", text(site(report)))),
            Member::Causes => out.push(("causes", Json::List(report.cause().map(ordered).into_iter().collect()))),
        }
    }
    object(out)
}

/// A report as a problem object: the same as [`ordered`], as a [`Value`] to read.
#[must_use]
pub fn body(report: &Report) -> Value {
    ordered(report).to_value()
}

/// A report as the bytes of its problem object on the wire.
#[must_use]
pub fn wire(report: &Report) -> String {
    ordered(report).to_string()
}

/// Where the report's condition was built, as it travels: `file:line`, with `/`.
#[must_use]
pub fn site(report: &Report) -> String {
    if let Some(origin) = report.origin() {
        return origin.to_owned();
    }
    let site = report.condition().site();
    format!("{}:{}", portable(site.file()), site.line())
}

fn frame(frame: &Frame) -> Json {
    let (file, line) = frame.site();
    let site = text(format!("{file}:{line}"));
    match frame.kind() {
        FrameKind::Object { concept, value } => object(vec![
            ("object", text(concept.name())),
            ("value", text(value.clone())),
            ("site", site),
        ]),
        FrameKind::Operation(op) => object(vec![("operation", text(op.clone())), ("site", site)]),
        FrameKind::Span { line, column } => object(vec![
            (
                "span",
                object(vec![
                    ("line", Json::Integer((*line).into())),
                    ("column", Json::Integer((*column).into())),
                ]),
            ),
            ("site", site),
        ]),
    }
}

/// A problem object back into the report it was projected from.
///
/// # Errors
///
/// [`Undecoded`] when the object is not a problem of this transport, or names a condition this catalog does not
/// have.
pub fn decode(value: &Value) -> Result<Report, Undecoded> {
    let field = |name: &str| {
        value
            .get(name)
            .ok_or_else(|| Undecoded::Malformed(format!("no `{name}`")))
    };
    let text = |v: &Value, what: &str| {
        v.as_str()
            .map(str::to_owned)
            .ok_or_else(|| Undecoded::Malformed(format!("`{what}` is not text")))
    };
    let name = text(field("condition")?, "condition")?;
    let params = field("params")?
        .as_object()
        .ok_or_else(|| Undecoded::Malformed("`params` is not an object".into()))?
        .iter()
        .map(|(n, v)| Ok((n.clone(), text(v, n)?)))
        .collect::<Result<Vec<_>, Undecoded>>()?;
    let raw = Raw { name, params };
    let condition = Error::decode(&raw).unwrap_or_else(|_| crate::codec::entrada::unknown(&raw));
    let instance = Instance::parse(&text(field("instance")?, "instance")?)
        .ok_or_else(|| Undecoded::Malformed("`instance` is not 32 hexadecimal digits".into()))?;
    let frames = field("frames")?
        .as_array()
        .ok_or_else(|| Undecoded::Malformed("`frames` is not a list".into()))?
        .iter()
        .map(decode_frame)
        .collect::<Result<Vec<_>, _>>()?;
    let cause = match field("causes")?.as_array().map(Vec::as_slice) {
        Some([]) => None,
        Some([one]) => Some(decode(one)?),
        _ => return Err(Undecoded::Malformed("`causes` is not a list of one or none".into())),
    };
    let site = field("site")?
        .as_str()
        .ok_or_else(|| Undecoded::Malformed("`site` is not a text".into()))?;
    Ok(Report::decoded(condition, frames, cause, instance).with_origin(site.to_owned()))
}

fn decode_frame(value: &Value) -> Result<Frame, Undecoded> {
    let bad = |what: &str| Undecoded::Malformed(format!("a frame: {what}"));
    let site = value
        .get("site")
        .and_then(Value::as_str)
        .ok_or_else(|| bad("no site"))?;
    let (file, line) = site.rsplit_once(':').ok_or_else(|| bad("site is not file:line"))?;
    let line = line.parse().map_err(|_| bad("site line is not a number"))?;
    let kind = if let Some(concept) = value.get("object").and_then(Value::as_str) {
        let concept = Concept::parse(concept).ok_or_else(|| bad("an object that is not a concept of the glossary"))?;
        let v = value
            .get("value")
            .and_then(Value::as_str)
            .ok_or_else(|| bad("an object without value"))?;
        FrameKind::object(concept, v)
    } else if let Some(text) = value.get("operation").and_then(Value::as_str) {
        FrameKind::operation(text)
    } else if let Some(span) = value.get("span") {
        let n = |k: &str| {
            span.get(k)
                .and_then(Value::as_u64)
                .and_then(|n| u32::try_from(n).ok())
                .ok_or_else(|| bad("a span without line and column"))
        };
        FrameKind::span(n("line")?, n("column")?)
    } else {
        return Err(bad("neither object, operation nor span"));
    };
    Ok(Frame::decoded(kind, file.to_owned(), line))
}
