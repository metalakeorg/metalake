use crate::generado::vocabulario;
use crate::report::Report;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Value<'a> {
    Text(&'a str),
    Integer(i64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum When {
    Is(&'static [Value<'static>]),
    Mark(&'static str),
    Present(bool),
    Otherwise,
}

impl When {
    #[must_use]
    pub fn holds(self, value: Option<Value<'_>>) -> bool {
        match self {
            Self::Is(values) => value.is_some_and(|v| values.contains(&v)),
            Self::Mark(mark) => matches!(value, Some(Value::Text(t)) if t.starts_with(mark)),
            Self::Present(present) => value.is_some() == present,
            Self::Otherwise => true,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    Condition(&'static str),
    Gap(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Match {
    pub slot: Option<&'static str>,
    pub when: When,
    pub on: Option<&'static str>,
    pub pattern: Option<&'static str>,
    pub params: &'static [&'static str],
    pub target: Target,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Example {
    pub row: usize,
    pub slot: &'static str,
    pub text: &'static str,
    pub params: &'static [(&'static str, &'static str)],
}

#[must_use]
pub fn decide<'a>(rows: &[Match], slot: impl Fn(&str) -> Option<Value<'a>>) -> Option<Target> {
    decide_with(rows, slot).map(|(target, _)| target)
}

#[must_use]
pub fn decide_with<'a>(
    rows: &[Match],
    slot: impl Fn(&str) -> Option<Value<'a>>,
) -> Option<(Target, Vec<(&'static str, String)>)> {
    rows.iter().find_map(|row| {
        if !row.when.holds(row.slot.and_then(&slot)) {
            return None;
        }
        let Some(pattern) = row.pattern else {
            return Some((row.target, Vec::new()));
        };
        let Some(Value::Text(text)) = row.on.and_then(&slot) else {
            return None;
        };
        let captures = compiled(pattern).captures(text)?;
        let values = row
            .params
            .iter()
            .enumerate()
            .filter_map(|(i, name)| captures.get(i + 1).map(|m| (*name, m.as_str().to_owned())))
            .collect();
        Some((row.target, values))
    })
}

fn compiled(pattern: &'static str) -> regex::Regex {
    static CACHE: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<&'static str, regex::Regex>>> =
        std::sync::LazyLock::new(Default::default);
    let mut cache = CACHE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    cache
        .entry(pattern)
        .or_insert_with(|| regex::Regex::new(pattern).expect("the generator compiled every pattern"))
        .clone()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Project<T: 'static> {
    pub slot: &'static str,
    pub part: Option<&'static str>,
    pub when: When,
    pub value: T,
}

#[must_use]
pub fn part(report: &Report, part: &str) -> Option<Value<'static>> {
    let c = report.condition();
    Some(match part {
        "condition.name" => Value::Text(c.spec().name),
        "condition.kind" => Value::Text(vocabulario::kind(c.kind())),
        "condition.retry" => Value::Text(vocabulario::retry(c.retry())),
        "condition.class" => Value::Text(vocabulario::class(c.class())),
        "condition.http" => Value::Integer(c.http().into()),
        _ => return None,
    })
}

#[must_use]
pub fn value<T: Copy>(rows: &[Project<T>], slot: &str, report: &Report) -> T {
    rows.iter()
        .filter(|row| row.slot == slot)
        .find(|row| row.when.holds(row.part.and_then(|p| part(report, p))))
        .map(|row| row.value)
        .expect("K13: a projection of transport.toml is total")
}
