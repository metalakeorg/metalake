use std::collections::{BTreeMap, BTreeSet};

use crate::toml_ord::{self, Node as Value, Table};

use crate::template::{Seg, parse_template};

const KEYWORDS: &[&str] = &[
    "as", "async", "await", "box", "break", "const", "continue", "crate", "dyn", "else", "enum", "extern", "false",
    "final", "fn", "for", "if", "impl", "in", "let", "loop", "macro", "match", "mod", "move", "mut", "override",
    "priv", "pub", "ref", "return", "static", "struct", "super", "trait", "true", "try", "type", "typeof", "unsafe",
    "unsized", "use", "virtual", "where", "while", "yield", "abstract", "become", "do", "gen",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    Condition,
    Internal,
    Boundary,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ty {
    pub name: String,
    pub rust: String,
}

impl Ty {
    #[must_use]
    pub fn is_list(&self) -> bool {
        self.name == "list"
    }
    #[must_use]
    pub fn is_cause(&self) -> bool {
        self.name == "cause"
    }
    #[must_use]
    pub fn import(&self) -> Option<String> {
        match self.rust.as_str() {
            "i64" | "u64" | "Vec<String>" => None,
            "Duration" => Some("std::time::Duration".to_owned()),
            r => Some(format!("crate::types::{r}")),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Param {
    pub name: String,
    pub ident: String,
    pub ty: Ty,
    pub optional: bool,
}

#[derive(Debug, Clone)]
pub struct Sub {
    pub name: String,
    pub camel: String,
    pub snake: String,
    pub message: String,
    pub segs: Vec<Seg>,
    pub params: Vec<Param>,
}

impl Sub {
    #[must_use]
    pub fn has_params(&self) -> bool {
        !self.params.is_empty()
    }
    pub fn required(&self) -> impl Iterator<Item = &Param> {
        self.params.iter().filter(|p| !p.optional)
    }
    pub fn optional(&self) -> impl Iterator<Item = &Param> {
        self.params.iter().filter(|p| p.optional)
    }
}

#[derive(Debug, Clone)]
pub struct Cond {
    pub name: String,
    pub camel: String,
    pub snake: String,
    pub class: Class,
    pub area: String,
    pub sqlstate: String,
    pub kind: String,
    pub retry: String,
    pub http: u16,
    pub aligned: Option<String>,
    pub rules: Vec<String>,
    pub message: String,
    pub segs: Vec<Seg>,
    pub params: Vec<Param>,
    pub subs: Vec<Sub>,
}

impl Cond {
    pub fn required(&self) -> impl Iterator<Item = &Param> {
        self.params.iter().filter(|p| !p.optional)
    }
    pub fn optional(&self) -> impl Iterator<Item = &Param> {
        self.params.iter().filter(|p| p.optional)
    }
    #[must_use]
    pub fn cause(&self) -> Option<&Param> {
        self.params.iter().find(|p| p.ty.is_cause())
    }
}

#[derive(Debug, Clone)]
pub struct Catalog {
    pub conditions: Vec<Cond>,
    pub aliases: Vec<(String, String)>,
}

#[must_use]
pub fn camel(upper: &str) -> String {
    upper
        .split('_')
        .filter(|w| !w.is_empty())
        .map(|w| {
            let mut c = w.chars();
            c.next().map_or_else(String::new, |f| {
                f.to_ascii_uppercase().to_string() + &c.as_str().to_ascii_lowercase()
            })
        })
        .collect()
}

fn ident(name: &str) -> String {
    if KEYWORDS.contains(&name) {
        format!("r#{name}")
    } else {
        name.to_owned()
    }
}

struct Ctx<'a> {
    types: BTreeMap<String, String>,
    vocab_params: &'a Table,
    problems: Vec<String>,
}

impl Ctx<'_> {
    fn str_of<'v>(&mut self, t: &'v Table, key: &str, at: &str) -> Option<&'v str> {
        let v = t.get(key).and_then(Value::as_str);
        if v.is_none() {
            self.problems.push(format!("{at}: `{key}` is missing or not a string"));
        }
        v
    }

    fn params(&mut self, v: Option<&Value>, at: &str) -> Vec<Param> {
        let Some(arr) = v.and_then(Value::as_array) else {
            self.problems.push(format!("{at}: `params` is missing or not an array"));
            return Vec::new();
        };
        let mut out = Vec::new();
        for (i, p) in arr.iter().enumerate() {
            let Some(t) = p.as_table() else {
                self.problems.push(format!("{at}: params[{i}] is not a table"));
                continue;
            };
            let (Some(name), Some(ty)) = (self.str_of(t, "name", at), self.str_of(t, "type", at)) else {
                continue;
            };
            let optional = t.get("optional").and_then(Value::as_bool).unwrap_or(false);
            match self.vocab_params.get(name).and_then(Value::as_str) {
                None => self
                    .problems
                    .push(format!("{at}: parameter `{name}` is not in the vocabulary")),
                Some(vt) if vt != ty => {
                    self.problems.push(format!(
                        "{at}: parameter `{name}` is `{ty}`, and the vocabulary says `{vt}`"
                    ));
                }
                _ => {}
            }
            let Some(rust) = self.types.get(ty).cloned() else {
                self.problems
                    .push(format!("{at}: type `{ty}` is not in the vocabulary"));
                continue;
            };
            out.push(Param {
                name: name.to_owned(),
                ident: ident(name),
                ty: Ty {
                    name: ty.to_owned(),
                    rust,
                },
                optional,
            });
        }
        let mut seen = BTreeSet::new();
        for p in &out {
            if !seen.insert(p.name.clone()) {
                self.problems.push(format!("{at}: parameter `{}` twice", p.name));
            }
        }
        if let Some(i) = out.iter().position(|p| p.ty.is_cause())
            && i + 1 != out.len()
        {
            self.problems.push(format!("{at}: `cause` is not the last parameter"));
        }
        out
    }
}

fn check_template(problems: &mut Vec<String>, at: &str, message: &str, params: &[&Param]) -> Vec<Seg> {
    match parse_template(message, &params.iter().map(|p| p.name.as_str()).collect::<Vec<_>>()) {
        Err(e) => {
            problems.push(format!("{at}: message: {e}"));
            Vec::new()
        }
        Ok(t) => {
            for (i, p) in params.iter().enumerate() {
                if !t.marks.contains(&i) {
                    problems.push(format!("{at}: message does not name <{}>", p.name));
                }
                if !p.optional && t.optional_marks.contains(&i) {
                    problems.push(format!(
                        "{at}: <{}> is required and the message puts it in brackets",
                        p.name
                    ));
                }
                if p.optional && !t.optional_marks.contains(&i) {
                    problems.push(format!(
                        "{at}: <{}> is optional and the message does not bracket it",
                        p.name
                    ));
                }
            }
            t.segs
        }
    }
}

fn read_subs(ctx: &mut Ctx<'_>, empty: &Table, at: &str, e: &Table, params: &[Param]) -> Vec<Sub> {
    let mut subs = Vec::new();
    for (sname, s) in e.get("sub").and_then(Value::as_table).unwrap_or(empty) {
        let sat = format!("{at}.{sname}");
        let Some(s) = s.as_table() else {
            ctx.problems.push(format!("{sat}: not a table"));
            continue;
        };
        let smessage = ctx.str_of(s, "message", &sat).unwrap_or_default().to_owned();
        let sparams = ctx.params(s.get("params"), &sat);
        for p in &sparams {
            if params.iter().any(|q| q.name == p.name) {
                ctx.problems
                    .push(format!("{sat}: `{}` is already a parameter of the condition", p.name));
            }
        }
        let all: Vec<&Param> = params.iter().chain(&sparams).collect();
        let sub_segs = check_template(&mut ctx.problems, &sat, &smessage, &all);
        subs.push(Sub {
            name: sname.clone(),
            camel: camel(sname),
            snake: sname.to_ascii_lowercase(),
            message: smessage,
            segs: sub_segs,
            params: sparams,
        });
    }
    subs
}

fn check_methods(ctx: &mut Ctx<'_>, at: &str, params: &[Param], subs: &[Sub]) {
    let mut methods: BTreeSet<String> = ["new", "decode", "of", "spec"]
        .iter()
        .map(|m| (*m).to_owned())
        .collect();
    for m in params
        .iter()
        .filter(|p| p.optional)
        .map(|p| p.ident.clone())
        .chain(subs.iter().flat_map(|s| [s.snake.clone(), format!("{}_with", s.snake)]))
    {
        if !methods.insert(m.clone()) {
            ctx.problems
                .push(format!("{at}: two methods named `{m}` (a setter and a subcondition)"));
        }
    }
}

fn read_condition(ctx: &mut Ctx<'_>, empty: &Table, name: &str, e: &Value) -> Option<Cond> {
    let at = name;
    let Some(e) = e.as_table() else {
        ctx.problems.push(format!("{at}: not a table"));
        return None;
    };
    if !name
        .chars()
        .all(|ch| ch.is_ascii_uppercase() || ch.is_ascii_digit() || ch == '_')
    {
        ctx.problems.push(format!("{at}: a name is UPPER_SNAKE_CASE"));
    }
    let class = match ctx.str_of(e, "class", at) {
        Some("condition") | None => Class::Condition,
        Some("internal") => Class::Internal,
        Some("boundary") => Class::Boundary,
        Some(other) => {
            ctx.problems.push(format!("{at}: class `{other}`"));
            Class::Condition
        }
    };
    let area = ctx.str_of(e, "area", at).unwrap_or_default().to_owned();
    let sqlstate = ctx.str_of(e, "sqlstate", at).unwrap_or_default().to_owned();
    if !(sqlstate.len() == 5
        && sqlstate
            .chars()
            .all(|ch| ch.is_ascii_uppercase() || ch.is_ascii_digit()))
    {
        ctx.problems.push(format!("{at}: SQLSTATE `{sqlstate}`"));
    }
    let kind = match ctx.str_of(e, "kind", at) {
        Some(k @ ("usage" | "conflict" | "failed" | "unknown")) => camel(k),
        other => {
            ctx.problems.push(format!("{at}: kind {other:?}"));
            String::new()
        }
    };
    let retry = match ctx.str_of(e, "retry", at) {
        Some(r @ ("never" | "transaction" | "call")) => camel(r),
        other => {
            ctx.problems.push(format!("{at}: retry {other:?}"));
            String::new()
        }
    };
    let http = e
        .get("http")
        .and_then(Value::as_integer)
        .and_then(|h| u16::try_from(h).ok())
        .unwrap_or(0);
    if ![400, 403, 404, 409, 500, 503].contains(&http) {
        ctx.problems.push(format!("{at}: HTTP {http}"));
    }
    let aligned = e.get("aligned").and_then(Value::as_str).map(str::to_owned);
    let rules: Vec<String> = e
        .get("rules")
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(Value::as_str).map(str::to_owned).collect())
        .unwrap_or_default();
    for r in &rules {
        let (letters, number) = r.split_once('-').unwrap_or_default();
        let rule = !letters.is_empty()
            && letters.chars().all(|c| c.is_ascii_uppercase())
            && !number.is_empty()
            && number.chars().all(|c| c.is_ascii_digit());
        if !rule {
            ctx.problems
                .push(format!("{at}: rule {r:?} is no rule of the specification (LETTERS-N)"));
        }
    }
    let message = ctx.str_of(e, "message", at).unwrap_or_default().to_owned();
    let params = ctx.params(e.get("params"), at);
    let segs = check_template(&mut ctx.problems, at, &message, &params.iter().collect::<Vec<_>>());

    let subs = read_subs(ctx, empty, at, e, &params);
    if class == Class::Internal && (!params.is_empty() || subs.is_empty()) {
        ctx.problems.push(format!(
            "{at}: an internal condition has no parameters of its own and has subconditions"
        ));
    }
    check_methods(ctx, at, &params, &subs);
    Some(Cond {
        name: name.to_owned(),
        camel: camel(name),
        snake: name.to_ascii_lowercase(),
        class,
        area,
        sqlstate,
        kind,
        retry,
        http,
        aligned,
        rules,
        message,
        segs,
        params,
        subs,
    })
}

pub fn read(conditions: &str, vocabulary: &str) -> Result<Catalog, Vec<String>> {
    let c: Table = toml_ord::parse(conditions).map_err(|e| vec![format!("conditions.toml: {e}")])?;
    let v: Table = toml_ord::parse(vocabulary).map_err(|e| vec![format!("vocabulary.toml: {e}")])?;
    let empty = Table::new();
    let mut types = BTreeMap::new();
    for (name, t) in v.get("types").and_then(Value::as_table).unwrap_or(&empty) {
        if let Some(r) = t.get("rust").and_then(Value::as_str) {
            types.insert(name.clone(), r.to_owned());
        }
    }
    let vocab_params = v.get("params").and_then(Value::as_table).unwrap_or(&empty);
    let mut ctx = Ctx {
        types,
        vocab_params,
        problems: Vec::new(),
    };
    if c.get("schema").and_then(Value::as_integer) != Some(1) {
        ctx.problems.push("conditions.toml: `schema` is not 1".to_owned());
    }

    let mut conds: Vec<Cond> = c
        .get("conditions")
        .and_then(Value::as_table)
        .unwrap_or(&empty)
        .iter()
        .filter_map(|(name, e)| read_condition(&mut ctx, &empty, name, e))
        .collect();
    conds.sort_by(|a, b| a.name.cmp(&b.name));

    let names: BTreeSet<String> = conds
        .iter()
        .flat_map(|c| {
            std::iter::once(c.name.clone()).chain(c.subs.iter().map(move |s| format!("{}.{}", c.name, s.name)))
        })
        .collect();
    let mut aliases = Vec::new();
    for (old, new) in c.get("aliases").and_then(Value::as_table).unwrap_or(&empty) {
        let Some(new) = new.as_str() else {
            ctx.problems.push(format!("alias {old}: not a string"));
            continue;
        };
        if names.contains(old) {
            ctx.problems.push(format!("alias {old}: the name is in use"));
        }
        if !names.contains(new) {
            ctx.problems.push(format!("alias {old}: {new} is not a condition"));
        }
        aliases.push((old.clone(), new.to_owned()));
    }
    if ctx.problems.is_empty() {
        Ok(Catalog {
            conditions: conds,
            aliases,
        })
    } else {
        Err(ctx.problems)
    }
}
