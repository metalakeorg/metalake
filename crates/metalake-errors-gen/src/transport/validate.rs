//! The contract's rules (K1–K16): every problem of `transport.toml` against its schema, the catalog and the glossary,
//! with where it is. An ERROR stops the generator, as a problem of `conditions.toml` does; a WARNING is reviewed; a
//! NOTE informs (K9). The port of the workshop's `validar-contrato.py`.
//!
//! The schema is this module's constants ([`TABLES`], [`CATEGORIES`], [`ADMITS`]); a test keeps them equal to
//! `esquema.toml`, which stays the document (D6).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use crate::model::Catalog;
use crate::toml_ord::{self, Node, Table};

/// How bad a problem is (K9).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Severity {
    /// The contract is invalid: nothing is generated.
    Error,
    /// To review.
    Warning,
    /// To know.
    Note,
}

/// A problem of the contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Problem {
    /// How bad.
    pub severity: Severity,
    /// The rule (`K6`, `esquema`…).
    pub rule: &'static str,
    /// Where (`boundary.trino.match[2]`).
    pub at: String,
    /// What.
    pub message: String,
}

impl std::fmt::Display for Problem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?} {} · {}: {}", self.severity, self.rule, self.at, self.message)
    }
}

/// A table of the schema: its name, its fields with their types, and which are required.
pub type TableSpec = (
    &'static str,
    &'static [(&'static str, &'static str)],
    &'static [&'static str],
);

/// The tables of the schema.
pub const TABLES: &[TableSpec] = &[
    ("root", &[("version", "integer")], &["version"]),
    (
        "standard",
        &[("name", "text"), ("version", "text"), ("media", "text")],
        &["name", "version"],
    ),
    (
        "slot",
        &[
            ("shape", "category:shape"),
            ("cardinality", "category:cardinality"),
            ("budget", "integer"),
        ],
        &["shape", "cardinality"],
    ),
    ("part", &[("shape", "category:shape")], &["shape"]),
    (
        "boundary",
        &[
            ("system", "text"),
            ("medium", "category:medium"),
            ("direction", "category:direction"),
            ("control", "category:control"),
            ("fidelity", "category:fidelity"),
            ("standard", "ref:standard"),
            ("loss", "list<ref:part>"),
            ("discriminator", "list<ref:slot>"),
            ("condition", "list<ref:condition>"),
        ],
        &["system", "medium", "direction", "control", "fidelity", "standard"],
    ),
    ("gap", &[("message", "text")], &["message"]),
    (
        "vector",
        &[
            ("boundary", "ref:boundary"),
            ("condition", "ref:condition"),
            ("codec", "list<category:verb>"),
            ("params", "map<text, text>"),
            ("slot", "map<ref:slot, text>"),
        ],
        &["boundary", "condition", "codec", "slot"],
    ),
];

/// The closed enumerations: the glossary's values.
pub const CATEGORIES: &[(&str, &[&str])] = &[
    ("shape", &["text", "identifier", "integer", "json", "list", "exception"]),
    ("cardinality", &["one", "many"]),
    (
        "medium",
        &["wire", "process", "language", "terminal", "tunnel", "library"],
    ),
    ("direction", &["inbound", "outbound", "round_trip"]),
    (
        "control",
        &[
            "both_ours",
            "ours_only",
            "foreign_spec",
            "foreign_container",
            "foreign_type",
        ],
    ),
    ("fidelity", &["lossless", "projection", "none", "not_applicable"]),
    ("verb", &["encode", "decode"]),
];

/// Which shape of part each shape of slot admits (K4).
pub const ADMITS: &[(&str, &[&str])] = &[
    ("text", &["text", "identifier", "integer", "json", "list"]),
    ("json", &["text", "identifier", "integer", "json", "list", "exception"]),
    ("list", &["text", "identifier", "integer", "json", "list"]),
    ("identifier", &["identifier"]),
    ("integer", &["integer", "identifier"]),
    ("exception", &["identifier"]),
];

/// The fields of a `match` row and of a `project` row (besides the slot a `project` row gives).
pub const MATCH_FIELDS: &[&str] = &[
    "slot",
    "is",
    "mark",
    "present",
    "otherwise",
    "on",
    "pattern",
    "params",
    "example",
    "condition",
    "gap",
];
const PROJECT_FIELDS: &[&str] = &["part", "is", "otherwise"];
const TOP: &[&str] = &["standard", "part", "boundary", "gap", "vector"];
const BOUNDARY_EXTRA: &[&str] = &["encode", "decode", "mark", "gap", "match", "project"];
/// The parts with closed values a `project` row can test (K13).
pub const CLOSED: &[&str] = &[
    "condition.name",
    "condition.kind",
    "condition.retry",
    "condition.class",
    "condition.http",
];

fn lookup<'a>(list: &'a [(&str, &'a [&'a str])], key: &str) -> &'a [&'a str] {
    list.iter().find(|(k, _)| *k == key).map_or(&[], |(_, v)| v)
}

fn texts(n: Option<&Node>) -> Vec<&str> {
    match n {
        Some(Node::Str(s)) => vec![s.as_str()],
        Some(Node::Array(a)) => a.iter().filter_map(Node::as_str).collect(),
        _ => Vec::new(),
    }
}

/// A literal as the Python prototype printed it, to compare rows.
fn key(n: &Node) -> String {
    match n {
        Node::Str(s) => format!("{s:?}"),
        Node::Int(i) => i.to_string(),
        Node::Bool(b) => b.to_string(),
        Node::Array(a) => format!("[{}]", a.iter().map(key).collect::<Vec<_>>().join(", ")),
        Node::Table(_) | Node::Other => "?".to_owned(),
    }
}

type Slots<'a> = BTreeMap<(&'a str, &'a str), &'a Table>;
/// The `project` rows of each slot: their index, the part they test (none for `otherwise`) and their values.
type ProjectRows<'a> = BTreeMap<&'a str, Vec<(usize, Option<&'a str>, Vec<String>)>>;

struct V<'a> {
    found: Vec<Problem>,
    words: BTreeSet<String>,
    values: BTreeMap<String, Vec<String>>,
    catalog: &'a Catalog,
    slots: Slots<'a>,
    parts: BTreeMap<&'a str, &'a Table>,
    gaps: BTreeSet<&'a str>,
    used_std: BTreeSet<&'a str>,
    used_slot: BTreeSet<(&'a str, &'a str)>,
    used_part: BTreeSet<&'a str>,
    used_gap: BTreeSet<&'a str>,
}

impl<'a> V<'a> {
    fn report(&mut self, severity: Severity, rule: &'static str, at: impl Into<String>, message: impl Into<String>) {
        self.found.push(Problem {
            severity,
            rule,
            at: at.into(),
            message: message.into(),
        });
    }
    fn error(&mut self, rule: &'static str, at: impl Into<String>, message: impl Into<String>) {
        self.report(Severity::Error, rule, at, message);
    }

    fn has_condition(&self, name: &str) -> bool {
        self.catalog.conditions.iter().any(|c| c.name == name)
    }

    /// The values a closed part can have: the glossary's, the catalog's names, or none (`condition.http`: an integer).
    fn closed_values(&self, part: &str) -> Option<Vec<String>> {
        match part {
            "condition.name" => Some(self.catalog.conditions.iter().map(|c| c.name.clone()).collect()),
            "condition.http" => None,
            _ => self.values.get(part.split('.').nth(1).unwrap_or_default()).cloned(),
        }
    }

    fn check_fields(&mut self, table: &str, at: &str, row: &Table, extra: &[&str]) {
        let Some((_, fields, required)) = TABLES.iter().find(|(t, _, _)| *t == table) else {
            return;
        };
        for f in *required {
            if row.get(f).is_none() {
                self.error("esquema", at, format!("falta el campo obligatorio «{f}»"));
            }
        }
        for (f, val) in row {
            if extra.contains(&f.as_str()) {
                continue;
            }
            let Some((_, ty)) = fields.iter().find(|(name, _)| name == f) else {
                self.error("K12", at, format!("campo «{f}» que el esquema no declara para {table}"));
                continue;
            };
            if *ty == "text" && val.as_str().is_none() {
                self.error("esquema", at, format!("«{f}» tiene que ser texto"));
            } else if *ty == "integer" && val.as_integer().is_none() {
                self.error("esquema", at, format!("«{f}» tiene que ser un entero"));
            } else if let Some(cat) = ty.strip_prefix("category:") {
                let allowed = lookup(CATEGORIES, cat);
                if !val.as_str().is_some_and(|v| allowed.contains(&v)) {
                    self.error(
                        "esquema",
                        at,
                        format!("«{f}» = «{}» no es un valor de {cat} {allowed:?}", key(val)),
                    );
                }
            } else if ty.starts_with("list<") && val.as_array().is_none() {
                self.error("esquema", at, format!("«{f}» tiene que ser una lista"));
            }
        }
    }

    fn slot_shape(&self, std: &str, slot: &str) -> &str {
        self.slots
            .get(&(std, slot))
            .and_then(|s| s.get("shape"))
            .and_then(Node::as_str)
            .unwrap_or_default()
    }

    /// K4, K6, K14: each part of a codec to a slot (or a member of a json slot) that admits it.
    fn codec(&mut self, w: &str, std: &'a str, b: &'a Table, verb: &str, bound: &mut BTreeSet<&'a str>) {
        let Some(codec) = b.get(verb).and_then(Node::as_table) else {
            return;
        };
        let combined: BTreeSet<&str> = rows(b, "project")
            .flat_map(|r| {
                r.iter()
                    .map(|(k, _)| k.as_str())
                    .filter(|k| !PROJECT_FIELDS.contains(k))
            })
            .collect();
        let mut per_slot: BTreeMap<&str, usize> = BTreeMap::new();
        for (p, target) in codec {
            if p == "condition" {
                continue;
            }
            let wc = format!("{w}.{verb}.{p}");
            let Some(part) = self.parts.get(p.as_str()).copied() else {
                self.error("K6", wc, "no es una parte");
                continue;
            };
            let p: &'a str = self.parts.get_key_value(p.as_str()).map_or("", |(k, _)| k);
            self.used_part.insert(p);
            let targets: Vec<&'a str> = match target {
                Node::Str(s) => vec![s.as_str()],
                Node::Array(a) => a.iter().filter_map(Node::as_str).collect(),
                _ => Vec::new(),
            };
            for t in targets {
                let mut slot = t;
                let head = t.split('.').next().unwrap_or_default();
                if !self.slots.contains_key(&(std, t)) && self.slots.contains_key(&(std, head)) {
                    if self.slot_shape(std, head) != "json" {
                        self.error("K14", &wc, format!("«{t}»: {head} no es json, no tiene miembros"));
                        continue;
                    }
                    slot = head;
                }
                if !self.slots.contains_key(&(std, slot)) {
                    self.error("K6", &wc, format!("«{slot}» no es una ranura de {std}"));
                    continue;
                }
                self.used_slot.insert((std, slot));
                bound.insert(slot);
                *per_slot.entry(slot).or_default() += 1;
                let s_shape = self.slot_shape(std, slot).to_owned();
                let p_shape = part.get("shape").and_then(Node::as_str).unwrap_or_default();
                let ok = if verb == "encode" {
                    lookup(ADMITS, &s_shape).contains(&p_shape)
                } else {
                    s_shape == "json" || lookup(ADMITS, p_shape).contains(&s_shape.as_str())
                };
                if !ok {
                    let msg = if verb == "encode" {
                        format!("una parte {p_shape} no cabe en la ranura {slot} ({s_shape})")
                    } else {
                        format!("la ranura {slot} ({s_shape}) no cabe en una parte {p_shape}")
                    };
                    self.error("K4", &wc, msg);
                }
            }
        }
        for (slot, n) in per_slot {
            let one = self
                .slots
                .get(&(std, slot))
                .and_then(|s| s.get("cardinality"))
                .and_then(Node::as_str)
                == Some("one");
            if one && n > 1 && !(verb == "encode" && combined.contains(slot)) {
                self.error(
                    "K4",
                    format!("{w}.{verb}"),
                    format!("la ranura {slot} es de cardinality one y recibe {n} partes"),
                );
            }
        }
    }

    /// K11, K12, K6: a `match` row has its fields, one predicate, one destination, and the destination exists.
    fn match_shape(&mut self, wm: &str, m: &'a Table) {
        let extra: Vec<&str> = m
            .iter()
            .map(|(k, _)| k.as_str())
            .filter(|k| !MATCH_FIELDS.contains(k))
            .collect();
        if !extra.is_empty() {
            self.error("K12", wm, format!("campos que el esquema no declara: {extra:?}"));
        }
        let preds: Vec<&str> = ["is", "mark", "present", "otherwise"]
            .into_iter()
            .filter(|k| m.get(k).is_some())
            .collect();
        let ends: Vec<&str> = ["condition", "gap"]
            .into_iter()
            .filter(|k| m.get(k).is_some())
            .collect();
        if preds.len() != 1 {
            self.error(
                "K11",
                wm,
                format!("tiene que tener exactamente un predicado (is, mark, present u otherwise); tiene {preds:?}"),
            );
        }
        if ends.len() != 1 {
            self.error(
                "K11",
                wm,
                format!("tiene que tener exactamente un destino (condition o gap); tiene {ends:?}"),
            );
        }
        if let Some(c) = m.get("condition").and_then(Node::as_str)
            && !self.has_condition(c.split('.').next().unwrap_or_default())
        {
            self.error("K6", wm, format!("condition «{c}» no está en conditions.toml"));
        }
        if let Some(g) = m.get("gap").and_then(Node::as_str) {
            match self.gaps.get(g) {
                Some(g) => {
                    self.used_gap.insert(g);
                }
                None => self.error("K6", wm, format!("gap «{g}» no existe")),
            }
        }
    }

    /// K11: the inbound rows are predicates.
    fn matches(&mut self, w: &str, std: &'a str, b: &'a Table, tested: &mut BTreeSet<&'a str>) {
        let rows: Vec<&'a Table> = rows(b, "match").collect();
        let discriminator = texts(b.get("discriminator"));
        let mut seen: Vec<String> = Vec::new();
        for (i, m) in rows.iter().enumerate() {
            let wm = format!("{w}.match[{i}]");
            self.match_shape(&wm, m);
            seen.push(
                m.iter()
                    .filter(|(k, _)| !["condition", "gap"].contains(&k.as_str()))
                    .map(|(k, v)| format!("{k}={}", key(v)))
                    .collect::<Vec<_>>()
                    .join(","),
            );
            if let Some(o) = m.get("otherwise") {
                if o.as_bool() != Some(true) {
                    self.error("K11", &wm, "otherwise solo vale true");
                }
                if m.get("slot").is_some() {
                    self.error("K11", &wm, "otherwise no prueba ninguna ranura");
                }
                if i != rows.len() - 1 {
                    self.error(
                        "K11",
                        &wm,
                        "otherwise tiene que ser el último match: los de después no se cumplen nunca",
                    );
                }
                continue;
            }
            let Some(slot) = m.get("slot").and_then(Node::as_str) else {
                self.error("K11", &wm, "un match que no es otherwise prueba una ranura (slot)");
                continue;
            };
            let Some(((_, slot), _)) = self.slots.get_key_value(&(std, slot)) else {
                self.error("K6", &wm, format!("«{slot}» no es una ranura de {std}"));
                continue;
            };
            let slot: &'a str = slot;
            if !discriminator.contains(&slot) {
                self.error(
                    "K11",
                    &wm,
                    format!("«{slot}» no está en el discriminator de la frontera"),
                );
            }
            tested.insert(slot);
            self.used_slot.insert((std, slot));
            let shape = self.slot_shape(std, slot).to_owned();
            self.slot_values(&wm, m, slot, &shape);
        }
        for m in &rows {
            if let Some(on) = m.get("on").and_then(Node::as_str) {
                tested.insert(on);
            }
        }
        self.patterns(w, std, &rows, &discriminator);
        let mut dups: BTreeSet<&String> = BTreeSet::new();
        for (i, s) in seen.iter().enumerate() {
            if seen[..i].contains(s) {
                dups.insert(s);
            }
        }
        for d in dups {
            self.error(
                "K11",
                format!("{w}.match"),
                format!("dos match con el mismo predicado {{{d}}}: el segundo no se cumple nunca"),
            );
        }
    }

    /// K11: the values a row tests its slot with (`is`, `mark`, `present`) fit the slot's shape.
    fn slot_values(&mut self, wm: &str, m: &Table, slot: &str, shape: &str) {
        if let Some(is) = m.get("is") {
            let integer = shape == "integer";
            let ok = is.as_array().is_some_and(|a| {
                !a.is_empty()
                    && a.iter().all(|x| {
                        if integer {
                            x.as_integer().is_some()
                        } else {
                            x.as_str().is_some()
                        }
                    })
            });
            if !ok {
                let want = if integer { "enteros" } else { "textos" };
                self.error(
                    "K11",
                    wm,
                    format!("is tiene que ser una lista no vacía de {want} (la ranura {slot} es {shape})"),
                );
            }
        }
        if let Some(mark) = m.get("mark")
            && (!["text", "identifier"].contains(&shape) || mark.as_str().is_none_or(str::is_empty))
        {
            self.error(
                "K11",
                wm,
                format!("mark es un texto no vacío, y solo en una ranura de texto ({slot} es {shape})"),
            );
        }
        if m.get("present").is_some_and(|p| p.as_bool().is_none()) {
            self.error("K11", wm, "present es true o false");
        }
    }

    /// The parameters of a condition (`NAME` or `NAME.REASON`): every one it declares, and the required ones.
    fn condition_params(&self, name: &str) -> Option<(BTreeSet<String>, BTreeSet<String>)> {
        let (base, reason) = name.split_once('.').map_or((name, None), |(b, r)| (b, Some(r)));
        let c = self.catalog.conditions.iter().find(|c| c.name == base)?;
        let sub = reason.and_then(|r| c.subs.iter().find(|s| s.name == r));
        let all = c.params.iter().chain(sub.map_or(&[][..], |s| &s.params[..]));
        let declared = all.clone().map(|p| p.name.clone()).collect();
        let required = all.filter(|p| !p.optional).map(|p| p.name.clone()).collect();
        Some((declared, required))
    }

    /// K16: a row with a pattern reads a foreign error's template whole, from a text slot of its discriminator; its
    /// pattern compiles and matches its own example whole; each group gives a parameter the condition declares, and
    /// the required ones are given; no earlier row takes its example.
    fn patterns(&mut self, w: &str, std: &'a str, rows: &[&'a Table], discriminator: &[&str]) {
        let mut compiled: Vec<Option<regex::Regex>> = Vec::new();
        for (i, m) in rows.iter().enumerate() {
            let wm = format!("{w}.match[{i}]");
            let pattern = m.get("pattern").and_then(Node::as_str);
            let on = m.get("on").and_then(Node::as_str);
            let params = texts(m.get("params"));
            let example = m.get("example").and_then(Node::as_str);
            let Some(pattern) = pattern else {
                if on.is_some() || !params.is_empty() || example.is_some() {
                    self.error("K16", &wm, "on, params y example solo van con pattern");
                }
                compiled.push(None);
                continue;
            };
            match on {
                Some(on) if discriminator.contains(&on) => {
                    self.used_slot.insert((std, on));
                    let shape = self.slot_shape(std, on).to_owned();
                    if !["text", "identifier"].contains(&shape.as_str()) {
                        self.error("K16", &wm, format!("pattern lee una ranura de texto ({on} es {shape})"));
                    }
                }
                Some(on) => self.error(
                    "K16",
                    &wm,
                    format!("on «{on}» no está en el discriminator de la frontera"),
                ),
                None => self.error("K16", &wm, "un pattern dice en qué ranura lee (on)"),
            }
            let re = match regex::Regex::new(pattern) {
                Ok(re) => re,
                Err(e) => {
                    self.error("K16", &wm, format!("pattern no compila: {e}"));
                    compiled.push(None);
                    continue;
                }
            };
            if !pattern.trim_start_matches("(?s)").starts_with('^') || !pattern.ends_with('$') {
                self.error(
                    "K16",
                    &wm,
                    "un pattern encaja con el texto entero: empieza por ^ y acaba en $",
                );
            }
            if re.captures_len() - 1 != params.len() {
                self.error(
                    "K16",
                    &wm,
                    format!(
                        "pattern tiene {} grupos y params {} nombres",
                        re.captures_len() - 1,
                        params.len()
                    ),
                );
            }
            match example {
                Some(example) if !re.is_match(example) => {
                    self.error("K16", &wm, format!("pattern no encaja con su ejemplo «{example}»"));
                }
                Some(_) => {}
                None => self.error("K16", &wm, "un pattern lleva el ejemplo con que se comprueba (example)"),
            }
            if let Some(name) = m.get("condition").and_then(Node::as_str)
                && let Some((declared, required)) = self.condition_params(name)
            {
                for p in &params {
                    if !declared.contains(*p) {
                        self.error("K16", &wm, format!("params da «{p}», que {name} no declara"));
                    }
                }
                let given: BTreeSet<&str> = params.iter().copied().chain(["cause"]).collect();
                for r in &required {
                    if !given.contains(r.as_str()) {
                        self.error("K16", &wm, format!("{name} requiere «{r}», que ningún grupo da"));
                    }
                }
            }
            compiled.push(Some(re));
        }
        self.pattern_shadows(w, rows, &compiled);
    }

    /// K16: no earlier row takes a row's example: its slot holds its first `is`, its `on` holds the example.
    fn pattern_shadows(&mut self, w: &str, rows: &[&'a Table], compiled: &[Option<regex::Regex>]) {
        for (i, m) in rows.iter().enumerate() {
            let (Some(example), Some(slot)) = (
                m.get("example").and_then(Node::as_str),
                m.get("slot").and_then(Node::as_str),
            ) else {
                continue;
            };
            let value = m
                .get("is")
                .and_then(Node::as_array)
                .and_then(|a| a.first())
                .and_then(Node::as_str);
            let on = m.get("on").and_then(Node::as_str);
            let holds = |j: usize| {
                let r = rows[j];
                let rslot = r.get("slot").and_then(Node::as_str);
                let given = |s: Option<&str>| match s {
                    Some(s) if Some(s) == on => Some(example),
                    Some(s) if s == slot => value,
                    _ => None,
                };
                let pred = if r.get("otherwise").is_some() {
                    true
                } else if let Some(is) = r.get("is").and_then(Node::as_array) {
                    given(rslot).is_some_and(|v| is.iter().any(|x| x.as_str() == Some(v)))
                } else if let Some(mark) = r.get("mark").and_then(Node::as_str) {
                    given(rslot).is_some_and(|v| v.starts_with(mark))
                } else if let Some(p) = r.get("present").and_then(Node::as_bool) {
                    given(rslot).is_some() == p
                } else {
                    false
                };
                pred && match (&compiled[j], r.get("on").and_then(Node::as_str)) {
                    (Some(re), ron) => given(ron).is_some_and(|t| re.is_match(t)),
                    (None, _) => r.get("pattern").is_none(),
                }
            };
            if let Some(first) = (0..i).find(|&j| holds(j)) {
                self.error(
                    "K16",
                    format!("{w}.match[{i}]"),
                    format!("match[{first}] se cumple antes con su ejemplo: esta fila no se cumple nunca"),
                );
            }
        }
    }

    /// K13: a row tests a closed part the codec carries, with values that part has.
    fn project_part(&mut self, wr: &str, r: &'a Table, enc_parts: &BTreeSet<&str>) -> Option<(&'a str, Vec<String>)> {
        let part = r.get("part").and_then(Node::as_str).unwrap_or_default();
        if !CLOSED.contains(&part) {
            self.error(
                "K13",
                wr,
                format!("prueba «{part}», que no es una parte de valores cerrados {CLOSED:?}"),
            );
            return None;
        }
        let part: &'a str = CLOSED.iter().find(|c| **c == part).copied().unwrap_or_default();
        if !enc_parts.contains(part) {
            self.error("K13", wr, format!("prueba {part}, que el códec encode no lleva"));
        }
        let values: Vec<&Node> = r
            .get("is")
            .and_then(Node::as_array)
            .map(|a| a.iter().collect())
            .unwrap_or_default();
        let domain = self.closed_values(part);
        let mut bad: Vec<String> = values
            .iter()
            .filter(|x| {
                let typed = if part == "condition.http" {
                    x.as_integer().is_some()
                } else {
                    x.as_str().is_some()
                };
                !typed
                    || domain
                        .as_ref()
                        .is_some_and(|d| !x.as_str().is_some_and(|s| d.iter().any(|v| v == s)))
            })
            .map(|x| key(x))
            .collect();
        if values.is_empty() {
            bad.push("(vacío)".to_owned());
        }
        if !bad.is_empty() {
            self.error("K13", wr, format!("is lleva valores que {part} no tiene: {bad:?}"));
        }
        let values = values
            .iter()
            .map(|x| x.as_str().map_or_else(|| key(x), str::to_owned))
            .collect();
        Some((part, values))
    }

    /// K13: the outbound projections are total and closed.
    fn projects(&mut self, w: &str, std: &'a str, b: &'a Table) {
        let enc = b.get("encode").and_then(Node::as_table);
        let enc_parts: BTreeSet<&str> = enc
            .map(|t| t.iter().map(|(k, _)| k.as_str()).collect())
            .unwrap_or_default();
        let enc_slots: BTreeSet<&str> = enc
            .map(|t| t.iter().flat_map(|(_, v)| texts(Some(v))).collect())
            .unwrap_or_default();
        let mut by_slot: ProjectRows<'a> = BTreeMap::new();
        for (i, r) in rows(b, "project").enumerate() {
            let wr = format!("{w}.project[{i}]");
            let targets: Vec<(&'a String, &'a Node)> = r
                .iter()
                .filter(|(k, _)| !PROJECT_FIELDS.contains(&k.as_str()))
                .collect();
            let [(slot, value)] = targets.as_slice() else {
                let names: Vec<&String> = targets.iter().map(|(k, _)| *k).collect();
                self.error(
                    "K13",
                    &wr,
                    format!("tiene que dar exactamente una ranura; da {names:?}"),
                );
                continue;
            };
            let slot: &'a str = slot.as_str();
            if !self.slots.contains_key(&(std, slot)) {
                self.error(
                    "K12",
                    &wr,
                    format!("«{slot}» no es un campo del esquema ni una ranura de {std}"),
                );
                continue;
            }
            if !enc_slots.contains(slot) {
                self.error("K13", &wr, format!("la ranura {slot} no la escribe el códec encode"));
            }
            self.used_slot.insert((std, slot));
            let integer = self.slot_shape(std, slot) == "integer";
            let ok = if integer {
                value.as_integer().is_some()
            } else {
                value.as_str().is_some_and(|s| !s.is_empty())
            };
            if !ok {
                let want = if integer { "un entero" } else { "un texto" };
                self.error("K13", &wr, format!("el valor de {slot} tiene que ser {want}"));
            }
            let preds: Vec<&str> = ["is", "otherwise"].into_iter().filter(|k| r.get(k).is_some()).collect();
            if preds.len() != 1 {
                self.error(
                    "K13",
                    &wr,
                    format!("tiene que tener exactamente un predicado (is u otherwise); tiene {preds:?}"),
                );
                continue;
            }
            if let Some(o) = r.get("otherwise") {
                if o.as_bool() != Some(true) || r.get("part").is_some() {
                    self.error("K13", &wr, "otherwise vale true y no prueba ninguna parte");
                }
                by_slot.entry(slot).or_default().push((i, None, Vec::new()));
                continue;
            }
            let Some((part, values)) = self.project_part(&wr, r, &enc_parts) else {
                continue;
            };
            by_slot.entry(slot).or_default().push((i, Some(part), values));
        }
        self.project_totals(w, by_slot);
    }

    /// K13: for each slot, no two rows alike, `otherwise` last, and total.
    fn project_totals(&mut self, w: &str, by_slot: ProjectRows<'a>) {
        for (slot, rows) in by_slot {
            let seen: Vec<(Option<&str>, &Vec<String>)> = rows.iter().map(|(_, p, v)| (*p, v)).collect();
            let mut dups = BTreeSet::new();
            for (i, s) in seen.iter().enumerate() {
                if seen[..i].contains(s) {
                    dups.insert(format!("{s:?}"));
                }
            }
            for d in dups {
                self.error(
                    "K13",
                    format!("{w}.project"),
                    format!("dos filas iguales para {slot}: {d}"),
                );
            }
            let ends: Vec<usize> = rows
                .iter()
                .filter(|(_, p, _)| p.is_none())
                .map(|(i, _, _)| *i)
                .collect();
            let last = rows.last().map(|(i, _, _)| *i);
            if let Some(first) = ends.first() {
                if Some(*first) != last {
                    self.error(
                        "K13",
                        format!("{w}.project[{first}]"),
                        format!("otherwise no es la última fila de {slot}: las de después no se cumplen nunca"),
                    );
                }
            } else {
                let probed: BTreeSet<&str> = rows.iter().filter_map(|(_, p, _)| *p).collect();
                let covered: BTreeSet<&String> = rows.iter().flat_map(|(_, _, v)| v).collect();
                let whole = if probed.len() == 1 {
                    probed.first().and_then(|p| self.closed_values(p))
                } else {
                    None
                };
                let missing: Vec<&String> = whole.iter().flatten().filter(|v| !covered.contains(v)).collect();
                if whole.is_none() || !missing.is_empty() {
                    let tail = if whole.is_some() {
                        format!(" o los valores {missing:?}")
                    } else {
                        String::new()
                    };
                    self.error(
                        "K13",
                        format!("{w}.project"),
                        format!("la proyección de {slot} no es total: le falta otherwise{tail}"),
                    );
                }
            }
        }
    }

    /// The marks and the gaps of a boundary's slots (K6, K11).
    fn marks_and_gaps(&mut self, w: &str, std: &'a str, b: &'a Table, bound: &BTreeSet<&'a str>) {
        for key in ["mark", "gap"] {
            let Some(t) = b.get(key).and_then(Node::as_table) else {
                continue;
            };
            for (slot, value) in t {
                let head: &str = if self.slots.contains_key(&(std, slot.as_str())) {
                    slot
                } else {
                    slot.split('.').next().unwrap_or_default()
                };
                let Some(((_, head), _)) = self.slots.get_key_value(&(std, head)) else {
                    self.error(
                        "K6",
                        format!("{w}.{key}"),
                        format!("«{slot}» no es una ranura de {std}"),
                    );
                    continue;
                };
                let head: &'a str = head;
                self.used_slot.insert((std, head));
                if key == "gap" {
                    match value.as_str().and_then(|g| self.gaps.get(g)) {
                        Some(g) => {
                            self.used_gap.insert(g);
                        }
                        None => self.error(
                            "K6",
                            format!("{w}.gap"),
                            format!("«{slot}» → «{}», que no es un hueco", key_of(value)),
                        ),
                    }
                } else if value.as_str().is_none_or(str::is_empty) {
                    self.error(
                        "K11",
                        format!("{w}.mark"),
                        format!("la marca de {slot} es un texto no vacío"),
                    );
                } else if !bound.contains(head) {
                    self.error(
                        "K11",
                        format!("{w}.mark"),
                        format!("{slot} no está en ningún códec: nadie escribe ni lee su marca"),
                    );
                }
            }
        }
    }

    fn boundary(&mut self, bid: &str, b: &'a Table, standards: &'a Table) {
        let w = format!("boundary.{bid}");
        self.check_fields("boundary", &w, b, BOUNDARY_EXTRA);
        let std_name = b.get("standard").and_then(Node::as_str).unwrap_or_default();
        let Some((std, _)) = standards.iter().find(|(k, _)| k.as_str() == std_name) else {
            self.error("K6", &w, format!("standard «{std_name}» no existe"));
            return;
        };
        let std: &'a str = std.as_str();
        self.used_std.insert(std);
        for p in texts(b.get("loss")) {
            match self.parts.get_key_value(p) {
                Some((p, _)) => {
                    self.used_part.insert(p);
                }
                None => self.error("K6", &w, format!("loss cita la parte «{p}», que no existe")),
            }
        }
        for c in texts(b.get("condition")) {
            if !self.has_condition(c) {
                self.error("K6", &w, format!("condition «{c}» no está en conditions.toml"));
            }
        }
        for slot in texts(b.get("discriminator")) {
            match self.slots.get_key_value(&(std, slot)) {
                Some(((_, s), _)) => {
                    self.used_slot.insert((std, s));
                }
                None => self.error(
                    "K6",
                    &w,
                    format!("discriminator cita «{slot}», que no es una ranura de {std}"),
                ),
            }
        }
        let mut bound = BTreeSet::new();
        self.codec(&w, std, b, "encode", &mut bound);
        self.codec(&w, std, b, "decode", &mut bound);
        let mut tested = BTreeSet::new();
        self.matches(&w, std, b, &mut tested);
        self.projects(&w, std, b);
        self.marks_and_gaps(&w, std, b, &bound);
        // K2: an outbound boundary carries or loses each part, exactly once
        let direction = b.get("direction").and_then(Node::as_str);
        if direction == Some("outbound") {
            let enc: BTreeSet<&str> = b
                .get("encode")
                .and_then(Node::as_table)
                .map(|t| {
                    t.iter()
                        .map(|(k, _)| k.as_str())
                        .filter(|k| *k != "condition")
                        .collect()
                })
                .unwrap_or_default();
            let loss: BTreeSet<&str> = texts(b.get("loss")).into_iter().collect();
            let parts: Vec<&str> = self.parts.keys().copied().collect();
            for p in parts {
                match (enc.contains(p), loss.contains(p)) {
                    (true, true) => self.error("K2", &w, format!("«{p}» está a la vez en encode y en loss")),
                    (false, false) => self.error("K2", &w, format!("«{p}» ni está en encode ni en loss")),
                    _ => {}
                }
            }
            if b.get("fidelity").and_then(Node::as_str) == Some("lossless") && !loss.is_empty() {
                self.error("K2", &w, format!("es lossless y pierde {loss:?}"));
            }
        }
        // K3: a discriminator, and each of its slots bound in a codec or tested by a match
        let discriminator = texts(b.get("discriminator"));
        if discriminator.is_empty() {
            self.error("K3", &w, "no declara discriminator");
        }
        for slot in discriminator {
            if !bound.contains(slot) && !tested.contains(slot) {
                self.error(
                    "K3",
                    &w,
                    format!("la ranura {slot} del discriminator no está en ningún códec"),
                );
            }
        }
        if direction == Some("outbound") && b.get("encode").is_none() {
            self.error("K2", &w, "una salida sin códec encode");
        }
        if direction == Some("inbound") && b.get("decode").is_none() {
            self.error("K2", &w, "una entrada sin códec decode");
        }
    }

    fn vector(&mut self, vid: &str, x: &'a Table, boundaries: &'a Table) {
        let w = format!("vector.{vid}");
        self.check_fields("vector", &w, x, &[]);
        let bname = x.get("boundary").and_then(Node::as_str).unwrap_or_default();
        let Some(b) = boundaries.get(bname).and_then(Node::as_table) else {
            self.error("K6", &w, format!("boundary «{bname}» no existe"));
            return;
        };
        let cname = x.get("condition").and_then(Node::as_str).unwrap_or_default();
        match self.catalog.conditions.iter().find(|c| c.name == cname) {
            None => self.error("K6", &w, format!("condition «{cname}» no está en conditions.toml")),
            Some(cond) => {
                let names: BTreeSet<&str> = cond.params.iter().map(|p| p.name.as_str()).collect();
                let given: BTreeSet<&str> = x
                    .get("params")
                    .and_then(Node::as_table)
                    .map(|t| t.iter().map(|(k, _)| k.as_str()).collect())
                    .unwrap_or_default();
                if given != names {
                    self.error(
                        "K10",
                        &w,
                        format!("params {given:?} no son los de la condición {names:?}"),
                    );
                }
            }
        }
        for verb in texts(x.get("codec")) {
            if !lookup(CATEGORIES, "verb").contains(&verb) {
                self.error("esquema", &w, format!("codec «{verb}» no es un verbo"));
            } else if b.get(verb).is_none() {
                self.error("K10", &w, format!("la frontera no tiene códec {verb}"));
            }
        }
        let std = b.get("standard").and_then(Node::as_str).unwrap_or_default();
        if let Some(t) = x.get("slot").and_then(Node::as_table) {
            for (slot, _) in t {
                match self.slots.get_key_value(&(std, slot.as_str())) {
                    Some((k, _)) => {
                        self.used_slot.insert(*k);
                    }
                    None => self.error("K6", &w, format!("«{slot}» no es una ranura de {std}")),
                }
            }
        }
    }
}

fn key_of(n: &Node) -> String {
    n.as_str().map_or_else(|| key(n), str::to_owned)
}

fn rows<'a>(b: &'a Table, key: &str) -> impl Iterator<Item = &'a Table> {
    b.get(key)
        .and_then(Node::as_array)
        .unwrap_or_default()
        .iter()
        .filter_map(Node::as_table)
}

/// Every problem of a contract, against the catalog and the glossary.
#[must_use]
pub fn validate(transport: &str, glossary: &str, catalog: &Catalog) -> Vec<Problem> {
    let problem = |rule, message: String| {
        vec![Problem {
            severity: Severity::Error,
            rule,
            at: "transport.toml".into(),
            message,
        }]
    };
    let data = match toml_ord::parse(transport) {
        Ok(t) => t,
        Err(e) => return problem("K5", e),
    };
    let glossary = match toml_ord::parse(glossary) {
        Ok(t) => t,
        Err(e) => return problem("K12", format!("glossary.toml: {e}")),
    };
    let empty = Table::new();
    let words_table = glossary.get("word").and_then(Node::as_table).unwrap_or(&empty);
    let words = words_table.iter().map(|(w, _)| w.to_lowercase()).collect();
    let values = words_table
        .iter()
        .filter_map(|(w, row)| {
            Some((
                w.clone(),
                row.get("values")?.as_table()?.iter().map(|(k, _)| k.clone()).collect(),
            ))
        })
        .collect();
    let table = |k: &str| data.get(k).and_then(Node::as_table).unwrap_or(&empty);
    let (standards, parts, gaps, boundaries, vectors) = (
        table("standard"),
        table("part"),
        table("gap"),
        table("boundary"),
        table("vector"),
    );
    let mut v = V {
        found: Vec::new(),
        words,
        values,
        catalog,
        slots: BTreeMap::new(),
        parts: parts
            .iter()
            .filter_map(|(k, n)| Some((k.as_str(), n.as_table()?)))
            .collect(),
        gaps: gaps.iter().map(|(k, _)| k.as_str()).collect(),
        used_std: BTreeSet::new(),
        used_slot: BTreeSet::new(),
        used_part: BTreeSet::new(),
        used_gap: BTreeSet::new(),
    };
    // the root and the table names
    let root: Table = toml_ord::parse(&data.iter().filter(|(_, n)| !matches!(n, Node::Table(_))).fold(
        String::new(),
        |mut out, (k, n)| {
            let _ = writeln!(out, "{k} = {}", key(n));
            out
        },
    ))
    .unwrap_or_default();
    v.check_fields("root", "raíz", &root, &[]);
    for (top, n) in &data {
        if matches!(n, Node::Table(_)) && !TOP.contains(&top.as_str()) {
            v.error("K12", top.clone(), "tabla que el esquema no declara");
        }
    }
    definitions(&mut v, standards, parts, gaps);
    for (bid, b) in boundaries {
        if let Some(b) = b.as_table() {
            v.boundary(bid, b, standards);
        }
    }
    for (vid, x) in vectors {
        if let Some(x) = x.as_table() {
            v.vector(vid, x, boundaries);
        }
    }
    budgets(&mut v, boundaries);
    used(&mut v, standards, parts, gaps);
    v.found.sort_by_key(|p| p.severity);
    v.found
}

/// The standards and their slots, the parts and the gaps (the schema, K8, K12).
fn definitions<'a>(v: &mut V<'a>, standards: &'a Table, parts: &'a Table, gaps: &'a Table) {
    // standard and slot
    for (sid, s) in standards {
        let Some(s) = s.as_table() else { continue };
        v.check_fields("standard", &format!("standard.{sid}"), s, &["slot"]);
        let version = s.get("version").and_then(Node::as_str).unwrap_or_default();
        if version.is_empty() || version.contains("por fijar") {
            v.report(
                Severity::Warning,
                "K8",
                format!("standard.{sid}"),
                format!("versión sin fijar: «{version}»"),
            );
        }
        let Some(slots) = s.get("slot").and_then(Node::as_table) else {
            continue;
        };
        for (slot, row) in slots {
            let Some(row) = row.as_table() else { continue };
            v.check_fields("slot", &format!("standard.{sid}.slot.{slot}"), row, &[]);
            v.slots.insert((sid.as_str(), slot.as_str()), row);
        }
    }
    // part and gap
    for (p, row) in parts {
        let Some(row) = row.as_table() else { continue };
        v.check_fields("part", &format!("part.{p}"), row, &[]);
        for seg in p.split('.') {
            if !v.words.contains(&seg.to_lowercase()) && seg != "frames" {
                v.error(
                    "K12",
                    format!("part.{p}"),
                    format!("«{seg}» no es una palabra del glosario"),
                );
            }
        }
    }
    for (g, row) in gaps {
        if let Some(row) = row.as_table() {
            v.check_fields("gap", &format!("gap.{g}"), row, &[]);
        }
    }
}

/// K15: a budget is a positive number of bytes, on a text, json or list slot that some encode writes.
fn budgets<'a>(v: &mut V<'a>, boundaries: &'a Table) {
    let mut written: BTreeSet<(&str, &str)> = BTreeSet::new();
    for (_, b) in boundaries {
        let Some(b) = b.as_table() else { continue };
        let std = b.get("standard").and_then(Node::as_str).unwrap_or_default();
        for (_, t) in b.get("encode").and_then(Node::as_table).into_iter().flatten() {
            for x in texts(Some(t)) {
                let slot = if v.slots.contains_key(&(std, x)) {
                    x
                } else {
                    x.split('.').next().unwrap_or_default()
                };
                written.insert((std, slot));
            }
        }
    }
    let with_budget: Vec<((&str, &str), Option<i64>, String)> = v
        .slots
        .iter()
        .filter_map(|(k, row)| {
            let b = row.get("budget")?;
            Some((
                *k,
                b.as_integer(),
                row.get("shape").and_then(Node::as_str).unwrap_or_default().to_owned(),
            ))
        })
        .collect();
    for ((sid, slot), budget, shape) in with_budget {
        let w = format!("standard.{sid}.slot.{slot}");
        if budget.is_none_or(|b| b <= 0) {
            v.error("K15", &w, "budget es un número positivo de bytes");
        }
        if !["text", "json", "list"].contains(&shape.as_str()) {
            v.error(
                "K15",
                &w,
                format!("budget en una ranura {shape}: solo texto, json o lista se cortan"),
            );
        }
        if !written.contains(&(sid, slot)) {
            v.error("K15", &w, "budget en una ranura que ningún códec encode escribe");
        }
    }
}

/// K7: what is defined is used.
fn used(v: &mut V<'_>, standards: &Table, parts: &Table, gaps: &Table) {
    for (sid, _) in standards {
        if !v.used_std.contains(sid.as_str()) {
            v.error("K7", format!("standard.{sid}"), "no lo usa ninguna frontera");
        }
    }
    for (p, _) in parts {
        if !v.used_part.contains(p.as_str()) {
            v.error("K7", format!("part.{p}"), "no la usa ningún códec ni ninguna pérdida");
        }
    }
    for (g, _) in gaps {
        if !v.used_gap.contains(g.as_str()) {
            v.report(
                Severity::Warning,
                "K7",
                format!("gap.{g}"),
                "ningún match ni ningún gap de frontera lo cita (lo esperan el contrato o el catálogo)",
            );
        }
    }
    let unused: Vec<String> = v
        .slots
        .keys()
        .filter(|k| !v.used_slot.contains(*k))
        .map(|(s, k)| format!("{s}.{k}"))
        .collect();
    if !unused.is_empty() {
        v.report(
            Severity::Note,
            "K7",
            "slot",
            format!("{} ranuras sin usar: {}", unused.len(), unused.join(", ")),
        );
    }
}
