//! Read the contract into types: `transport.toml` (its boundaries and standards), `concepts.toml` and
//! `glossary.toml`. What the emitters need, and nothing they would have to interpret again.

use crate::toml_ord::{self, Node, Table};

/// A literal of a row: what `is` lists and what a `project` row gives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Lit {
    /// A text.
    Text(String),
    /// An integer.
    Integer(i64),
}

/// The predicate of a row (CT11, K13).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pred {
    /// `is`.
    Is(Vec<Lit>),
    /// `mark`.
    Mark(String),
    /// `present`.
    Present(bool),
    /// `otherwise`.
    Otherwise,
}

/// Where a `match` row leads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    /// A condition (`NAME` or `NAME.REASON`).
    Condition(String),
    /// A gap.
    Gap(String),
}

/// A `[[boundary.<b>.match]]` row.
#[derive(Debug, Clone)]
pub struct MatchRow {
    /// The slot it tests; none for `otherwise`.
    pub slot: Option<String>,
    /// Its predicate.
    pub pred: Pred,
    /// The slot whose text `pattern` is matched against.
    pub on: Option<String>,
    /// A foreign error's template, as a regular expression matched whole.
    pub pattern: Option<String>,
    /// The parameters its groups give, in order.
    pub params: Vec<String>,
    /// An example of the text, which the pattern must match.
    pub example: Option<String>,
    /// Where it leads.
    pub target: Target,
}

/// A `[[boundary.<b>.project]]` row.
#[derive(Debug, Clone)]
pub struct ProjectRow {
    /// The slot it gives a value to.
    pub slot: String,
    /// The part it tests; none for `otherwise`.
    pub part: Option<String>,
    /// Its predicate.
    pub pred: Pred,
    /// The slot's value.
    pub value: Lit,
}

/// A slot of a standard.
#[derive(Debug, Clone)]
pub struct Slot {
    /// Its name.
    pub name: String,
    /// Its shape.
    pub shape: String,
    /// Its budget, in bytes.
    pub budget: Option<i64>,
}

/// A standard.
#[derive(Debug, Clone)]
pub struct Standard {
    /// Its id.
    pub id: String,
    /// Its media type.
    pub media: Option<String>,
    /// Its slots.
    pub slots: Vec<Slot>,
}

/// A boundary.
#[derive(Debug, Clone)]
pub struct Boundary {
    /// Its id.
    pub id: String,
    /// `medium`, `direction`, `control`, `fidelity`.
    pub axes: [String; 4],
    /// Its standard.
    pub standard: String,
    /// Its discriminator.
    pub discriminator: Vec<String>,
    /// What it does not carry.
    pub loss: Vec<String>,
    /// Its `encode` rows: a part and where it goes, in order (the order of the wire, K14).
    pub encode: Vec<(String, Vec<String>)>,
    /// Its marks: a slot and what it begins with.
    pub marks: Vec<(String, String)>,
    /// Its `match` rows.
    pub matches: Vec<MatchRow>,
    /// Its `project` rows.
    pub projects: Vec<ProjectRow>,
}

/// A concept of the catalog's glossary.
#[derive(Debug, Clone)]
pub struct Concept {
    /// `TABLE`.
    pub name: String,
    /// What it is.
    pub definition: String,
}

/// The contract, typed.
#[derive(Debug, Clone)]
pub struct Contract {
    /// The standards.
    pub standards: Vec<Standard>,
    /// The boundaries, in the order of the document.
    pub boundaries: Vec<Boundary>,
    /// The concepts of the catalog's glossary, by name.
    pub concepts: Vec<Concept>,
    /// The words of the glossary that have values, with them in order (`kind` → usage, conflict, …).
    pub values: Vec<(String, Vec<String>)>,
    /// The definition of each word of the glossary.
    pub definitions: Vec<(String, String)>,
    /// The vectors, in the order of the document.
    pub vectors: Vec<Vector>,
}

/// A `[vector.<id>]`: what a boundary gives (encode) or rebuilds (decode) for a condition with these parameters.
#[derive(Debug, Clone)]
pub struct Vector {
    /// Its id.
    pub id: String,
    /// The boundary.
    pub boundary: String,
    /// The condition.
    pub condition: String,
    /// The codecs it holds for (`encode`, `decode`).
    pub codec: Vec<String>,
    /// The condition's parameters, in the order of the row.
    pub params: Vec<(String, String)>,
    /// The value of each slot.
    pub slot: Vec<(String, String)>,
}

impl Contract {
    /// The standard of this id.
    #[must_use]
    pub fn standard(&self, id: &str) -> Option<&Standard> {
        self.standards.iter().find(|s| s.id == id)
    }
}

struct Reader {
    problems: Vec<String>,
}

impl Reader {
    fn text<'a>(&mut self, t: &'a Table, key: &str, at: &str) -> &'a str {
        if let Some(s) = t.get(key).and_then(Node::as_str) {
            s
        } else {
            self.problems.push(format!("{at}: «{key}» tiene que ser un texto"));
            ""
        }
    }
    fn texts(&mut self, t: &Table, key: &str, at: &str) -> Vec<String> {
        match t.get(key) {
            None => Vec::new(),
            Some(Node::Str(s)) => vec![s.clone()],
            Some(Node::Array(a)) => a.iter().filter_map(Node::as_str).map(str::to_owned).collect(),
            Some(_) => {
                self.problems
                    .push(format!("{at}: «{key}» tiene que ser un texto o una lista de textos"));
                Vec::new()
            }
        }
    }
    fn lit(&mut self, n: &Node, at: &str) -> Lit {
        match n {
            Node::Str(s) => Lit::Text(s.clone()),
            Node::Int(i) => Lit::Integer(*i),
            _ => {
                self.problems.push(format!("{at}: un valor es un texto o un entero"));
                Lit::Text(String::new())
            }
        }
    }
    fn pred(&mut self, row: &Table, at: &str) -> Pred {
        if let Some(values) = row.get("is").and_then(Node::as_array) {
            Pred::Is(values.iter().map(|v| self.lit(v, at)).collect())
        } else if let Some(mark) = row.get("mark").and_then(Node::as_str) {
            Pred::Mark(mark.to_owned())
        } else if let Some(present) = row.get("present").and_then(Node::as_bool) {
            Pred::Present(present)
        } else if row.get("otherwise").and_then(Node::as_bool) == Some(true) {
            Pred::Otherwise
        } else {
            self.problems.push(format!("{at}: una fila sin predicado"));
            Pred::Otherwise
        }
    }
    fn rows<'a>(&mut self, t: &'a Table, key: &str, at: &str) -> Vec<&'a Table> {
        match t.get(key) {
            None => Vec::new(),
            Some(Node::Array(rows)) => rows.iter().filter_map(Node::as_table).collect(),
            Some(_) => {
                self.problems.push(format!("{at}.{key}: tienen que ser filas [[…]]"));
                Vec::new()
            }
        }
    }

    fn boundary(&mut self, id: &str, b: &Table) -> Boundary {
        let at = format!("boundary.{id}");
        let axes = ["medium", "direction", "control", "fidelity"].map(|k| self.text(b, k, &at).to_owned());
        let encode = b
            .get("encode")
            .and_then(Node::as_table)
            .map(|t| {
                t.iter()
                    .map(|(part, to)| {
                        let to = match to {
                            Node::Str(s) => vec![s.clone()],
                            Node::Array(a) => a.iter().filter_map(Node::as_str).map(str::to_owned).collect(),
                            _ => Vec::new(),
                        };
                        (part.clone(), to)
                    })
                    .collect()
            })
            .unwrap_or_default();
        let marks = b
            .get("mark")
            .and_then(Node::as_table)
            .map(|t| {
                t.iter()
                    .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned())))
                    .collect()
            })
            .unwrap_or_default();
        let mut matches = Vec::new();
        for (i, row) in self.rows(b, "match", &at).into_iter().enumerate() {
            let wr = format!("{at}.match[{i}]");
            let pred = self.pred(row, &wr);
            let target = match (
                row.get("condition").and_then(Node::as_str),
                row.get("gap").and_then(Node::as_str),
            ) {
                (Some(c), None) => Target::Condition(c.to_owned()),
                (None, Some(g)) => Target::Gap(g.to_owned()),
                _ => {
                    self.problems
                        .push(format!("{wr}: una fila lleva a una condición o a un hueco"));
                    Target::Gap(String::new())
                }
            };
            let slot = row.get("slot").and_then(Node::as_str).map(str::to_owned);
            let text = |k: &str| row.get(k).and_then(Node::as_str).map(str::to_owned);
            let params = row
                .get("params")
                .and_then(Node::as_array)
                .map(|a| a.iter().filter_map(Node::as_str).map(str::to_owned).collect())
                .unwrap_or_default();
            matches.push(MatchRow {
                slot,
                pred,
                on: text("on"),
                pattern: text("pattern"),
                params,
                example: text("example"),
                target,
            });
        }
        let mut projects = Vec::new();
        for (i, row) in self.rows(b, "project", &at).into_iter().enumerate() {
            let wr = format!("{at}.project[{i}]");
            let pred = self.pred(row, &wr);
            let given: Vec<(&String, &Node)> = row
                .iter()
                .filter(|(k, _)| !["part", "is", "otherwise"].contains(&k.as_str()))
                .collect();
            let [(slot, value)] = given.as_slice() else {
                self.problems.push(format!("{wr}: una fila da exactamente una ranura"));
                continue;
            };
            let value = self.lit(value, &wr);
            let part = row.get("part").and_then(Node::as_str).map(str::to_owned);
            projects.push(ProjectRow {
                slot: (*slot).clone(),
                part,
                pred,
                value,
            });
        }
        Boundary {
            id: id.to_owned(),
            axes,
            standard: self.text(b, "standard", &at).to_owned(),
            discriminator: self.texts(b, "discriminator", &at),
            loss: self.texts(b, "loss", &at),
            encode,
            marks,
            matches,
            projects,
        }
    }
}

/// The `[vector.<id>]` rows, in the order of the document.
fn vectors(doc: &Table) -> Vec<Vector> {
    let empty = Table::new();
    let pairs = |n: Option<&Node>| -> Vec<(String, String)> {
        n.and_then(Node::as_table)
            .map(|t| {
                t.iter()
                    .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned())))
                    .collect()
            })
            .unwrap_or_default()
    };
    doc.get("vector")
        .and_then(Node::as_table)
        .unwrap_or(&empty)
        .iter()
        .filter_map(|(id, v)| {
            let v = v.as_table()?;
            Some(Vector {
                id: id.clone(),
                boundary: v.get("boundary")?.as_str()?.to_owned(),
                condition: v.get("condition")?.as_str()?.to_owned(),
                codec: v
                    .get("codec")?
                    .as_array()?
                    .iter()
                    .filter_map(Node::as_str)
                    .map(str::to_owned)
                    .collect(),
                params: pairs(v.get("params")),
                slot: pairs(v.get("slot")),
            })
        })
        .collect()
}

/// Reads the contract.
///
/// # Errors
/// Every problem found: a file that is not TOML, or a row that is not of its table's shape. The contract's rules
/// (K1–K15) are the validator's.
pub fn read(transport: &str, concepts: &str, glossary: &str) -> Result<Contract, Vec<String>> {
    let parse = |name: &str, text: &str| toml_ord::parse(text).map_err(|e| vec![format!("{name}: {e}")]);
    let (doc, concept_doc, glossary_doc) = (
        parse("transport.toml", transport)?,
        parse("concepts.toml", concepts)?,
        parse("glossary.toml", glossary)?,
    );
    let mut reader = Reader { problems: Vec::new() };
    let empty = Table::new();
    let standards = doc
        .get("standard")
        .and_then(Node::as_table)
        .unwrap_or(&empty)
        .iter()
        .map(|(id, s)| {
            let slots = s
                .get("slot")
                .and_then(Node::as_table)
                .unwrap_or(&empty)
                .iter()
                .map(|(name, row)| Slot {
                    name: name.clone(),
                    shape: row.get("shape").and_then(Node::as_str).unwrap_or_default().to_owned(),
                    budget: row.get("budget").and_then(Node::as_integer),
                })
                .collect();
            Standard {
                id: id.clone(),
                media: s.get("media").and_then(Node::as_str).map(str::to_owned),
                slots,
            }
        })
        .collect();
    let boundaries = doc
        .get("boundary")
        .and_then(Node::as_table)
        .unwrap_or(&empty)
        .iter()
        .filter_map(|(id, node)| node.as_table().map(|bt| (id, bt)))
        .map(|(id, bt)| reader.boundary(id, bt))
        .collect();
    let mut concepts: Vec<Concept> = concept_doc
        .get("concept")
        .and_then(Node::as_table)
        .unwrap_or(&empty)
        .iter()
        .map(|(name, row)| Concept {
            name: name.clone(),
            definition: row
                .get("definition")
                .and_then(Node::as_str)
                .unwrap_or_default()
                .to_owned(),
        })
        .collect();
    concepts.sort_by(|a, b| a.name.cmp(&b.name));
    let values = glossary_doc
        .get("word")
        .and_then(Node::as_table)
        .unwrap_or(&empty)
        .iter()
        .filter_map(|(w, row)| {
            let v = row.get("values")?.as_table()?;
            Some((w.clone(), v.iter().map(|(k, _)| k.clone()).collect()))
        })
        .collect();
    let vectors = vectors(&doc);
    let definitions = glossary_doc
        .get("word")
        .and_then(Node::as_table)
        .unwrap_or(&empty)
        .iter()
        .filter_map(|(w, row)| Some((w.clone(), row.get("definition")?.as_str()?.to_owned())))
        .collect();
    if reader.problems.is_empty() {
        Ok(Contract {
            standards,
            boundaries,
            concepts,
            values,
            definitions,
            vectors,
        })
    } else {
        Err(reader.problems)
    }
}
