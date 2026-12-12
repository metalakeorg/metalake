//! The Rust emitter: from the contract, the data the hand-written codecs read (CT1). One file per boundary whose
//! codec is Rust (every medium but `language`, and not the library form, which has no codec), plus `Concept` and the
//! vocabulary of the wire. Each item comes from a field; the text around it is this emitter's (G8).
//!
//! The text comes out unformatted: `rustfmt` lays it out (in the snapshot test; `build.rs` compiles it as it comes).

use std::fmt::Write as _;

use crate::transport::read::{Boundary, Contract, Lit, Pred, Standard, Target};

/// The parts with closed values, whose words travel on the wire (CT8, K13), and the catalog's type of each.
const ENUMS: [(&str, &str); 3] = [("kind", "Kind"), ("retry", "Retry"), ("class", "Class")];

/// The slot that is the answer's HTTP status: it is not a member of what a boundary writes in its body.
const HTTP_STATUS: &str = "status-http";

/// The first line of every generated file.
fn generated(comment: &str, inputs: &str) -> String {
    format!("{comment} Generated from {inputs} by metalake-errors-gen: do not edit.\n")
}

/// `ENGINE_TYPE` → `EngineType`; `sqlstate` → `Sqlstate`.
fn camel(name: &str) -> String {
    name.split(['_', '-'])
        .map(|w| {
            let mut c = w.chars();
            c.next()
                .map(|f| f.to_ascii_uppercase().to_string() + &c.as_str().to_ascii_lowercase())
                .unwrap_or_default()
        })
        .collect()
}

fn lit(l: &Lit) -> String {
    match l {
        Lit::Text(s) => format!("Value::Text({s:?})"),
        Lit::Integer(i) => format!("Value::Integer({i})"),
    }
}

fn when(p: &Pred) -> String {
    match p {
        Pred::Is(values) => format!("When::Is(&[{}])", values.iter().map(lit).collect::<Vec<_>>().join(", ")),
        Pred::Mark(m) => format!("When::Mark({m:?})"),
        Pred::Present(b) => format!("When::Present({b})"),
        Pred::Otherwise => "When::Otherwise".to_owned(),
    }
}

fn some(s: Option<&String>) -> String {
    s.map_or_else(|| "None".to_owned(), |s| format!("Some({s:?})"))
}

/// The json slot a target is a member of (K14): none when the target is a slot itself (`DataflowError.error` is one).
fn container<'a>(std: &Standard, target: &'a str) -> Option<&'a str> {
    if std.slots.iter().any(|s| s.name == target) {
        return None;
    }
    let (head, _) = target.split_once('.')?;
    std.slots
        .iter()
        .any(|s| s.name == head && s.shape == "json")
        .then_some(head)
}

/// The members a boundary writes in its body, in the order of its `encode` rows, with the parts each carries: when
/// some part goes to a member of a json slot (K14). None otherwise.
fn members(std: &Standard, b: &Boundary) -> Option<Vec<(String, Vec<String>)>> {
    if !b
        .encode
        .iter()
        .flat_map(|(_, to)| to)
        .any(|t| container(std, t).is_some())
    {
        return None;
    }
    let mut out: Vec<(String, Vec<String>)> = Vec::new();
    for (part, to) in &b.encode {
        for t in to.iter().filter(|t| *t != HTTP_STATUS) {
            let member = match container(std, t) {
                Some(head) => t[head.len() + 1..].to_owned(),
                None => t.clone(),
            };
            match out.iter_mut().find(|(m, _)| *m == member) {
                Some((_, parts)) => parts.push(part.clone()),
                None => out.push((member, vec![part.clone()])),
            }
        }
    }
    Some(out)
}

/// The `use` of a boundary's file: what its tables name of the rows' grammar.
fn uses(b: &Boundary) -> Option<String> {
    let mut uses: Vec<&str> = Vec::new();
    if !b.matches.is_empty() {
        uses.extend(["Match", "Target"]);
    }
    if b.matches.iter().any(|m| m.pattern.is_some() && m.example.is_some()) {
        uses.push("Example");
    }
    if !b.projects.is_empty() {
        uses.push("Project");
    }
    let mut preds = b
        .matches
        .iter()
        .map(|m| &m.pred)
        .chain(b.projects.iter().map(|p| &p.pred))
        .peekable();
    if preds.peek().is_some() {
        uses.push("When");
    }
    if preds.any(|p| matches!(p, Pred::Is(_))) {
        uses.push("Value");
    }
    uses.sort_unstable();
    (!uses.is_empty()).then(|| {
        format!(
            "use crate::codec::predicado::{{{}}};
",
            uses.join(", ")
        )
    })
}

/// `MARK` (or `MARK_<SLOT>` when there are several), `MEDIA` and `BUDGET`.
fn constants(std: &Standard, b: &Boundary, items: &mut Vec<String>) {
    let id = &b.id;
    for (slot, mark) in &b.marks {
        let name = if b.marks.len() == 1 {
            "MARK".to_owned()
        } else {
            format!("MARK_{}", camel(slot).to_uppercase())
        };
        items.push(format!(
            "/// `[boundary.{id}.mark]`: what `{slot}` begins with.
pub const {name}: &str = {mark:?};
"
        ));
    }
    if let Some(media) = &std.media {
        items.push(format!(
            "/// `[standard.{}]`: its media type.
pub const MEDIA: &str = {media:?};
",
            std.id
        ));
    }
    if let Some(slot) = std.slots.iter().find(|s| s.budget.is_some()) {
        items.push(format!(
            "/// The `budget` of `{}`, in bytes: beyond it, the codec leaves parts out whole (R6).
pub const BUDGET: usize = {};
",
            slot.name,
            slot.budget.unwrap_or_default()
        ));
    }
}

/// `Member` and `MEMBERS`.
fn member_table(std: &Standard, b: &Boundary, members: &[(String, Vec<String>)], items: &mut Vec<String>) {
    let mut e = format!(
        "/// A member of what the boundary writes: a slot of `{}`, or a member of one of its json slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Member {{
",
        std.id
    );
    for (m, parts) in members {
        let parts: Vec<String> = parts.iter().map(|p| format!("`{p}`")).collect();
        let _ = writeln!(
            e,
            "/// `{m}`: {}.
{},",
            parts.join(", "),
            camel(m)
        );
    }
    e.push_str(
        "}
",
    );
    items.push(e);
    let list: Vec<String> = members.iter().map(|(m, _)| format!("Member::{}", camel(m))).collect();
    items.push(format!(
        "/// `[boundary.{}.encode]`: the members, in the order of its rows.
pub const MEMBERS: [Member; {}] = [{}];
",
        b.id,
        list.len(),
        list.join(", ")
    ));
}

/// `MATCH`: the `match` rows.
fn match_table(b: &Boundary) -> String {
    let rows: Vec<String> = b
        .matches
        .iter()
        .map(|m| {
            let target = match &m.target {
                Target::Condition(c) => format!("Target::Condition({c:?})"),
                Target::Gap(g) => format!("Target::Gap({g:?})"),
            };
            let params: Vec<String> = m.params.iter().map(|p| format!("{p:?}")).collect();
            format!(
                "Match {{ slot: {}, when: {}, on: {}, pattern: {}, params: &[{}], target: {target} }}",
                some(m.slot.as_ref()),
                when(&m.pred),
                some(m.on.as_ref()),
                some(m.pattern.as_ref()),
                params.join(", ")
            )
        })
        .collect();
    format!(
        "/// `[[boundary.{}.match]]`, in order: the first that holds wins.
pub static MATCH: [Match; {}] = [{}];
",
        b.id,
        rows.len(),
        rows.join(", ")
    )
}

/// `PROJECT`: the `project` rows, typed by the shape of the slot they give.
fn project_table(std: &Standard, b: &Boundary) -> Option<String> {
    let first = b.projects.first()?;
    let integer = std.slots.iter().any(|s| s.name == first.slot && s.shape == "integer");
    let rows: Vec<String> = b
        .projects
        .iter()
        .map(|p| {
            let value = match &p.value {
                Lit::Text(s) => format!("{s:?}"),
                Lit::Integer(i) => i.to_string(),
            };
            format!(
                "Project {{ slot: {:?}, part: {}, when: {}, value: {value} }}",
                p.slot,
                some(p.part.as_ref()),
                when(&p.pred)
            )
        })
        .collect();
    Some(format!(
        "/// `[[boundary.{}.project]]`: for each slot, the first row that holds gives its value.
pub const PROJECT: [Project<{}>; {}] = [{}];
",
        b.id,
        if integer { "i64" } else { "&str" },
        rows.len(),
        rows.join(", ")
    ))
}

/// `LOSS`.
fn loss_table(b: &Boundary) -> String {
    let parts: Vec<String> = b.loss.iter().map(|p| format!("{p:?}")).collect();
    format!(
        "/// `[boundary.{}] loss`: the parts the boundary does not carry.
pub const LOSS: [&str; {}] = [{}];
",
        b.id,
        parts.len(),
        parts.join(", ")
    )
}

/// `EXAMPLES`: per row with a pattern, its example and the values its groups give, as the generator's own reading of
/// the pattern finds them. A test puts each through the codec's reader: the two must agree.
fn example_table(b: &Boundary) -> Option<String> {
    let rows: Vec<String> = b
        .matches
        .iter()
        .enumerate()
        .filter_map(|(i, m)| {
            let (pattern, example) = (m.pattern.as_ref()?, m.example.as_ref()?);
            let slot = match &m.pred {
                Pred::Is(values) => match values.first()? {
                    Lit::Text(t) => t.clone(),
                    Lit::Integer(n) => n.to_string(),
                },
                _ => String::new(),
            };
            let caps = regex::Regex::new(pattern).ok()?.captures(example)?;
            let params: Vec<String> = m
                .params
                .iter()
                .enumerate()
                .filter_map(|(k, p)| caps.get(k + 1).map(|v| format!("({p:?}, {:?})", v.as_str())))
                .collect();
            Some(format!(
                "Example {{ row: {i}, slot: {slot:?}, text: {example:?}, params: &[{}] }}",
                params.join(", ")
            ))
        })
        .collect();
    (!rows.is_empty()).then(|| {
        format!(
            "/// The examples of the rows with a pattern, and what their groups give.
pub static EXAMPLES: [Example; {}] = [{}];
",
            rows.len(),
            rows.join(", ")
        )
    })
}

/// The file of one boundary, or none when the contract gives it no table.
fn boundary(c: &Contract, b: &Boundary) -> Option<String> {
    let std = c.standard(&b.standard)?;
    let mut items: Vec<String> = Vec::new();
    constants(std, b, &mut items);
    if let Some(members) = members(std, b) {
        member_table(std, b, &members, &mut items);
    }
    if !b.matches.is_empty() {
        items.push(match_table(b));
    }
    items.extend(example_table(b));
    items.extend(project_table(std, b));
    if !b.loss.is_empty() {
        items.push(loss_table(b));
    }
    if items.is_empty() {
        return None;
    }
    let id = &b.id;
    let [medium, direction, control, fidelity] = &b.axes;
    let mut o = generated("//", "conditions.toml and transport.toml");
    let _ = writeln!(
        o,
        "// Boundary: {id} (medium {medium}, direction {direction}, control {control}, fidelity {fidelity})."
    );
    let _ = writeln!(
        o,
        "// Standard: {}. Discriminator: {}.
",
        b.standard,
        b.discriminator.join(", then ")
    );
    let _ = writeln!(
        o,
        "// What `transport.toml` says of the boundary `{id}`, as data.
"
    );
    if let Some(uses) = uses(b) {
        let _ = writeln!(o, "{uses}");
    }
    o.push_str(&items.join(
        "
",
    ));
    Some(o)
}

/// A definition as a doc comment: its first letter in capitals, a final period, and every identifier with `_` in
/// backticks (CT19), so that the generated documentation passes clippy.
fn doc(definition: &str) -> String {
    let mut out = String::new();
    let chars: Vec<char> = definition.chars().collect();
    let word = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let mut i = 0;
    while i < chars.len() {
        let before = if i == 0 { None } else { Some(chars[i - 1]) };
        let starts =
            chars[i].is_ascii_alphabetic() && !before.is_some_and(|b| b.is_alphanumeric() || b == '_' || b == '`');
        if starts {
            let mut j = i;
            while j < chars.len() && word(chars[j]) {
                j += 1;
            }
            let run: String = chars[i..j].iter().collect();
            let ellipsis = chars.get(j) == Some(&'…');
            let after = chars.get(j + usize::from(ellipsis)).copied();
            if run.contains('_') && after != Some('`') {
                out.push('`');
                out.push_str(&run);
                if ellipsis {
                    out.push('…');
                }
                out.push('`');
                i = j + usize::from(ellipsis);
                continue;
            }
            out.push_str(&run);
            i = j;
            continue;
        }
        out.push(chars[i]);
        i += 1;
    }
    let mut c = out.chars();
    let mut out = c
        .next()
        .map(|f| f.to_uppercase().collect::<String>() + c.as_str())
        .unwrap_or_default();
    if !out.ends_with('.') {
        out.push('.');
    }
    out
}

fn concepts(c: &Contract) -> String {
    let mut o = generated("//", "concepts.toml");
    o.push_str("// Boundary: all.\n\n// The concepts of `concepts.toml`: what an object frame can name.\n\n");
    o.push_str("/// A concept of the catalog's glossary.\n#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]\n#[non_exhaustive]\npub enum Concept {\n");
    for k in &c.concepts {
        let _ = writeln!(o, "/// `{}`: {}\n{},", k.name, doc(&k.definition), camel(&k.name));
    }
    o.push_str("}\n\nimpl Concept {\n/// Every concept, by name.\n");
    let all: Vec<String> = c.concepts.iter().map(|k| format!("Self::{}", camel(&k.name))).collect();
    let _ = writeln!(o, "pub const ALL: [Concept; {}] = [{}];\n", all.len(), all.join(", "));
    o.push_str("/// Its name in the glossary.\n#[must_use]\npub fn name(self) -> &'static str {\nmatch self {\n");
    for k in &c.concepts {
        let _ = writeln!(o, "Self::{} => {:?},", camel(&k.name), k.name);
    }
    o.push_str("}\n}\n\n/// The concept of this name.\n#[must_use]\npub fn parse(name: &str) -> Option<Self> {\nSelf::ALL.into_iter().find(|c| c.name() == name)\n}\n}\n");
    o
}

fn vocabulary(c: &Contract) -> String {
    let mut o = generated("//", "glossary.toml");
    o.push_str("// Boundary: all.\n\n// The `values` of `glossary.toml`: the words of the catalog's enumerations on the wire.\n\n");
    let mut types: Vec<&str> = ENUMS.iter().map(|(_, t)| *t).collect();
    types.sort_unstable();
    let _ = writeln!(o, "use metalake_errors::{{{}}};", types.join(", "));
    for (word, ty) in ENUMS {
        let values = c
            .values
            .iter()
            .find(|(w, _)| w == word)
            .map(|(_, v)| v.as_slice())
            .unwrap_or_default();
        let _ = write!(
            o,
            "\n/// The word of a {word}.\n#[must_use]\npub fn {word}({word}: {ty}) -> &'static str {{\nmatch {word} {{\n"
        );
        for v in values {
            let _ = writeln!(o, "{ty}::{} => {v:?},", camel(v));
        }
        o.push_str("}\n}\n");
    }
    o
}

/// The file name of a boundary's module: its id, as a Rust identifier.
#[must_use]
pub fn module(boundary: &str) -> String {
    boundary.replace('-', "_")
}

/// Every Rust file the contract gives: `(file name, text)`, `Concept` and the vocabulary first, then one per
/// boundary, in the order of the document. With `only`, the boundaries of those ids alone (the exemplars).
#[must_use]
pub fn files(c: &Contract, only: Option<&[&str]>) -> Vec<(String, String)> {
    let mut out = vec![
        ("concept.rs".to_owned(), concepts(c)),
        ("vocabulario.rs".to_owned(), vocabulary(c)),
    ];
    for b in &c.boundaries {
        if b.axes[0] == "language" || b.axes[0] == "library" || only.is_some_and(|o| !o.contains(&b.id.as_str())) {
            continue;
        }
        if let Some(text) = boundary(c, b) {
            out.push((format!("{}.rs", module(&b.id)), text));
        }
    }
    out
}
