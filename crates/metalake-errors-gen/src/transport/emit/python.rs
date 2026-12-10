//! The Python emitter: `_conditions.py`, one class per condition of the catalog (G9). Each class extends the class
//! of its kind, which `[[boundary.python.project]]` gives (G1); its contract is its class attributes. The bases, the
//! report as an exception and `lookup` are written by hand (`_base.py`, `errors.py`, the pyo3 codec): CT1.
//!
//! The text comes out in its final form: no formatter runs on it (D7).

use std::collections::BTreeSet;
use std::fmt::Write as _;

use crate::model::{Catalog, Class, Cond};

use crate::transport::read::{Contract, Lit, Pred};

/// The class every condition's class is, whatever its kind: what `CONDITIONS` holds.
const ROOT: &str = "MetaLakeError";

/// What a retry means, in the class's documentation.
fn retry_words(retry: &str) -> &'static str {
    match retry {
        "call" => "retry the call",
        "transaction" => "retry the transaction",
        _ => "never retried",
    }
}

fn class_word(class: Class) -> &'static str {
    match class {
        Class::Condition => "condition",
        Class::Internal => "internal",
        Class::Boundary => "boundary",
    }
}

/// The base class of each kind: the `project` rows of the python boundary that give `clase` by `condition.kind`.
fn bases(contract: &Contract) -> Vec<(String, String)> {
    let Some(b) = contract.boundaries.iter().find(|b| b.id == "python") else {
        return Vec::new();
    };
    b.projects
        .iter()
        .filter(|p| p.slot == "clase" && p.part.as_deref() == Some("condition.kind"))
        .filter_map(|p| match (&p.pred, &p.value) {
            (Pred::Is(kinds), Lit::Text(base)) => Some(kinds.iter().filter_map(move |k| match k {
                Lit::Text(k) => Some((k.clone(), base.clone())),
                Lit::Integer(_) => None,
            })),
            _ => None,
        })
        .flatten()
        .collect()
}

fn class(c: &Cond, base: &str) -> String {
    let kind = c.kind.to_lowercase();
    let retry = c.retry.to_lowercase();
    let class = class_word(c.class);
    let mut o = format!("class {}({base}):\n", c.camel);
    let _ = writeln!(o, "    \"\"\"{}: {}\n", c.name, c.message);
    let marker = if class == "condition" {
        String::new()
    } else {
        format!(" · {class}")
    };
    let _ = writeln!(
        o,
        "    SQLSTATE {} · {kind} · {} · HTTP {}{marker}.",
        c.sqlstate,
        retry_words(&retry),
        c.http
    );
    if !c.subs.is_empty() {
        let subs: Vec<&str> = c.subs.iter().map(|s| s.name.as_str()).collect();
        let _ = writeln!(o, "    Subconditions: {}.", subs.join(", "));
    }
    o.push_str("    \"\"\"\n\n");
    let _ = writeln!(o, "    name: ClassVar[str] = \"{}\"", c.name);
    let _ = writeln!(o, "    sqlstate: ClassVar[str] = \"{}\"", c.sqlstate);
    let _ = writeln!(o, "    retry: ClassVar[str] = \"{retry}\"");
    let _ = writeln!(o, "    http: ClassVar[int] = {}", c.http);
    let _ = writeln!(o, "    class_: ClassVar[str] = \"{class}\"");
    if !c.rules.is_empty() {
        let rules: Vec<String> = c.rules.iter().map(|r| format!("\"{r}\"")).collect();
        let tuple = if rules.len() == 1 {
            format!("{},", rules[0])
        } else {
            rules.join(", ")
        };
        let _ = writeln!(o, "    rules: ClassVar[tuple[str, ...]] = ({tuple})");
    }
    o
}

/// `_conditions.py` for the conditions of the catalog, by name; with `only`, those of these names alone (the
/// exemplars).
///
/// # Errors
/// The kinds no `project` row of the python boundary gives a base class to.
pub fn file(contract: &Contract, catalog: &Catalog, only: Option<&[&str]>) -> Result<String, Vec<String>> {
    let bases = bases(contract);
    let mut conds: Vec<&Cond> = catalog
        .conditions
        .iter()
        .filter(|c| only.is_none_or(|o| o.contains(&c.name.as_str())))
        .collect();
    conds.sort_by(|a, b| a.name.cmp(&b.name));
    let base_of = |c: &Cond| {
        bases
            .iter()
            .find(|(k, _)| *k == c.kind.to_lowercase())
            .map(|(_, b)| b.as_str())
    };
    let missing: Vec<String> = conds
        .iter()
        .filter(|c| base_of(c).is_none())
        .map(|c| {
            format!(
                "{}: ningún project de python da la clase del kind {}",
                c.name,
                c.kind.to_lowercase()
            )
        })
        .collect();
    if !missing.is_empty() {
        return Err(missing);
    }
    let Some(b) = contract.boundaries.iter().find(|b| b.id == "python") else {
        return Err(vec!["transport.toml no tiene la frontera python".to_owned()]);
    };
    let [medium, direction, control, fidelity] = &b.axes;
    let mut o =
        String::from("# Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.\n");
    let _ = writeln!(
        o,
        "# Boundary: python (medium {medium}, direction {direction}, control {control}, fidelity {fidelity})."
    );
    let _ = writeln!(
        o,
        "# Standard: {}. Discriminator: {}.\n",
        b.standard,
        b.discriminator.join(", then ")
    );
    o.push_str("\"\"\"One class per condition of the catalog, each extending the class of its kind.\"\"\"\n\n");
    o.push_str("from __future__ import annotations\n\nfrom typing import ClassVar\n\n");
    let imports: BTreeSet<&str> = conds.iter().filter_map(|c| base_of(c)).chain([ROOT]).collect();
    let _ = writeln!(
        o,
        "from metalake._base import {}\n\n",
        imports.into_iter().collect::<Vec<_>>().join(", ")
    );
    for c in &conds {
        o.push_str(&class(c, base_of(c).unwrap_or(ROOT)));
        o.push_str("\n\n");
    }
    let _ = writeln!(o, "CONDITIONS: dict[str, type[{ROOT}]] = {{");
    for c in &conds {
        let _ = writeln!(o, "    \"{}\": {},", c.name, c.camel);
    }
    o.push_str("}\n\"\"\"Every condition's class, by name.\"\"\"\n\n__all__ = [\n");
    let mut all: Vec<&str> = conds.iter().map(|c| c.camel.as_str()).chain(["CONDITIONS"]).collect();
    all.sort_unstable();
    for name in all {
        let _ = writeln!(o, "    \"{name}\",");
    }
    o.push_str("]\n");
    Ok(o)
}
