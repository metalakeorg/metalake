//! The TypeScript emitter: `conditions.ts`, the console's discriminated union of the catalog (G9). Each condition is
//! a type whose `condition` is its name or `NAME.REASON` and whose `params` are what the wire carries: strings, the
//! optional ones optional. The decoder that reads a problem into these types is written by hand (`problem.ts`): CT1.
//!
//! Two rules make it mechanical: an `internal` condition is only raised through its subconditions, so its bare name is
//! not a variant; and when a subcondition brings parameters of its own, the condition is a union with one variant per
//! reason, each with its own `params`. The text comes out in its final form (D7); biome does not format it.

use std::fmt::Write as _;

use crate::model::{Catalog, Class, Cond, Param};

use crate::transport::read::Contract;

/// The enumerations of a condition the console names, as types, with the glossary's word.
const ENUMS: [(&str, &str); 3] = [("kind", "Kind"), ("retry", "Retry"), ("class", "Class")];

fn params(ps: &[&Param]) -> String {
    if ps.is_empty() {
        return "Record<string, never>".to_owned();
    }
    let fields: Vec<String> = ps
        .iter()
        .map(|p| format!("{}{}: string", p.name, if p.optional { "?" } else { "" }))
        .collect();
    format!("{{ {} }}", fields.join("; "))
}

/// The variants of a condition: its bare name (unless it is internal), then `NAME.REASON` for each subcondition, with
/// the parameters each brings.
fn variants(c: &Cond) -> Vec<(String, Vec<&Param>)> {
    let own: Vec<&Param> = c.params.iter().collect();
    let bare = (c.class != Class::Internal).then(|| (c.name.clone(), own.clone()));
    bare.into_iter()
        .chain(c.subs.iter().map(|s| {
            (
                format!("{}.{}", c.name, s.name),
                own.iter().copied().chain(&s.params).collect(),
            )
        }))
        .collect()
}

fn condition(c: &Cond) -> String {
    let mut o = format!("/** `{}`: {} */\n", c.name, c.message);
    let variants = variants(c);
    let last = variants.len().saturating_sub(1);
    if c.subs.iter().any(|s| !s.params.is_empty()) {
        let _ = writeln!(o, "export type {} =", c.camel);
        for (i, (name, ps)) in variants.iter().enumerate() {
            let end = if i == last { ";" } else { "" };
            let _ = writeln!(o, "  | {{ condition: '{name}'; params: {} }}{end}", params(ps));
        }
    } else {
        let _ = writeln!(o, "export interface {} {{", c.camel);
        if let [(name, _)] = variants.as_slice() {
            let _ = writeln!(o, "  condition: '{name}';");
        } else {
            o.push_str("  condition:\n");
            for (i, (name, _)) in variants.iter().enumerate() {
                let end = if i == last { ";" } else { "" };
                let _ = writeln!(o, "    | '{name}'{end}");
            }
        }
        let own: Vec<&Param> = c.params.iter().collect();
        let _ = writeln!(o, "  params: {};\n}}", params(&own));
    }
    o
}

/// The glossary's definition as a doc comment: its first letter in capitals and a final period.
fn sentence(definition: &str) -> String {
    let mut c = definition.chars();
    let mut out = c
        .next()
        .map(|f| f.to_uppercase().collect::<String>() + c.as_str())
        .unwrap_or_default();
    if !out.ends_with('.') {
        out.push('.');
    }
    out
}

/// `conditions.ts` for the conditions of the catalog, by name; with `only`, those of these names alone (the
/// exemplars).
///
/// # Errors
/// When the contract has no `consola` boundary, or the glossary no values for `kind`, `retry` or `class`.
pub fn file(contract: &Contract, catalog: &Catalog, only: Option<&[&str]>) -> Result<String, Vec<String>> {
    let Some(b) = contract.boundaries.iter().find(|b| b.id == "consola") else {
        return Err(vec!["transport.toml no tiene la frontera consola".to_owned()]);
    };
    let [medium, direction, control, fidelity] = &b.axes;
    let mut o =
        String::from("// Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.\n");
    let _ = writeln!(
        o,
        "// Boundary: consola (medium {medium}, direction {direction}, control {control}, fidelity {fidelity})."
    );
    let _ = writeln!(
        o,
        "// Standard: {}. Discriminator: {}.\n",
        b.standard,
        b.discriminator.join(", then ")
    );
    for (word, ty) in ENUMS {
        let values = contract.values.iter().find(|(w, _)| w == word).map(|(_, v)| v);
        let definition = contract.definitions.iter().find(|(w, _)| w == word).map(|(_, d)| d);
        let (Some(values), Some(definition)) = (values, definition) else {
            return Err(vec![format!("glossary.toml: «{word}» sin values o sin definition")]);
        };
        let union: Vec<String> = values.iter().map(|v| format!("'{v}'")).collect();
        let _ = writeln!(
            o,
            "/** {} */\nexport type {ty} = {};\n",
            sentence(definition),
            union.join(" | ")
        );
    }
    let mut conds: Vec<&Cond> = catalog
        .conditions
        .iter()
        .filter(|c| only.is_none_or(|o| o.contains(&c.name.as_str())))
        .collect();
    conds.sort_by(|a, b| a.name.cmp(&b.name));
    for c in &conds {
        o.push_str(&condition(c));
        o.push('\n');
    }
    o.push_str("/** Any condition of the catalog, discriminated by `condition`. */\nexport type Condition =\n");
    let last = conds.len().saturating_sub(1);
    for (i, c) in conds.iter().enumerate() {
        let end = if i == last { ";" } else { "" };
        let _ = writeln!(o, "  | {}{end}", c.camel);
    }
    o.push_str("\n/** The name of every condition (without its reason), to check a problem at run time. */\n");
    o.push_str("export const CONDITIONS: ReadonlySet<string> = new Set([\n");
    for c in &conds {
        let _ = writeln!(o, "  '{}',", c.name);
    }
    o.push_str("]);\n");
    Ok(o)
}
