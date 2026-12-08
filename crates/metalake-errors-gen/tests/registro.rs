//! The catalog against its registry (`registry.json`): names are permanent, never renamed or reused; a name keeps
//! its SQLSTATE; a frozen signature (its parameters and their types) does not change. Changing any of it means
//! changing the registry in the same pull request, where review sees it.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use metalake_errors_gen::model::{self, Catalog, Param};
use serde_json::Value;

fn crate_file(name: &str) -> String {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../metalake-errors")
        .join(name);
    std::fs::read_to_string(&p).unwrap_or_else(|e| panic!("{}: {e}", p.display()))
}

fn catalog() -> Catalog {
    model::read(&crate_file("conditions.toml"), &crate_file("vocabulary.toml"))
        .unwrap_or_else(|p| panic!("{}", p.join("\n")))
}

fn registry() -> BTreeMap<String, Value> {
    let r: Value = serde_json::from_str(&crate_file("registry.json")).expect("registry.json is JSON");
    r["nombres"]
        .as_object()
        .expect("nombres")
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

fn signature(ps: &[Param]) -> BTreeMap<String, String> {
    ps.iter()
        .map(|p| {
            (
                p.name.clone(),
                format!("{}{}", p.ty.name, if p.optional { "" } else { "!" }),
            )
        })
        .collect()
}

/// Every name the catalog defines, with its SQLSTATE and its signature (`None` for an internal condition's own name,
/// which has no parameters of its own: its subconditions carry them).
fn names(cat: &Catalog) -> BTreeMap<String, (String, Option<BTreeMap<String, String>>)> {
    let mut out = BTreeMap::new();
    for c in &cat.conditions {
        let internal = c.class == model::Class::Internal;
        out.insert(
            c.name.clone(),
            (c.sqlstate.clone(), (!internal).then(|| signature(&c.params))),
        );
        for s in &c.subs {
            out.insert(
                format!("{}.{}", c.name, s.name),
                (c.sqlstate.clone(), internal.then(|| signature(&s.params))),
            );
        }
    }
    out
}

fn estado(v: &Value) -> &str {
    v["estado"].as_str().unwrap_or("")
}

#[test]
fn the_active_names_are_the_catalog_s() {
    let cat = catalog();
    let reg = registry();
    let defined: BTreeSet<String> = names(&cat).into_keys().collect();
    let active: BTreeSet<String> = reg
        .iter()
        .filter(|(_, v)| estado(v) == "activo")
        .map(|(k, _)| k.clone())
        .collect();
    let missing: Vec<_> = defined.difference(&active).collect();
    let gone: Vec<_> = active.difference(&defined).collect();
    assert!(
        missing.is_empty(),
        "names in conditions.toml and not in the registry: {missing:?}"
    );
    assert!(
        gone.is_empty(),
        "active names of the registry gone from conditions.toml (retire or alias them): {gone:?}"
    );
}

#[test]
fn obsolete_names_are_aliases_of_active_ones() {
    let cat = catalog();
    let reg = registry();
    let obsolete: BTreeMap<String, String> = reg
        .iter()
        .filter(|(_, v)| estado(v) == "obsoleto")
        .map(|(k, v)| (k.clone(), v["reemplazado_por"].as_str().unwrap_or("").to_owned()))
        .collect();
    let aliases: BTreeMap<String, String> = cat.aliases.iter().cloned().collect();
    assert_eq!(
        aliases, obsolete,
        "the aliases of conditions.toml are the registry's obsolete names"
    );
    for (old, new) in &obsolete {
        assert_eq!(
            reg.get(new).map(estado),
            Some("activo"),
            "{old} → {new}, which is not active"
        );
    }
}

#[test]
fn a_name_keeps_its_sqlstate_and_a_frozen_signature() {
    let cat = catalog();
    let reg = registry();
    let mut problems = Vec::new();
    for (name, (sqlstate, sig)) in names(&cat) {
        let Some(r) = reg.get(&name) else { continue };
        if r["sqlstate"].as_str() != Some(sqlstate.as_str()) {
            problems.push(format!(
                "{name}: SQLSTATE {sqlstate}, the registry says {}",
                r["sqlstate"]
            ));
        }
        let provisional = r["firma_provisional"].as_bool().unwrap_or(false);
        if let (Some(sig), Some(frozen), false) = (sig, r["firma"].as_object(), provisional) {
            let frozen: BTreeMap<String, String> = frozen
                .iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_owned()))
                .collect();
            if sig != frozen {
                problems.push(format!("{name}: parameters {sig:?}, the registry froze {frozen:?}"));
            }
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}
