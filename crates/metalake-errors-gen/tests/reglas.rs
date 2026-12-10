//! The catalog's rules against the specification's text: every rule a condition names is a rule the text defines
//! (`**CMT-6.**`), so that a refusal's rule always leads to what the specification requires.

use std::collections::BTreeSet;
use std::path::PathBuf;

use metalake_errors_gen::model;

fn repo(p: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..").join(p);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// The rules the text defines: a bold `LETTERS-N.` at the start of its paragraph.
fn defined() -> BTreeSet<String> {
    let text = repo("spec/metalake-v0.md");
    text.match_indices("**")
        .filter_map(|(i, _)| {
            let rest = &text[i + 2..];
            let end = rest.find(".**")?;
            let rule = &rest[..end];
            let (letters, number) = rule.split_once('-')?;
            (!letters.is_empty()
                && letters.chars().all(|c| c.is_ascii_uppercase())
                && !number.is_empty()
                && number.chars().all(|c| c.is_ascii_digit()))
            .then(|| rule.to_owned())
        })
        .collect()
}

#[test]
fn every_rule_of_the_catalog_is_one_of_the_text() {
    let catalog = model::read(
        &repo("crates/metalake-errors/conditions.toml"),
        &repo("crates/metalake-errors/vocabulary.toml"),
    )
    .unwrap_or_else(|p| panic!("{}", p.join("\n")));
    let defined = defined();
    assert!(defined.len() > 100, "the text's rules are read: {}", defined.len());
    let unknown: Vec<String> = catalog
        .conditions
        .iter()
        .flat_map(|c| {
            c.rules
                .iter()
                .filter(|r| !defined.contains(*r))
                .map(move |r| format!("{}: {r}", c.name))
        })
        .collect();
    assert!(unknown.is_empty(), "rules the text does not define: {unknown:?}");
    assert!(
        catalog.conditions.iter().any(|c| !c.rules.is_empty()),
        "the catalog names rules"
    );
}
