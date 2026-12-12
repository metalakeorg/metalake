//! The catalog a name without one is in is [`metalake::path::DEFAULT_CATALOG`], said once: no source names it by its
//! old word. A table of three parts, or a namespace given as a list, whose first level is `default` is the catalog
//! `default`, which a lake is no longer given; one that means it on purpose goes in `APART`, with why.

use std::path::{Path, PathBuf};

/// Files that may say `default` in a catalog's place: a fake engine's catalog of any name, and history as published.
const APART: &[&str] = &[
    "CHANGELOG.md",
    "crates/metalake-client/src/engine/spark/mod.rs",
    "crates/metalake-client/src/engine/flink/protocol_tests.rs",
    "crates/metalake-client/src/engine/mod.rs",
    "crates/metalake/tests/catalogo_por_defecto.rs",
];
const SKIPPED: &[&str] = &["target", "node_modules", "dist", ".git"];
const TEXT: &[&str] = &["rs", "py", "pyi", "ts", "tsx", "md", "sql", "toml"];

fn files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap().flatten() {
        let path = entry.path();
        let name = entry.file_name();
        if path.is_dir() {
            if !SKIPPED.iter().any(|s| name == *s) {
                files(&path, out);
            }
        } else if path.extension().is_some_and(|e| TEXT.iter().any(|t| e == *t)) {
            out.push(path);
        }
    }
}

fn word(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/// `default.a.b` with nothing of a name before it: a name of three parts in the catalog `default`.
fn three_parts(line: &str) -> bool {
    line.match_indices("default.").any(|(at, _)| {
        let before = line[..at].chars().last();
        if before.is_some_and(|c| word(c) || ".-/@$".contains(c)) {
            return false;
        }
        let rest = &line[at + "default.".len()..];
        let first: String = rest.chars().take_while(|c| word(*c)).collect();
        let after = &rest[first.len()..];
        !first.is_empty()
            && !first.starts_with(|c: char| c.is_ascii_digit())
            && after.starts_with('.')
            && after[1..].starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
    })
}

/// A namespace as a list whose first level is `default`, followed by another: `["default", "db"]`.
fn listed(line: &str) -> bool {
    ["[\"default\", \"", "[&\"default\", \"", "&[\"default\"]"]
        .iter()
        .any(|p| {
            line.match_indices(p)
                .any(|(at, _)| !line[..at].ends_with(|c: char| word(c) || c == ']'))
        })
}

/// An Iceberg warehouse of the catalog `default`: `default@dev`.
fn warehouse(line: &str) -> bool {
    line.match_indices("default@")
        .any(|(at, _)| line[..at].ends_with(|c: char| "\"'` =".contains(c)))
}

#[test]
fn no_source_names_the_old_default_catalog() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut all = Vec::new();
    files(&root.join("crates"), &mut all);
    let mut found = Vec::new();
    for path in all {
        let relative = path.strip_prefix(&root).unwrap().to_string_lossy().replace('\\', "/");
        if APART.contains(&relative.as_str()) {
            continue;
        }
        let Ok(text) = std::fs::read_to_string(&path) else {
            continue;
        };
        for (n, line) in text.lines().enumerate() {
            if three_parts(line) || listed(line) || warehouse(line) {
                found.push(format!("{relative}:{}: {}", n + 1, line.trim()));
            }
        }
    }
    assert!(
        found.is_empty(),
        "the catalog `default` named in its old place:\n{}",
        found.join("\n")
    );
}

#[test]
fn the_matchers_tell_a_catalog_from_a_schema() {
    assert!(three_parts("select * from default.shop.t"));
    assert!(three_parts("(\"table\", \"default.default.nope\")"));
    assert!(!three_parts("test.default.orders"), "a schema `default`");
    assert!(
        !three_parts("select k from default.t"),
        "two parts: the schema `default`"
    );
    assert!(!three_parts("Default::default().clone()"));
    assert!(listed("create_namespace(&[\"default\", \"db\"])"));
    assert!(listed(".create_namespace(&[\"default\"])"));
    assert!(!listed("specs[\"default\"]"));
    assert!(!listed("[\"workspace\", \"default\"]"));
    assert!(warehouse("?warehouse=default@dev"));
    assert!(warehouse("ATTACH 'default@ana' AS"));
    assert!(!warehouse("mailto:default@example.com"));
}
