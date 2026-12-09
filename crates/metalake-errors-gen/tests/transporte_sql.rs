//! The SQL emitter against its canon: `ejemplares/sql/raise.sql`, byte for byte, for its three conditions.

use std::path::{Path, PathBuf};

use metalake_errors_gen::model;
use metalake_errors_gen::transport::{emit, read};

fn repo(p: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").join(p)
}

fn text(p: impl AsRef<Path>) -> String {
    std::fs::read_to_string(p.as_ref()).unwrap_or_else(|e| panic!("{}: {e}", p.as_ref().display()))
}

/// The exemplar's conditions: one with neither optional parameters nor subconditions, one with a reserved name, one
/// with optional parameters, a list, a sequence and subconditions.
const EXEMPLARS: &[&str] = &["CANNOT_DROP_REF", "TABLE_NOT_FOUND", "TABLE_SNAPSHOT_CONFLICT"];

#[test]
fn the_exemplar_comes_out_byte_for_byte() {
    let catalog = model::read(
        &text(repo("crates/metalake-errors/conditions.toml")),
        &text(repo("crates/metalake-errors/vocabulary.toml")),
    )
    .unwrap_or_else(|p| panic!("{}", p.join("\n")));
    let contract = read(
        &text(repo("crates/metalake-errors-transport/transport.toml")),
        &text(repo("crates/metalake-errors/concepts.toml")),
        &text(repo("crates/metalake-errors-transport/glossary.toml")),
    )
    .unwrap_or_else(|p| panic!("{}", p.join("\n")));
    let generated = emit::sql::file(&contract, &catalog, Some(EXEMPLARS)).unwrap_or_else(|p| panic!("{p:?}"));
    let all = emit::sql::file(&contract, &catalog, None).expect("every condition");
    if let Some(dir) = std::env::var_os("EMITIDO") {
        std::fs::write(Path::new(&dir).join("raise.sql"), &generated).unwrap();
        std::fs::write(Path::new(&dir).join("raise_todas.sql"), &all).unwrap();
    }
    let canon = text(repo("crates/metalake-errors-transport/ejemplares/sql/raise.sql"));
    if generated != canon {
        let first = generated.lines().zip(canon.lines()).position(|(a, b)| a != b);
        panic!(
            "the emitter does not write the canon; first difference at line {first:?} (lengths {} / {}):\n  generated: {:?}\n  canon:     {:?}",
            generated.len(),
            canon.len(),
            first.and_then(|i| generated.lines().nth(i)),
            first.and_then(|i| canon.lines().nth(i))
        );
    }
    assert_eq!(
        all.matches("create or replace function").count(),
        catalog.conditions.len()
    );
}
