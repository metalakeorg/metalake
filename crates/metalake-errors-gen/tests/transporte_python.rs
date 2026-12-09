//! The Python emitter against its canon: `ejemplares/python/metalake/_conditions.py`, byte for byte, for the
//! conditions of `ejemplares/condiciones.json`.

use std::path::{Path, PathBuf};

use metalake_errors_gen::model;
use metalake_errors_gen::transport::{emit, read};

fn repo(p: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").join(p)
}

fn text(p: impl AsRef<Path>) -> String {
    std::fs::read_to_string(p.as_ref()).unwrap_or_else(|e| panic!("{}: {e}", p.as_ref().display()))
}

/// The canonical conditions (G9), read from `condiciones.json` without a JSON parser: its quoted upper-case names.
fn canonical() -> Vec<String> {
    let json = text(repo("crates/metalake-errors-transport/ejemplares/condiciones.json"));
    let lists = &json[json.find("\"catalogo\"").expect("catalogo")..];
    lists
        .split('"')
        .filter(|s| s.len() > 2 && s.chars().all(|c| c.is_ascii_uppercase() || c == '_'))
        .map(str::to_owned)
        .collect()
}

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
    let names = canonical();
    assert_eq!(names.len(), 16, "{names:?}");
    let only: Vec<&str> = names.iter().map(String::as_str).collect();
    let generated = emit::python::file(&contract, &catalog, Some(&only)).unwrap_or_else(|p| panic!("{p:?}"));
    if let Some(dir) = std::env::var_os("EMITIDO") {
        std::fs::write(Path::new(&dir).join("_conditions.py"), &generated).unwrap();
    }
    let canon = text(repo(
        "crates/metalake-errors-transport/ejemplares/python/metalake/_conditions.py",
    ));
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
    let all = emit::python::file(&contract, &catalog, None).expect("every condition has its base");
    if let Some(dir) = std::env::var_os("EMITIDO") {
        std::fs::write(Path::new(&dir).join("_conditions_todas.py"), &all).unwrap();
    }
    assert_eq!(all.matches("\nclass ").count(), catalog.conditions.len());
}
