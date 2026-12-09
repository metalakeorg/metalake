//! The Rust emitter against its canon: from the contract it writes every generated file of the exemplars
//! (`ejemplares/src/generado/`) byte for byte, after `rustfmt` with MetaLake's settings.

use std::path::{Path, PathBuf};
use std::process::Command;

use metalake_errors_gen::transport::{emit, read};

fn repo(p: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").join(p)
}

fn text(p: &str) -> String {
    std::fs::read_to_string(repo(p)).unwrap_or_else(|e| panic!("{p}: {e}"))
}

/// The boundaries the exemplars have a file for.
const EXEMPLARS: &[&str] = &[
    "ui-api",
    "iceberg-rest",
    "cli",
    "arroyo",
    "datafusion",
    "postgres",
    "trino",
    "postgres-local",
];

fn formatted(code: &str, name: &str) -> String {
    let out = std::env::temp_dir().join(format!("emisor-{}-{name}", std::process::id()));
    std::fs::write(&out, code).unwrap();
    let status = Command::new("rustfmt")
        .args(["--edition", "2024", "--config", "max_width=120"])
        .arg(&out)
        .status()
        .expect("rustfmt runs");
    assert!(status.success(), "rustfmt: {name}");
    let text = std::fs::read_to_string(&out).unwrap();
    std::fs::remove_file(&out).ok();
    text
}

#[test]
fn the_exemplars_come_out_byte_for_byte() {
    let contract = read(
        &text("crates/metalake-errors-transport/transport.toml"),
        &text("crates/metalake-errors/concepts.toml"),
        &text("crates/metalake-errors-transport/glossary.toml"),
    )
    .unwrap_or_else(|p| panic!("{}", p.join("\n")));
    let files = emit::rust::files(&contract, Some(EXEMPLARS));
    let mut wrong = Vec::new();
    for (name, code) in &files {
        let generated = formatted(code, name);
        if let Some(dir) = std::env::var_os("EMITIDO") {
            std::fs::write(Path::new(&dir).join(name), &generated).unwrap();
        }
        let canon = std::fs::read_to_string(repo(&format!(
            "crates/metalake-errors-transport/ejemplares/rust/{name}"
        )))
        .unwrap_or_default();
        if generated != canon {
            let first = generated
                .lines()
                .zip(canon.lines())
                .position(|(a, b)| a != b)
                .unwrap_or(0);
            wrong.push(format!(
                "{name}, line {}:\n  generated: {:?}\n  canon:     {:?}",
                first + 1,
                generated.lines().nth(first),
                canon.lines().nth(first)
            ));
        }
    }
    let names: Vec<&str> = files.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(
        names,
        [
            "concept.rs",
            "vocabulario.rs",
            "arroyo.rs",
            "cli.rs",
            "datafusion.rs",
            "iceberg_rest.rs",
            "postgres.rs",
            "postgres_local.rs",
            "trino.rs",
            "ui_api.rs"
        ]
    );
    assert!(
        wrong.is_empty(),
        "the emitter does not write the canon:\n{}",
        wrong.join("\n")
    );
}

/// The whole contract, not only the exemplars' boundaries: every file is Rust `rustfmt` can lay out.
#[test]
fn the_whole_contract_emits_rust() {
    let contract = read(
        &text("crates/metalake-errors-transport/transport.toml"),
        &text("crates/metalake-errors/concepts.toml"),
        &text("crates/metalake-errors-transport/glossary.toml"),
    )
    .unwrap_or_else(|p| panic!("{}", p.join("\n")));
    let files = emit::rust::files(&contract, None);
    for (name, code) in &files {
        formatted(code, &format!("todo-{name}"));
    }
    let names: Vec<&str> = files.iter().map(|(n, _)| n.as_str()).collect();
    println!("{}", names.join(" "));
    assert!(names.len() > EXEMPLARS.len() + 2, "{names:?}");
}
