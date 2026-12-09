//! Writes the transport's tables into `$OUT_DIR` with metalake-errors-gen, from `transport.toml`, `glossary.toml`
//! and the catalog (`conditions.toml`, `vocabulary.toml`, `concepts.toml`), and the module that includes them
//! (`generado.rs`). A problem of the contract stops the build, with every problem.

use std::fmt::Write as _;
use std::path::PathBuf;

use metalake_errors_gen::model;
use metalake_errors_gen::transport::{Inputs, generate};

fn fail(problems: &[String], what: &str) -> ! {
    for p in problems {
        println!("cargo:warning={p}");
    }
    panic!("{what}: {} problems (see the warnings above)", problems.len());
}

fn main() {
    let read = |p: &str| {
        println!("cargo:rerun-if-changed={p}");
        std::fs::read_to_string(p).unwrap_or_else(|e| panic!("{p}: {e}"))
    };
    let conditions = read("../metalake-errors/conditions.toml");
    let vocabulary = read("../metalake-errors/vocabulary.toml");
    let concepts = read("../metalake-errors/concepts.toml");
    let transport = read("transport.toml");
    let glossary = read("glossary.toml");
    let catalog = model::read(&conditions, &vocabulary).unwrap_or_else(|p| fail(&p, "conditions.toml"));
    let inputs = Inputs {
        transport: &transport,
        concepts: &concepts,
        glossary: &glossary,
    };
    let (outputs, _) = generate(inputs, &catalog).unwrap_or_else(|p| fail(&p, "transport.toml"));
    let out = PathBuf::from(std::env::var("OUT_DIR").expect("cargo sets OUT_DIR"));
    let mut modules = String::new();
    for (name, text) in &outputs.rust {
        std::fs::write(out.join(name), text).unwrap_or_else(|e| panic!("{name}: {e}"));
        let module = name.trim_end_matches(".rs");
        let doc = match module {
            "concept" => "The concepts of `concepts.toml`: what an object frame can name.".to_owned(),
            "vocabulario" => "The words of the catalog's enumerations on the wire (`glossary.toml`).".to_owned(),
            boundary => format!(
                "What `transport.toml` says of the boundary `{}`.",
                boundary.replace('_', "-")
            ),
        };
        let _ = writeln!(
            modules,
            "/// {doc}\npub mod {module} {{\n    include!(concat!(env!(\"OUT_DIR\"), \"/{name}\"));\n}}"
        );
    }
    std::fs::write(out.join("generado.rs"), modules).expect("generado.rs");
}
