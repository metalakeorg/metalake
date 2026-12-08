//! Generates `conditions.rs` from `conditions.toml` and `vocabulary.toml` on every build that changes them.
//! A problem in the catalog, or a shape no exemplar covers, stops the build with the list of problems.

use std::path::PathBuf;

fn main() {
    println!("cargo:rerun-if-changed=conditions.toml");
    println!("cargo:rerun-if-changed=vocabulary.toml");
    let read = |p: &str| std::fs::read_to_string(p).unwrap_or_else(|e| panic!("{p}: {e}"));
    match metalake_errors_gen::generate(&read("conditions.toml"), &read("vocabulary.toml")) {
        Ok(code) => {
            let out = PathBuf::from(std::env::var("OUT_DIR").expect("cargo sets OUT_DIR")).join("conditions.rs");
            std::fs::write(&out, code).unwrap_or_else(|e| panic!("{}: {e}", out.display()));
        }
        Err(problems) => {
            for p in &problems {
                println!("cargo:warning={p}");
            }
            panic!("conditions.toml: {} problems (see the warnings above)", problems.len());
        }
    }
}
