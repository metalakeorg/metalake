//! The transport: its contract checked ([`validate`]), read into types ([`mod@read`]) and written by each emitter
//! ([`emit`]).

pub mod cli;
pub mod emit;
pub mod read;
pub mod validate;

pub use read::{Contract, read};

use crate::model::Catalog;

use validate::{Problem, Severity};

/// The texts the generator reads.
#[derive(Debug, Clone, Copy)]
pub struct Inputs<'a> {
    /// `transport.toml`.
    pub transport: &'a str,
    /// `concepts.toml`.
    pub concepts: &'a str,
    /// `glossary.toml`.
    pub glossary: &'a str,
}

/// What the generator writes: the Rust tables (to `$OUT_DIR`), and the files of the other languages (committed, D4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outputs {
    /// `(file name, text)`: `concept.rs`, `vocabulario.rs` and one per boundary.
    pub rust: Vec<(String, String)>,
    /// `_conditions.py`.
    pub python: String,
    /// `conditions.ts`.
    pub ts: String,
    /// `raise.sql`.
    pub sql: String,
    /// `vectores.json`.
    pub vectors: String,
}

/// Every output of the transport, or every problem of its contract (D2: text in, text out; the files are the
/// caller's). A WARNING or a NOTE does not stop it; an ERROR does. With the problems that do not stop it.
///
/// # Errors
/// Every problem of the contract when one of them is an ERROR, or the reader's or an emitter's problems.
pub fn generate(inputs: Inputs<'_>, catalog: &Catalog) -> Result<(Outputs, Vec<Problem>), Vec<String>> {
    let found: Vec<Problem> = validate::validate(inputs.transport, inputs.glossary, catalog);
    if found.iter().any(|p| p.severity == Severity::Error) {
        return Err(found.iter().map(ToString::to_string).collect());
    }
    let contract = read(inputs.transport, inputs.concepts, inputs.glossary)?;
    let outputs = Outputs {
        rust: emit::rust::files(&contract, None),
        python: emit::python::file(&contract, catalog, None)?,
        ts: emit::ts::file(&contract, catalog, None)?,
        sql: emit::sql::file(&contract, catalog, None)?,
        vectors: emit::vectors::file(&contract),
    };
    Ok((outputs, found))
}
