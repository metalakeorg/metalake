pub mod cli;
pub mod emit;
pub mod read;
pub mod validate;

pub use read::{Contract, read};

use crate::model::Catalog;

use validate::{Problem, Severity};

#[derive(Debug, Clone, Copy)]
pub struct Inputs<'a> {
    pub transport: &'a str,
    pub concepts: &'a str,
    pub glossary: &'a str,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outputs {
    pub rust: Vec<(String, String)>,
    pub python: String,
    pub ts: String,
    pub sql: String,
    pub vectors: String,
}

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
