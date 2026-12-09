//! The generator of `metalake-errors`: a small compiler from the catalog to Rust.
//!
//! `conditions.toml` + `vocabulary.toml` → parse and validate ([`model`]) → check every shape against the
//! exemplars ([`census`]) → emit one block per condition ([`emit`]). The emitted text is laid out by `rustfmt`
//! (in the snapshot test); `build.rs` compiles it as it comes.

pub mod census;
pub mod emit;
pub mod model;
pub mod template;
pub mod toml_ord;
pub mod transport;

/// Generates the Rust of every condition, or says everything that is wrong with the catalog.
///
/// # Errors
/// Every problem of the catalog (contract, vocabulary, templates, names), or every condition whose shape no
/// exemplar covers.
pub fn generate(conditions: &str, vocabulary: &str) -> Result<String, Vec<String>> {
    let cat = model::read(conditions, vocabulary)?;
    let uncovered: Vec<String> = cat
        .conditions
        .iter()
        .filter_map(|c| {
            let u = census::uncovered(c);
            (!u.is_empty()).then(|| format!("{}: no exemplar covers {}", c.name, u.join(", ")))
        })
        .collect();
    if !uncovered.is_empty() {
        return Err(uncovered);
    }
    Ok(emit::file(&cat))
}

/// The conditions whose blocks are written by hand in `metalake-errors/ejemplares/conditions.rs`: the canon. Together
/// they cover every feature of [`census::SUPPORTED`]; the snapshot test generates them and compares byte for byte.
pub const EXEMPLARS: &[&str] = &[
    "BUILD_FEATURE_NOT_ENABLED",
    "COLUMN_NOT_FOUND",
    "ENGINE_UNAVAILABLE",
    "FIELD_TYPE_CONFLICT",
    "INTERNAL_ERROR_COMMIT",
    "INTERNAL_ERROR_ICEBERG_SERVER",
    "INTERNAL_ERROR_LAKE",
    "INVALID_ENGINE_TYPE",
    "LAKE_CORRUPTED",
    "MISSING_STATEMENT",
    "PARQUET_READ_FAILED",
    "TABLE_ALREADY_EXISTS",
    "TABLE_NOT_FOUND",
];

/// Generates the file for some conditions of the catalog only (and the aliases that lead to them): the exemplars,
/// in the snapshot test.
///
/// # Errors
/// Every problem of the catalog, as [`generate`].
pub fn generate_only(conditions: &str, vocabulary: &str, names: &[&str]) -> Result<String, Vec<String>> {
    let mut cat = model::read(conditions, vocabulary)?;
    cat.conditions.retain(|c| names.contains(&c.name.as_str()));
    let kept: std::collections::BTreeSet<String> = cat
        .conditions
        .iter()
        .flat_map(|c| {
            std::iter::once(c.name.clone()).chain(c.subs.iter().map(move |s| format!("{}.{}", c.name, s.name)))
        })
        .collect();
    cat.aliases.retain(|(_, new)| kept.contains(new));
    Ok(emit::file(&cat))
}
