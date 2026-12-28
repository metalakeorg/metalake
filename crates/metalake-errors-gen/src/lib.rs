pub mod census;
pub mod emit;
pub mod model;
pub mod template;
pub mod toml_ord;
pub mod transport;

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
