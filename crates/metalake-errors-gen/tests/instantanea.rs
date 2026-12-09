//! The generator against its canon: from the exemplars' entries of the crate's `conditions.toml` it writes
//! `ejemplares/conditions.rs` byte for byte (after `rustfmt` with MetaLake's settings), and the features it accepts are
//! exactly the exemplars' features. The other tests change the catalog's text to check what the generator refuses.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::process::Command;

use metalake_errors_gen::{EXEMPLARS, census, generate, generate_only, model};

fn here(p: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(p)
}

fn fixtures() -> (String, String) {
    let read = |p: &str| std::fs::read_to_string(here(p)).unwrap();
    (
        read("../metalake-errors/conditions.toml"),
        read("../metalake-errors/vocabulary.toml"),
    )
}

#[test]
fn the_exemplars_come_out_byte_for_byte() {
    let (c, v) = fixtures();
    let code = generate_only(&c, &v, EXEMPLARS).unwrap_or_else(|p| panic!("{}", p.join("\n")));
    let out = std::env::temp_dir().join(format!("metalake-errors-gen-{}.rs", std::process::id()));
    std::fs::write(&out, code).unwrap();
    let status = Command::new("rustfmt")
        .args(["--edition", "2024", "--config", "max_width=120"])
        .arg(&out)
        .status()
        .expect("rustfmt runs");
    assert!(status.success());
    let generated = std::fs::read_to_string(&out).unwrap();
    std::fs::remove_file(&out).ok();
    let canon = std::fs::read_to_string(here("../metalake-errors/ejemplares/conditions.rs")).unwrap();
    if generated != canon {
        let first = generated
            .lines()
            .zip(canon.lines())
            .position(|(a, b)| a != b)
            .unwrap_or(0);
        panic!(
            "the generator does not write the canon; first difference at line {}:\n  generated: {:?}\n  canon:     {:?}",
            first + 1,
            generated.lines().nth(first),
            canon.lines().nth(first)
        );
    }
}

#[test]
fn the_supported_features_are_the_exemplars_features() {
    let (c, v) = fixtures();
    let cat = model::read(&c, &v).unwrap();
    let covered: BTreeSet<&str> = cat
        .conditions
        .iter()
        .filter(|c| EXEMPLARS.contains(&c.name.as_str()))
        .flat_map(census::features)
        .collect();
    let supported: BTreeSet<&str> = census::SUPPORTED.iter().copied().collect();
    assert_eq!(
        supported, covered,
        "census::SUPPORTED must list exactly what the exemplars cover"
    );
}

#[test]
fn generation_is_deterministic() {
    let (c, v) = fixtures();
    assert_eq!(generate(&c, &v), generate(&c, &v));
}

#[test]
fn a_shape_no_exemplar_covers_stops_generation() {
    let (c, v) = fixtures();
    // A required parameter in a subcondition of a (non-internal) condition: no exemplar has one.
    let block = "message = \"build feature <feature> not enabled (distributed)[, path <path>][, credential <credential>][, url <url>]\"\nparams = [\n  { name = \"url\", type = \"url\", optional = true },\n]";
    assert!(c.contains(block), "the catalog changed: update this test's block");
    let c = c.replace(
        block,
        "message = \"build feature <feature> not enabled (distributed)[, path <path>][, credential <credential>], url <url>\"\nparams = [\n  { name = \"url\", type = \"url\" },\n]",
    );
    let err = generate(&c, &v).expect_err("a required parameter in a condition's subcondition is not covered");
    assert!(
        err.iter()
            .any(|e| e.starts_with("BUILD_FEATURE_NOT_ENABLED: no exemplar covers condition-sub:params-required")),
        "{err:?}"
    );
}

#[test]
fn the_catalog_problems_are_all_reported() {
    let (c, v) = fixtures();
    let c = c
        .replace("sqlstate = \"42703\"", "sqlstate = \"4270\"")
        .replace("<usage>]", "<usages>]");
    let err = generate(&c, &v).expect_err("two problems");
    assert!(err.iter().any(|e| e == "COLUMN_NOT_FOUND: SQLSTATE `4270`"), "{err:?}");
    assert!(
        err.iter()
            .any(|e| e.contains("COLUMN_NOT_FOUND: message: <usages> is not a parameter")),
        "{err:?}"
    );
}

#[test]
fn quotes_and_backslashes_in_a_message_become_a_valid_literal() {
    let (c, v) = fixtures();
    // In TOML: "missing \"statement\" in C:\\lake", the value being: missing "statement" in C:\lake
    let c = c.replace(
        r#"message = "missing statement""#,
        r#"message = "missing \"statement\" in C:\\lake""#,
    );
    let code = generate(&c, &v).unwrap_or_else(|p| panic!("{}", p.join("\n")));
    assert!(
        code.contains(r#"Lit("missing \"statement\" in C:\\lake")"#),
        "the generated literal escapes the quote and the backslash"
    );
}

#[test]
fn cause_must_be_the_last_parameter() {
    let (c, v) = fixtures();
    // ENGINE_UNAVAILABLE: move `cause` before `count`.
    let c = c.replace(
        "  { name = \"count\", type = \"number\", optional = true },
  { name = \"cause\", type = \"cause\", optional = true },",
        "  { name = \"cause\", type = \"cause\", optional = true },
  { name = \"count\", type = \"number\", optional = true },",
    );
    let err = generate(&c, &v).expect_err("cause out of place");
    assert!(
        err.iter()
            .any(|e| e == "ENGINE_UNAVAILABLE: `cause` is not the last parameter"),
        "{err:?}"
    );
}
