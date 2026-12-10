//! The validator against the contract and its mutations: the real contract has no ERROR; each mutation, one rule
//! broken on purpose, is caught by that rule. The schema of the code is `esquema.toml`'s.

use std::path::{Path, PathBuf};

use metalake_errors_gen::model::{self, Catalog};
use metalake_errors_gen::toml_ord::{self, Node};
use metalake_errors_gen::transport::validate::{ADMITS, CATEGORIES, Problem, Severity, TABLES, validate};
use regex::RegexBuilder;

fn repo(p: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").join(p)
}

fn text(p: impl AsRef<Path>) -> String {
    std::fs::read_to_string(p.as_ref()).unwrap_or_else(|e| panic!("{}: {e}", p.as_ref().display()))
}

fn catalog() -> Catalog {
    model::read(
        &text(repo("crates/metalake-errors/conditions.toml")),
        &text(repo("crates/metalake-errors/vocabulary.toml")),
    )
    .unwrap_or_else(|p| panic!("{}", p.join("\n")))
}

fn check(transport: &str) -> Vec<Problem> {
    validate(
        transport,
        &text(repo("crates/metalake-errors-transport/glossary.toml")),
        &catalog(),
    )
}

fn count(found: &[Problem], s: Severity) -> usize {
    found.iter().filter(|p| p.severity == s).count()
}

#[test]
fn the_contract_has_no_error() {
    let found = check(&text(repo("crates/metalake-errors-transport/transport.toml")));
    let errors: Vec<String> = found
        .iter()
        .filter(|p| p.severity == Severity::Error)
        .map(ToString::to_string)
        .collect();
    assert!(errors.is_empty(), "{}", errors.join("\n"));
    assert_eq!(
        (count(&found, Severity::Warning), count(&found, Severity::Note)),
        (4, 1),
        "{found:#?}"
    );
}

/// A mutation: its name, the rule that must catch it, and what it does to the text.
enum Change {
    /// A regular expression (multi-line) and its replacement, once.
    Sub(&'static str, &'static str),
    /// A text added after the last time another appears.
    AfterLast(&'static str, &'static str),
    /// A text added at the end.
    Append(&'static str),
}

const MUTATIONS: &[(&str, &str, Change)] = &[
    (
        "ranura inexistente en un códec",
        "K6",
        Change::Sub(r#"^("condition.sqlstate") = "C"$"#, r#"${1} = "Z""#),
    ),
    (
        "parte enlazada dos veces en un códec (el parser)",
        "K5",
        Change::Sub(r"^(\[boundary\.postgres\.encode\]\n)", "${1}raw = \"M\"\n"),
    ),
    (
        "valor fuera de su categoría",
        "esquema",
        Change::Sub(r#"^(medium) = "wire"$"#, r#"${1} = "cable""#),
    ),
    (
        "salida que olvida una parte",
        "K2",
        Change::Sub(r#"^cause = "__cause__"\n"#, ""),
    ),
    (
        "salida lossless que pierde",
        "K2",
        Change::Sub(
            r"^(\[boundary\.ui-api\][\s\S]*?)^loss = \[\]$",
            r#"${1}loss = ["instance"]"#,
        ),
    ),
    (
        "una condición inexistente",
        "K6",
        Change::Sub(r#""POSTGRES_CONNECT_FAILED""#, r#""POSTGRES_ON_FIRE""#),
    ),
    (
        "vector con params que no son los de su condición",
        "K10",
        Change::Sub(r#"stable = "4", "#, ""),
    ),
    (
        "parte que no cabe en su ranura",
        "K4",
        Change::Sub(r#"^("condition.message") = "detail"$"#, r#"${1} = "status-http""#),
    ),
    (
        "ranura de cardinality one con dos partes",
        "K4",
        Change::Sub(
            r#"^("condition.reason") = "extensiones.condition"$"#,
            r#"${1} = "type""#,
        ),
    ),
    (
        "campo que el esquema no declara",
        "K12",
        Change::Sub(r"^(\[boundary\.cli\]\n)", "${1}colour = \"blue\"\n"),
    ),
    (
        "tabla que el esquema no declara",
        "K12",
        Change::Append("\n[extra.x]\nmessage = \"y\"\n"),
    ),
    (
        "frontera sin discriminador",
        "K3",
        Change::Sub(r#"^discriminator = \["type"\]\n"#, ""),
    ),
    (
        "parte definida que nadie usa",
        "K7",
        Change::Sub(r"^(\[part\]\n)", "${1}\"condition.color\" = { shape = \"text\" }\n"),
    ),
    (
        "frontera con un estándar inexistente",
        "K6",
        Change::Sub(r#"^standard = "cli-terminal"$"#, r#"standard = "cli-tty""#),
    ),
    (
        "match después de otherwise",
        "K11",
        Change::AfterLast(
            "otherwise = true\ncondition = \"ENGINE_STATEMENT_FAILED\"\n",
            "\n[[boundary.trino.match]]\nslot = \"cuerpo\"\npresent = true\ncondition = \"ENGINE_STATEMENT_FAILED\"\n",
        ),
    ),
    (
        "is con texto en una ranura integer",
        "K11",
        Change::Sub(r"^is = \[401, 403\]$", r#"is = ["401", "403"]"#),
    ),
    (
        "match sobre una ranura fuera del discriminator",
        "K11",
        Change::Sub(r#"^(slot = )"C"$"#, r#"${1}"M""#),
    ),
    (
        "match con dos predicados",
        "K11",
        Change::Sub(r"^(is = \[14\])$", "${1}\npresent = true"),
    ),
    (
        "match sin destino",
        "K11",
        Change::Sub(r#"^(otherwise = true)\ncondition = "CLOUD_CREDENTIAL_FAILED"$"#, "${1}"),
    ),
    (
        "dos match iguales",
        "K11",
        Change::Sub(
            r#"^(slot = "variantes-propias")\nis = \["SQL::ParserError"\]$"#,
            "${1}\nis = [\"SchemaError::FieldNotFound\"]",
        ),
    ),
    (
        "match en prosa, como antes",
        "K12",
        Change::Sub(r#"^(slot = "errorClass")$"#, "${1}\n\"el resto\" = true"),
    ),
    (
        "parte hacia una ranura inexistente",
        "K6",
        Change::Sub(r#"^("condition.hint") = "H"$"#, r#"${1} = "H99""#),
    ),
    (
        "marca en una ranura que ningún códec usa",
        "K11",
        Change::Sub(r#"^type = "urn:metalake:condition:"$"#, r#"title = "urn:x:""#),
    ),
    (
        "proyección que no es total",
        "K13",
        Change::Sub(
            r#"^\[\[boundary\.cli\.project\]\]\npart = "condition.kind"\nis = \["unknown"\]\nsalida = 4\n"#,
            "",
        ),
    ),
    (
        "proyección con un valor que la parte no tiene",
        "K13",
        Change::Sub(r#"^is = \["usage"\]\nsalida = 2$"#, "is = [\"user\"]\nsalida = 2"),
    ),
    (
        "proyección con un valor del shape equivocado",
        "K13",
        Change::Sub(r"^salida = 3$", r#"salida = "3""#),
    ),
    (
        "proyección sobre una parte abierta",
        "K13",
        Change::Sub(r#"^(part = )"condition.retry"$"#, r#"${1}"condition.message""#),
    ),
    (
        "proyección hacia una ranura que encode no escribe",
        "K13",
        Change::Sub(r"^salida = 4$", r#"stdout = "4""#),
    ),
    (
        "proyección con otherwise antes de su última fila",
        "K13",
        Change::Sub(
            r#"^(\[\[boundary\.arroyo\.project\]\]\notherwise = true\n"DataflowError.domain" = "External"\n)"#,
            "${1}\n[[boundary.arroyo.project]]\npart = \"condition.class\"\nis = [\"boundary\"]\n\"DataflowError.domain\" = \"External\"\n",
        ),
    ),
    (
        "proyección con dos filas iguales",
        "K13",
        Change::Sub(r"^is = \[403\]$", "is = [401]"),
    ),
    (
        "miembro de una ranura que no es json",
        "K14",
        Change::Sub(r#"^("condition.message") = "detail"$"#, r#"${1} = "detail.text""#),
    ),
    (
        "presupuesto negativo",
        "K15",
        Change::Sub("budget = 8192", "budget = -1"),
    ),
    (
        "presupuesto en una ranura entera",
        "K15",
        Change::Sub(
            r#"^(status-http = \{ shape = "integer", cardinality = "one") \}$"#,
            "${1}, budget = 10 }",
        ),
    ),
    (
        "presupuesto en una ranura que nadie escribe",
        "K15",
        Change::Sub(
            r#"^(anyhow = \{ shape = "text", cardinality = "many") \}$"#,
            "${1}, budget = 10 }",
        ),
    ),
];

fn mutate(base: &str, change: &Change) -> String {
    match change {
        Change::Sub(pattern, with) => {
            let re = RegexBuilder::new(pattern).multi_line(true).build().expect("a pattern");
            assert!(re.is_match(base), "the mutation finds nothing: {pattern}");
            re.replace(base, *with).into_owned()
        }
        Change::AfterLast(text, added) => {
            let at = base.rfind(text).expect("the mutation finds its text") + text.len();
            format!("{}{added}{}", &base[..at], &base[at..])
        }
        Change::Append(added) => format!("{base}{added}"),
    }
}

#[test]
fn every_mutation_is_caught_by_its_rule() {
    let base = text(repo("crates/metalake-errors-transport/transport.toml"));
    let mut missed = Vec::new();
    for (name, rule, change) in MUTATIONS {
        let found = check(&mutate(&base, change));
        if !found.iter().any(|p| p.severity == Severity::Error && p.rule == *rule) {
            let errors: Vec<String> = found
                .iter()
                .filter(|p| p.severity == Severity::Error)
                .map(ToString::to_string)
                .collect();
            missed.push(format!("{name} ({rule}): {errors:?}"));
        }
    }
    assert_eq!(MUTATIONS.len(), 34);
    assert!(
        missed.is_empty(),
        "mutations not caught by their rule:\n{}",
        missed.join("\n")
    );
}

/// D6: the schema in the code is `esquema.toml`'s: its tables' fields and required fields, its categories, `admits`.
#[test]
fn the_schema_is_esquema_toml() {
    let schema = toml_ord::parse(&text(repo("crates/metalake-errors-transport/esquema.toml"))).expect("esquema.toml");
    let section = |k: &str| schema.get(k).and_then(Node::as_table).expect("a section");
    for (table, fields, required) in TABLES {
        let t = section("table")
            .get(table)
            .and_then(Node::as_table)
            .unwrap_or_else(|| panic!("table.{table}"));
        let theirs: Vec<(String, String)> = t
            .get("fields")
            .and_then(Node::as_table)
            .expect("fields")
            .iter()
            .map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_owned()))
            .collect();
        let ours: Vec<(String, String)> = fields.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect();
        assert_eq!(ours, theirs, "table.{table}.fields");
        let theirs: Vec<&str> = t
            .get("required")
            .and_then(Node::as_array)
            .unwrap_or_default()
            .iter()
            .filter_map(Node::as_str)
            .collect();
        assert_eq!(*required, theirs.as_slice(), "table.{table}.required");
    }
    for (list, ours) in [("category", CATEGORIES), ("admits", ADMITS)] {
        let theirs: Vec<(String, Vec<String>)> = section(list)
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    v.as_array()
                        .unwrap_or_default()
                        .iter()
                        .filter_map(Node::as_str)
                        .map(str::to_owned)
                        .collect(),
                )
            })
            .collect();
        let ours: Vec<(String, Vec<String>)> = ours
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.iter().map(|s| (*s).to_owned()).collect()))
            .collect();
        assert_eq!(ours, theirs, "{list}");
    }
}

/// The generator's entry: a valid contract gives its outputs; one ERROR, none.
#[test]
fn generate_stops_at_an_error() {
    use metalake_errors_gen::transport::{Inputs, generate};
    let (concepts, glossary) = (
        text(repo("crates/metalake-errors/concepts.toml")),
        text(repo("crates/metalake-errors-transport/glossary.toml")),
    );
    let base = text(repo("crates/metalake-errors-transport/transport.toml"));
    let inputs = Inputs {
        transport: &base,
        concepts: &concepts,
        glossary: &glossary,
    };
    let (outputs, _) = generate(inputs, &catalog()).expect("outputs");
    assert_eq!(outputs.rust.len(), 14);
    assert!(!outputs.python.is_empty() && !outputs.ts.is_empty() && !outputs.sql.is_empty());
    let broken = mutate(&base, &MUTATIONS[0].2);
    let problems = generate(
        Inputs {
            transport: &broken,
            ..inputs
        },
        &catalog(),
    )
    .expect_err("an error");
    assert!(problems.iter().any(|p| p.starts_with("Error K6")), "{problems:?}");
}
