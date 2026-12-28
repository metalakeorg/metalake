#![cfg(feature = "datafusion")]

use datafusion_common::{Column, DataFusionError, SchemaError};
use metalake_errors::{Cause, Error, Raw};
use metalake_errors_transport::codec::entrada::Inbound;
use metalake_errors_transport::codec::{cli, datafusion, postgres};
use metalake_errors_transport::report::Report;
use serde_json::Value;

fn built(name: &str, params: &[(&str, &str)]) -> Report {
    let raw = Raw {
        name: name.to_owned(),
        params: params.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect(),
    };
    Report::new(Error::decode(&raw).unwrap_or_else(|e| panic!("{name}: {e}")))
}

fn at_the_terminal(r: &Report) -> (i64, String, String) {
    let end = cli::project(r, true);
    let problem: Value = serde_json::from_str(&end.stderr).expect("stderr is the problem");
    (
        end.exit,
        problem["condition"].as_str().unwrap_or_default().to_owned(),
        problem["kind"].as_str().unwrap_or_default().to_owned(),
    )
}

fn report(inbound: Result<Inbound, metalake_errors_transport::codec::Undecoded>) -> Report {
    match inbound {
        Ok(Inbound::Report(r)) => r,
        other => panic!("{other:?}"),
    }
}

fn d(name: &str, params: &[(&str, &str)]) -> String {
    let params: serde_json::Map<String, Value> =
        params.iter().map(|(k, v)| ((*k).to_owned(), Value::from(*v))).collect();
    serde_json::json!({"condition": name, "params": params}).to_string()
}

fn cases() -> Vec<(u64, Report)> {
    let mut got: Vec<(u64, Report)> = Vec::new();
    got.push((
        2,
        built(
            "TABLE_NOT_FOUND",
            &[("table", "workspace.default.nope"), ("ref", "main")],
        ),
    ));
    for n in [3, 4] {
        got.push((
            n,
            built(
                "SEQUENCE_OUT_OF_RANGE",
                &[("table", "t"), ("seq", "999999"), ("stable", "4"), ("value", "999999")],
            ),
        ));
    }
    got.push((12, built("REF_NOT_FOUND", &[("ref", "nope")])));
    let field = DataFusionError::SchemaError(
        Box::new(SchemaError::FieldNotFound {
            field: Box::new(Column::new(Some("t"), "nope")),
            valid_fields: vec![],
        }),
        Box::new(None),
    );
    got.push((5, report(datafusion::decode(field))));
    let missing = built(
        "TABLE_NOT_FOUND.AT_STATEMENT_START",
        &[("table", "workspace.default.missing"), ("ref", "main")],
    );
    let through = DataFusionError::Context("planning".into(), Box::new(datafusion::tunnel(missing)));
    got.push((6, report(datafusion::decode(through))));
    got.push((
        8,
        Report::new(
            metalake_errors::ArrowCastFailed::new("amount").cause(Cause::foreign("Cannot cast string 'x' to Int64")),
        ),
    ));
    let drop = d("CANNOT_DROP_REF", &[("ref", "main")]);
    for n in [10, 14] {
        got.push((
            n,
            report(postgres::decode(postgres::Failure::Response {
                sqlstate: "55000",
                message: "cannot drop ref main",
                detail: Some(&drop),
                constraint: None,
            })),
        ));
    }
    let exists = d(
        "TABLE_ALREADY_EXISTS",
        &[
            ("table", "workspace.default.t"),
            ("ref", "main"),
            ("operation", "create"),
        ],
    );
    got.push((
        11,
        report(postgres::decode(postgres::Failure::Response {
            sqlstate: "42P07",
            message: "",
            detail: Some(&exists),
            constraint: None,
        })),
    ));
    let untracked = d("COMMIT_TIME_NOT_TRACKED", &[("postgres", "lake")]);
    got.push((
        15,
        report(postgres::decode(postgres::Failure::Response {
            sqlstate: "0A000",
            message: "",
            detail: Some(&untracked),
            constraint: None,
        })),
    ));
    got.push((
        13,
        Report::new(metalake_errors::PostgresConnectFailed::new(Cause::foreign(
            "error connecting to server",
        ))),
    ));

    got
}

#[test]
fn the_legacy_probes_arrive_as_their_condition() {
    let expected: Value = serde_json::from_str(
        &std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/sondas-esperadas.json")).expect("json"),
    )
    .expect("JSON");
    let got = cases();
    let mut wrong = Vec::new();
    for (n, r) in &got {
        let case = expected["casos"]
            .as_array()
            .expect("casos")
            .iter()
            .find(|c| c["n"] == *n)
            .expect("the case");
        let (exit, condition, kind) = at_the_terminal(r);
        let base = condition.split('.').next().unwrap_or_default();
        if base != case["espera"] || kind != case["kind"] || case.get("salida").is_some_and(|s| *s != exit) {
            wrong.push(format!("{n}: {condition} {kind} {exit} != {case}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    let proven = expected["casos"]
        .as_array()
        .expect("casos")
        .iter()
        .filter(|c| c["transporte"] == "probado")
        .count();
    assert_eq!(got.len(), proven, "every case the transport can prove is proven");

    let unique = postgres::decode(postgres::Failure::Response {
        sqlstate: "23505",
        message: "duplicate key",
        detail: None,
        constraint: None,
    });
    let Ok(Inbound::Report(unique)) = unique else {
        panic!("{unique:?}")
    };
    assert_eq!(unique.condition().name(), "POSTGRES_ERROR");
    assert_eq!(unique.param("postgres_sqlstate").as_deref(), Some("23505"));
}
