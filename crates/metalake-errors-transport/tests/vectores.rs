//! The vectors (paso 8): `vectores.json`, which the generator writes from the contract's `[vector]` rows, through
//! the Rust codecs. Each vector says what a boundary gives (encode) or rebuilds (decode); the codecs must meet it.
//! SQL's encode runs in `sql/probar_vectores.py`, Python's in `python/test_vectors.py`.

use metalake_errors::{Error, Raw};
use metalake_errors_transport::codec::entrada::Inbound;
use metalake_errors_transport::codec::{arroyo, cli, iceberg_rest, postgres, problem};
use metalake_errors_transport::report::Report;
use serde_json::Value;

fn vectors() -> Vec<Value> {
    let text = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/vectores.json")).expect("vectores.json");
    let all: Value = serde_json::from_str(&text).expect("JSON");
    all["vectors"].as_array().expect("vectors").clone()
}

fn pairs(v: &Value) -> Vec<(String, String)> {
    v.as_object()
        .expect("an object")
        .iter()
        .map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_owned()))
        .collect()
}

fn report(v: &Value) -> Report {
    let raw = Raw {
        name: v["condition"].as_str().expect("condition").to_owned(),
        params: pairs(&v["params"]),
    };
    Report::new(Error::decode(&raw).unwrap_or_else(|e| panic!("{}: {e}", v["id"])))
}

/// What the Rust codec of the vector's boundary gives for each slot the vector names.
fn encoded(v: &Value) -> Option<Vec<(String, String)>> {
    let r = report(v);
    let got: Vec<(&str, String)> = match v["boundary"].as_str()? {
        "ui-api" => {
            let (status, body) = problem::project(&r);
            vec![
                ("status-http", status.to_string()),
                ("type", body["type"].as_str()?.to_owned()),
                ("detail", body["detail"].as_str()?.to_owned()),
            ]
        }
        "iceberg-rest" => {
            let (status, body) = iceberg_rest::project(&r);
            let e = &body["error"];
            vec![
                ("status-http", status.to_string()),
                ("code", e["code"].to_string()),
                ("type", e["type"].as_str()?.to_owned()),
            ]
        }
        "cli" => vec![("salida", cli::project(&r, true).exit.to_string())],
        "arroyo" => {
            let c = arroyo::encode(&r);
            vec![
                ("DataflowError.domain", c.domain.to_owned()),
                ("DataflowError.retry", c.retry.to_owned()),
            ]
        }
        _ => return None,
    };
    Some(got.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
}

#[test]
fn every_vector_of_a_rust_boundary_holds() {
    let mut checked = 0;
    let mut wrong = Vec::new();
    for v in vectors() {
        let id = v["id"].as_str().unwrap_or_default().to_owned();
        let codecs: Vec<&str> = v["codec"]
            .as_array()
            .expect("codec")
            .iter()
            .filter_map(Value::as_str)
            .collect();
        let slot = pairs(&v["slot"]);
        if codecs.contains(&"encode")
            && let Some(got) = encoded(&v)
        {
            checked += 1;
            for (k, want) in &slot {
                let have = got.iter().find(|(g, _)| g == k).map(|(_, x)| x.as_str());
                if have != Some(want.as_str()) {
                    wrong.push(format!("{id} encode {k}: {have:?} != {want:?}"));
                }
            }
        }
        if codecs.contains(&"decode") && v["boundary"] == "postgres" {
            checked += 1;
            let get = |k: &str| {
                slot.iter()
                    .find(|(s, _)| s == k)
                    .map(|(_, x)| x.as_str())
                    .expect("C, M and D")
            };
            let inbound = postgres::decode(postgres::Failure::Response {
                sqlstate: get("C"),
                message: get("M"),
                detail: Some(get("D")),
                constraint: None,
            });
            match inbound {
                Ok(Inbound::Report(r)) => {
                    let raw = r.condition().to_raw();
                    let mut want = pairs(&v["params"]);
                    let mut have = raw.params.clone();
                    want.sort();
                    have.sort();
                    if raw.name != v["condition"] || have != want || r.to_string() != get("M") {
                        wrong.push(format!("{id} decode: {} {have:?} «{r}»", raw.name));
                    }
                }
                other => wrong.push(format!("{id} decode: {other:?}")),
            }
        }
    }
    assert_eq!(
        checked, 10,
        "7 encode vectors of Rust boundaries and 3 postgres decode vectors"
    );
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
