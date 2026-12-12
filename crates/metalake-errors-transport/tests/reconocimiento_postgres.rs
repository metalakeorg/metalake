//! The rows of Postgres's boundary, against the codec: every value a row lists, the SQLSTATE (`C`) or the constraint a
//! 23xxx broke (`n`), comes back through the whole codec as that row's condition, with what Postgres said as its cause.
//! The rows are generated from the boundary's inventory (`reglas-frontera.py`); this is what holds them to it.

use metalake_errors_transport::codec::entrada::{Inbound, Target, Value};
use metalake_errors_transport::codec::postgres::{Failure, decode};
use metalake_errors_transport::codec::predicado::When;
use metalake_errors_transport::generado::postgres::MATCH;

/// The condition Postgres's error decodes to, and its parameters.
fn decoded(sqlstate: &str, constraint: Option<&str>) -> (String, Vec<(&'static str, String)>) {
    match decode(Failure::Response {
        sqlstate,
        message: "what postgres said",
        detail: None,
        constraint,
    }) {
        Ok(Inbound::Report(r)) => (r.condition().name(), r.condition().params()),
        other => panic!("{sqlstate} {constraint:?}: {other:?}"),
    }
}

#[test]
fn every_value_of_a_row_comes_back_as_its_condition() {
    let mut seen = 0;
    for (i, row) in MATCH.iter().enumerate() {
        let (When::Is(values), Target::Condition(condition)) = (row.when, row.target) else {
            continue;
        };
        for value in values {
            let Value::Text(value) = value else {
                panic!("row {i}: {value:?} is not a text")
            };
            let (name, params) = match row.slot {
                Some("C") => decoded(value, None),
                // A constraint is broken with the SQLSTATE of its kind; a unique one, as every one the rows name.
                Some("n") => decoded("23505", Some(value)),
                other => panic!("row {i}: a row on {other:?}"),
            };
            assert_eq!(name, condition, "row {i}: {value}");
            seen += 1;
            if params.iter().any(|(n, _)| *n == "cause") {
                assert!(
                    params.contains(&("cause", "what postgres said".to_owned())),
                    "row {i}: {value}: {params:?}"
                );
            }
        }
    }
    assert!(seen > 20, "the generated rows are there ({seen} values)");
}

#[test]
fn a_sqlstate_no_row_names_is_the_reserve() {
    let (name, params) = decoded("42P01", None);
    assert_eq!(name, "POSTGRES_ERROR");
    assert!(
        params.contains(&("postgres_sqlstate", "42P01".to_owned())),
        "{params:?}"
    );
    // A constraint no row names is its SQLSTATE's: a version key broken is a fault of ours, not the user's.
    assert_eq!(decoded("23505", Some("ref_pkey")).0, "POSTGRES_ERROR");
}

#[test]
fn a_constraint_is_read_before_its_sqlstate() {
    assert_eq!(decoded("23505", Some("ref_name_key")).0, "REF_ALREADY_EXISTS");
    assert_eq!(decoded("23505", None).0, "POSTGRES_ERROR");
}
