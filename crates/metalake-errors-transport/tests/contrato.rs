//! The generated tables are the contract's rows: what `transport.toml` says, the exemplars carry, row by row. When
//! the generator exists it writes them; until then this test keeps the hand-written ones honest.

mod comun;

use metalake_errors_transport::codec::entrada::{Match, Target, Value, When};
use metalake_errors_transport::codec::predicado::Project;
use metalake_errors_transport::generado::{arroyo, datafusion, iceberg_rest, postgres, postgres_local, trino, ui_api};
use toml_edit::{ArrayOfTables, Item};

/// The `[[boundary.<b>.match]]` rows of the contract, as the generator reads them.
fn rows(boundary: &str) -> Vec<Match> {
    let contract = comun::contract();
    let table: &ArrayOfTables = contract["boundary"][boundary]["match"]
        .as_array_of_tables()
        .expect("match rows");
    let text = |item: &Item| -> &'static str { Box::leak(item.as_str().expect("text").to_owned().into_boxed_str()) };
    table
        .iter()
        .map(|row| {
            let when = if let Some(values) = row.get("is").and_then(Item::as_array) {
                let values: Vec<Value<'static>> = values
                    .iter()
                    .map(|v| match v.as_integer() {
                        Some(i) => Value::Integer(i),
                        None => Value::Text(Box::leak(v.as_str().expect("text").to_owned().into_boxed_str())),
                    })
                    .collect();
                When::Is(Box::leak(values.into_boxed_slice()))
            } else if let Some(mark) = row.get("mark") {
                When::Mark(text(mark))
            } else if let Some(present) = row.get("present") {
                When::Present(present.as_bool().expect("bool"))
            } else {
                assert_eq!(row.get("otherwise").and_then(Item::as_bool), Some(true));
                When::Otherwise
            };
            let target = match (row.get("condition"), row.get("gap")) {
                (Some(c), None) => Target::Condition(text(c)),
                (None, Some(g)) => Target::Gap(text(g)),
                _ => panic!("a row leads to a condition or a gap"),
            };
            let params: Vec<&'static str> = row
                .get("params")
                .and_then(Item::as_array)
                .map(|a| {
                    a.iter()
                        .map(|v| &*Box::leak(v.as_str().expect("text").to_owned().into_boxed_str()))
                        .collect()
                })
                .unwrap_or_default();
            Match {
                slot: row.get("slot").map(text),
                when,
                on: row.get("on").map(text),
                pattern: row.get("pattern").map(text),
                params: Box::leak(params.into_boxed_slice()),
                target,
            }
        })
        .collect()
}

#[test]
fn the_inbound_tables_are_the_contracts_rows() {
    assert_eq!(rows("postgres"), postgres::MATCH);
    assert_eq!(rows("trino"), trino::MATCH);
    assert_eq!(rows("postgres-local"), postgres_local::MATCH);
    assert_eq!(rows("datafusion"), datafusion::MATCH);
    assert_eq!(rows("arroyo"), arroyo::MATCH);
}

#[test]
fn the_marks_are_the_contracts() {
    let contract = comun::contract();
    assert_eq!(
        contract["boundary"]["ui-api"]["mark"]["type"].as_str(),
        Some(ui_api::MARK)
    );
    assert_eq!(
        contract["boundary"]["arroyo"]["mark"]["DataflowError.error"].as_str(),
        Some(arroyo::MARK)
    );
}

#[test]
fn the_site_conditions_are_the_contracts() {
    let contract = comun::contract();
    let site: Vec<&str> = contract["boundary"]["lib:tokio_postgres"]["condition"]
        .as_array()
        .expect("condition")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert_eq!(site, ["POSTGRES_CONNECT_FAILED"]);
}

/// G4: the members of the problem are the ui-api `encode` rows, in order: a slot of the standard (not the HTTP status,
/// which is the answer's), or a member of `extensiones`.
#[test]
fn the_members_are_the_contracts_rows_in_order() {
    let contract = comun::contract();
    let mut members: Vec<String> = Vec::new();
    let encode = contract["boundary"]["ui-api"]["encode"].as_table().expect("encode");
    for (_, target) in encode {
        let targets: Vec<&str> = match target.as_array() {
            Some(list) => list.iter().filter_map(|v| v.as_str()).collect(),
            None => vec![target.as_str().expect("a slot")],
        };
        for t in targets.into_iter().filter(|t| *t != "status-http") {
            let member = t.strip_prefix("extensiones.").unwrap_or(t).to_owned();
            if !members.contains(&member) {
                members.push(member);
            }
        }
    }
    let ours: Vec<String> = ui_api::MEMBERS
        .iter()
        .map(|m| format!("{m:?}").to_lowercase())
        .collect();
    assert_eq!(members, ours);
}

/// G2, G3: the budget of Arroyo's line and the media type of a problem.
#[test]
fn the_budget_and_the_media_type_are_the_contracts() {
    let contract = comun::contract();
    let budget = contract["standard"]["arroyo"]["slot"]["DataflowError.error"]["budget"].as_integer();
    assert_eq!(budget, i64::try_from(arroyo::BUDGET).ok());
    assert_eq!(contract["standard"]["rfc9457"]["media"].as_str(), Some(ui_api::MEDIA));
}

/// The `[[boundary.<b>.project]]` rows of the contract, as the generator reads them; `value` turns the slot's TOML
/// value into the table's type.
fn projections<T>(boundary: &str, value: impl Fn(&Item) -> T) -> Vec<Project<T>> {
    let contract = comun::contract();
    let table: &ArrayOfTables = contract["boundary"][boundary]["project"]
        .as_array_of_tables()
        .expect("project rows");
    let leak = |s: &str| -> &'static str { Box::leak(s.to_owned().into_boxed_str()) };
    table
        .iter()
        .map(|row| {
            let (slot, item) = row
                .iter()
                .find(|(k, _)| !["part", "is", "otherwise"].contains(k))
                .expect("a row gives one slot");
            let when = match row.get("is").and_then(Item::as_array) {
                Some(values) => {
                    let values: Vec<Value<'static>> = values
                        .iter()
                        .map(|v| match v.as_integer() {
                            Some(i) => Value::Integer(i),
                            None => Value::Text(leak(v.as_str().expect("text"))),
                        })
                        .collect();
                    When::Is(Box::leak(values.into_boxed_slice()))
                }
                None => When::Otherwise,
            };
            Project {
                slot: leak(slot),
                part: row.get("part").and_then(Item::as_str).map(leak),
                when,
                value: value(item),
            }
        })
        .collect()
}

#[test]
fn the_outbound_tables_are_the_contracts_rows() {
    let text = |i: &Item| -> &'static str { Box::leak(i.as_str().expect("text").to_owned().into_boxed_str()) };
    assert_eq!(
        projections("cli", |i| i.as_integer().expect("integer")),
        metalake_errors_transport::generado::cli::PROJECT
    );
    assert_eq!(projections("iceberg-rest", text), iceberg_rest::PROJECT);
    assert_eq!(projections("arroyo", text), arroyo::PROJECT);
}
