//! The rows with a pattern (K16), against the codec: for every example the generator wrote from DataFusion's
//! inventory, the reader picks that row and gives the values the generator found; and DataFusion's own error with
//! that message, through the whole codec, comes back as the row's condition.

#![cfg(feature = "datafusion")]

use datafusion_common::DataFusionError;
use metalake_errors_transport::codec::datafusion;
use metalake_errors_transport::codec::entrada::{Inbound, Target, Value, decide_with};
use metalake_errors_transport::generado::datafusion::{EXAMPLES, MATCH};

/// DataFusion's error of a variant that holds its message.
fn error(variant: &str, message: &str) -> DataFusionError {
    let m = message.to_owned();
    match variant {
        "Plan" => DataFusionError::Plan(m),
        "Execution" => DataFusionError::Execution(m),
        "NotImplemented" => DataFusionError::NotImplemented(m),
        "Configuration" => DataFusionError::Configuration(m),
        "ResourcesExhausted" => DataFusionError::ResourcesExhausted(m),
        other => panic!("a pattern on {other}, which holds no message"),
    }
}

#[test]
fn every_example_is_read_as_the_generator_read_it() {
    assert_ne!(EXAMPLES.len(), 0, "the boundary has examples to read");
    for ex in EXAMPLES {
        let (target, values) = decide_with(&MATCH, |slot| match slot {
            "variantes-propias" => Some(Value::Text(ex.slot)),
            "mensaje" => Some(Value::Text(ex.text)),
            _ => None,
        })
        .unwrap_or_else(|| panic!("row {}: no row holds for {:?}", ex.row, ex.text));
        assert_eq!(target, MATCH[ex.row].target, "row {}: {:?}", ex.row, ex.text);
        let expected: Vec<(&str, String)> = ex.params.iter().map(|(n, v)| (*n, (*v).to_owned())).collect();
        assert_eq!(values, expected, "row {}: {:?}", ex.row, ex.text);
    }
}

#[test]
fn every_example_comes_back_as_its_condition() {
    for ex in EXAMPLES {
        let Target::Condition(condition) = MATCH[ex.row].target else {
            continue;
        };
        let decoded = datafusion::decode(error(ex.slot, ex.text))
            .unwrap_or_else(|e| panic!("row {}: {:?} does not decode: {e:?}", ex.row, ex.text));
        let Inbound::Report(report) = decoded else {
            panic!("row {}: {:?} is no report", ex.row, ex.text);
        };
        assert_eq!(report.condition().name(), condition, "row {}: {:?}", ex.row, ex.text);
        for (name, value) in ex.params {
            assert_eq!(report.param(name).as_deref(), Some(*value), "row {}: {name}", ex.row);
        }
        // DataFusion's text is the cause, where the condition has one (TABLE_NOT_FOUND has none: its table says it).
        let declares_cause = metalake_errors::CATALOG
            .iter()
            .find(|s| s.name == condition.split('.').next().unwrap_or_default())
            .is_some_and(|s| s.params.iter().any(|p| p.name == "cause"));
        if declares_cause {
            assert_eq!(
                report.param("cause").as_deref(),
                Some(error(ex.slot, ex.text).to_string().as_str()),
                "row {}: DataFusion's text is the cause",
                ex.row
            );
        }
    }
}

#[test]
fn an_error_in_a_container_is_read_as_the_error_it_holds() {
    let inner = DataFusionError::Plan("table 'workspace.ventas.no_existe' not found".to_owned());
    let wrapped = DataFusionError::Context("planning".to_owned(), Box::new(inner));
    let Ok(Inbound::Report(report)) = datafusion::decode(wrapped) else {
        panic!("decodes");
    };
    assert_eq!(report.condition().name(), "TABLE_NOT_FOUND");
    assert_eq!(report.param("table").as_deref(), Some("workspace.ventas.no_existe"));
}
