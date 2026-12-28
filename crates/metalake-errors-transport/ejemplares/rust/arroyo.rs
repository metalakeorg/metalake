// Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.
// Boundary: arroyo (medium process, direction inbound, control both_ours, fidelity lossless).
// Standard: arroyo. Discriminator: DataflowError.error, then log.

// What `transport.toml` says of the boundary `arroyo`, as data.

use crate::codec::predicado::{Match, Project, Target, Value, When};

/// `[boundary.arroyo.mark]`: what `DataflowError.error` begins with.
pub const MARK: &str = "metalake-raw ";

/// The `budget` of `DataflowError.error`, in bytes: beyond it, the codec leaves parts out whole (R6).
pub const BUDGET: usize = 8192;

/// `[[boundary.arroyo.match]]`, in order: the first that holds wins.
pub static MATCH: [Match; 1] = [Match {
    slot: None,
    when: When::Otherwise,
    on: None,
    pattern: None,
    params: &[],
    target: Target::Condition("PIPELINE_ENGINE_FAILED"),
}];

/// `[[boundary.arroyo.project]]`: for each slot, the first row that holds gives its value.
pub const PROJECT: [Project<&str>; 5] = [
    Project {
        slot: "DataflowError.domain",
        part: Some("condition.class"),
        when: When::Is(&[Value::Text("internal")]),
        value: "Internal",
    },
    Project {
        slot: "DataflowError.domain",
        part: Some("condition.kind"),
        when: When::Is(&[Value::Text("usage")]),
        value: "User",
    },
    Project {
        slot: "DataflowError.domain",
        part: None,
        when: When::Otherwise,
        value: "External",
    },
    Project {
        slot: "DataflowError.retry",
        part: Some("condition.retry"),
        when: When::Is(&[Value::Text("never")]),
        value: "NoRetry",
    },
    Project {
        slot: "DataflowError.retry",
        part: None,
        when: When::Otherwise,
        value: "WithBackoff",
    },
];
