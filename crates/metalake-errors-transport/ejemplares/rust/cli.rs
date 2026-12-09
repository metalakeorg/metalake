// Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.
// Boundary: cli (medium terminal, direction outbound, control both_ours, fidelity lossless).
// Standard: cli-terminal. Discriminator: stderr-json, then salida.

// What `transport.toml` says of the boundary `cli`, as data.

use crate::codec::predicado::{Project, Value, When};

/// `[[boundary.cli.project]]`: for each slot, the first row that holds gives its value.
pub const PROJECT: [Project<i64>; 4] = [
    Project {
        slot: "salida",
        part: Some("condition.kind"),
        when: When::Is(&[Value::Text("failed")]),
        value: 1,
    },
    Project {
        slot: "salida",
        part: Some("condition.kind"),
        when: When::Is(&[Value::Text("usage")]),
        value: 2,
    },
    Project {
        slot: "salida",
        part: Some("condition.kind"),
        when: When::Is(&[Value::Text("conflict")]),
        value: 3,
    },
    Project {
        slot: "salida",
        part: Some("condition.kind"),
        when: When::Is(&[Value::Text("unknown")]),
        value: 4,
    },
];
