// Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.
// Boundary: postgres (medium wire, direction inbound, control both_ours, fidelity lossless).
// Standard: postgres-errorresponse. Discriminator: D, then C.

// What `transport.toml` says of the boundary `postgres`, as data.

use crate::codec::predicado::{Match, Target, Value, When};

/// `[[boundary.postgres.match]]`, in order: the first that holds wins.
pub const MATCH: [Match; 3] = [
    Match {
        slot: Some("C"),
        when: When::Is(&[Value::Text("40001"), Value::Text("40P01")]),
        target: Target::Gap("H4"),
    },
    Match {
        slot: Some("C"),
        when: When::Present(true),
        target: Target::Gap("H4"),
    },
    Match {
        slot: Some("C"),
        when: When::Present(false),
        target: Target::Gap("H5"),
    },
];
