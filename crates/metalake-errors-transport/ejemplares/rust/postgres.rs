// Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.
// Boundary: postgres (medium wire, direction inbound, control both_ours, fidelity lossless).
// Standard: postgres-errorresponse. Discriminator: D, then C.

// What `transport.toml` says of the boundary `postgres`, as data.

use crate::codec::predicado::{Match, Target, Value, When};

/// `[[boundary.postgres.match]]`, in order: the first that holds wins.
pub static MATCH: [Match; 3] = [
    Match {
        slot: Some("C"),
        when: When::Is(&[Value::Text("40001"), Value::Text("40P01")]),
        on: None,
        pattern: None,
        params: &[],
        target: Target::Condition("POSTGRES_SERIALIZATION_FAILED"),
    },
    Match {
        slot: Some("C"),
        when: When::Present(true),
        on: None,
        pattern: None,
        params: &[],
        target: Target::Condition("POSTGRES_ERROR"),
    },
    Match {
        slot: Some("C"),
        when: When::Present(false),
        on: None,
        pattern: None,
        params: &[],
        target: Target::Condition("POSTGRES_CONNECTION_LOST"),
    },
];
