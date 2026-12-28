// Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.
// Boundary: trino (medium wire, direction inbound, control foreign_spec, fidelity projection).
// Standard: http-cliente. Discriminator: cuerpo, then status-http.

// What `transport.toml` says of the boundary `trino`, as data.

use crate::codec::predicado::{Match, Target, Value, When};

/// `[[boundary.trino.match]]`, in order: the first that holds wins.
pub static MATCH: [Match; 3] = [
    Match {
        slot: Some("status-http"),
        when: When::Is(&[Value::Integer(401), Value::Integer(403)]),
        on: None,
        pattern: None,
        params: &[],
        target: Target::Condition("ENGINE_ACCESS_DENIED"),
    },
    Match {
        slot: Some("status-http"),
        when: When::Present(false),
        on: None,
        pattern: None,
        params: &[],
        target: Target::Condition("ENGINE_UNAVAILABLE"),
    },
    Match {
        slot: None,
        when: When::Otherwise,
        on: None,
        pattern: None,
        params: &[],
        target: Target::Condition("ENGINE_STATEMENT_FAILED"),
    },
];
