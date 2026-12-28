// Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.
// Boundary: postgres (medium wire, direction inbound, control both_ours, fidelity lossless).
// Standard: postgres-errorresponse. Discriminator: D, then C, then n.

// What `transport.toml` says of the boundary `postgres`, as data.

use crate::codec::predicado::{Match, Target, Value, When};

/// `[[boundary.postgres.match]]`, in order: the first that holds wins.
pub static MATCH: [Match; 9] = [
    Match {
        slot: Some("n"),
        when: When::Is(&[Value::Text("ref_name_key")]),
        on: None,
        pattern: None,
        params: &[],
        target: Target::Condition("REF_ALREADY_EXISTS"),
    },
    Match {
        slot: Some("n"),
        when: When::Is(&[Value::Text("namespace_live")]),
        on: None,
        pattern: None,
        params: &[],
        target: Target::Condition("POSTGRES_SERIALIZATION_FAILED"),
    },
    Match {
        slot: Some("C"),
        when: When::Is(&[
            Value::Text("40000"),
            Value::Text("40001"),
            Value::Text("40P01"),
            Value::Text("72000"),
        ]),
        on: None,
        pattern: None,
        params: &[],
        target: Target::Condition("POSTGRES_SERIALIZATION_FAILED"),
    },
    Match {
        slot: Some("C"),
        when: When::Is(&[
            Value::Text("08000"),
            Value::Text("08001"),
            Value::Text("08003"),
            Value::Text("08004"),
            Value::Text("08006"),
            Value::Text("08007"),
            Value::Text("08P01"),
            Value::Text("40003"),
            Value::Text("57P01"),
            Value::Text("57P02"),
            Value::Text("57P04"),
            Value::Text("57P05"),
        ]),
        on: None,
        pattern: None,
        params: &[],
        target: Target::Condition("POSTGRES_CONNECTION_LOST"),
    },
    Match {
        slot: Some("C"),
        when: When::Is(&[
            Value::Text("28000"),
            Value::Text("28P01"),
            Value::Text("3D000"),
            Value::Text("57P03"),
        ]),
        on: None,
        pattern: None,
        params: &[],
        target: Target::Condition("POSTGRES_CONNECT_FAILED"),
    },
    Match {
        slot: Some("C"),
        when: When::Is(&[
            Value::Text("53000"),
            Value::Text("53100"),
            Value::Text("53200"),
            Value::Text("53300"),
            Value::Text("53400"),
        ]),
        on: None,
        pattern: None,
        params: &[],
        target: Target::Condition("RESOURCES_EXHAUSTED"),
    },
    Match {
        slot: Some("C"),
        when: When::Is(&[Value::Text("42501")]),
        on: None,
        pattern: None,
        params: &[],
        target: Target::Condition("PERMISSION_DENIED"),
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
