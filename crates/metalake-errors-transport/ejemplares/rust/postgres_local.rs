// Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.
// Boundary: postgres-local (medium process, direction inbound, control ours_only, fidelity projection).
// Standard: proceso-hijo. Discriminator: estado-de-salida, then lanzamiento.

// What `transport.toml` says of the boundary `postgres-local`, as data.

use crate::codec::predicado::{Match, Target, When};

/// `[[boundary.postgres-local.match]]`, in order: the first that holds wins.
pub static MATCH: [Match; 2] = [
    Match {
        slot: Some("lanzamiento"),
        when: When::Present(true),
        on: None,
        pattern: None,
        params: &[],
        target: Target::Condition("POSTGRES_BINARY_RUN_FAILED"),
    },
    Match {
        slot: Some("estado-de-salida"),
        when: When::Present(true),
        on: None,
        pattern: None,
        params: &[],
        target: Target::Condition("POSTGRES_BINARY_RUN_FAILED"),
    },
];
