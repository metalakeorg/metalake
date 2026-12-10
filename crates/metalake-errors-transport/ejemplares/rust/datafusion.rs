// Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.
// Boundary: datafusion (medium tunnel, direction round_trip, control foreign_container, fidelity lossless).
// Standard: datafusion-error. Discriminator: External, then variantes-propias.

// What `transport.toml` says of the boundary `datafusion`, as data.

use crate::codec::predicado::{Match, Target, Value, When};

/// `[[boundary.datafusion.match]]`, in order: the first that holds wins.
pub const MATCH: [Match; 3] = [
    Match {
        slot: Some("variantes-propias"),
        when: When::Is(&[Value::Text("SchemaError::FieldNotFound")]),
        target: Target::Condition("COLUMN_NOT_FOUND"),
    },
    Match {
        slot: Some("variantes-propias"),
        when: When::Is(&[Value::Text("SQL::ParserError")]),
        target: Target::Condition("INVALID_STATEMENT_SYNTAX"),
    },
    Match {
        slot: None,
        when: When::Otherwise,
        target: Target::Condition("DATAFUSION_ERROR"),
    },
];
