// Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.
// Boundary: iceberg-rest (medium wire, direction outbound, control foreign_spec, fidelity projection).
// Standard: iceberg-errormodel. Discriminator: status-http, then type.

// What `transport.toml` says of the boundary `iceberg-rest`, as data.

use crate::codec::predicado::{Project, Value, When};

/// `[[boundary.iceberg-rest.project]]`: for each slot, the first row that holds gives its value.
pub const PROJECT: [Project<&str>; 15] = [
    Project {
        slot: "type",
        part: Some("condition.name"),
        when: When::Is(&[Value::Text("COLUMN_NOT_FOUND")]),
        value: "NotFoundException",
    },
    Project {
        slot: "type",
        part: Some("condition.name"),
        when: When::Is(&[Value::Text("TABLE_NOT_FOUND")]),
        value: "NoSuchTableException",
    },
    Project {
        slot: "type",
        part: Some("condition.name"),
        when: When::Is(&[Value::Text("SCHEMA_NOT_FOUND")]),
        value: "NoSuchNamespaceException",
    },
    Project {
        slot: "type",
        part: Some("condition.name"),
        when: When::Is(&[Value::Text("NAMESPACE_NOT_EMPTY")]),
        value: "NamespaceNotEmptyException",
    },
    Project {
        slot: "type",
        part: Some("condition.name"),
        when: When::Is(&[Value::Text("ICEBERG_ROUTE_NOT_FOUND")]),
        value: "NoSuchEndpointException",
    },
    Project {
        slot: "type",
        part: Some("condition.kind"),
        when: When::Is(&[Value::Text("unknown")]),
        value: "CommitStateUnknownException",
    },
    Project {
        slot: "type",
        part: Some("condition.kind"),
        when: When::Is(&[Value::Text("conflict")]),
        value: "CommitFailedException",
    },
    Project {
        slot: "type",
        part: Some("condition.http"),
        when: When::Is(&[Value::Integer(400)]),
        value: "BadRequestException",
    },
    Project {
        slot: "type",
        part: Some("condition.http"),
        when: When::Is(&[Value::Integer(401)]),
        value: "NotAuthorizedException",
    },
    Project {
        slot: "type",
        part: Some("condition.http"),
        when: When::Is(&[Value::Integer(403)]),
        value: "ForbiddenException",
    },
    Project {
        slot: "type",
        part: Some("condition.http"),
        when: When::Is(&[Value::Integer(404)]),
        value: "NotFoundException",
    },
    Project {
        slot: "type",
        part: Some("condition.http"),
        when: When::Is(&[Value::Integer(409)]),
        value: "AlreadyExistsException",
    },
    Project {
        slot: "type",
        part: Some("condition.http"),
        when: When::Is(&[Value::Integer(501)]),
        value: "UnsupportedOperationException",
    },
    Project {
        slot: "type",
        part: Some("condition.http"),
        when: When::Is(&[Value::Integer(503)]),
        value: "ServiceUnavailableException",
    },
    Project {
        slot: "type",
        part: None,
        when: When::Otherwise,
        value: "ServerErrorException",
    },
];

/// `[boundary.iceberg-rest] loss`: the parts the boundary does not carry.
pub const LOSS: [&str; 12] = [
    "condition.params",
    "condition.sqlstate",
    "condition.retry",
    "condition.class",
    "condition.reason",
    "condition.rule",
    "condition.hint",
    "raw",
    "frames.site",
    "cause",
    "site",
    "instance",
];
