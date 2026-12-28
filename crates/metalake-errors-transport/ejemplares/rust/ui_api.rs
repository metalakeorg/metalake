// Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.
// Boundary: ui-api (medium wire, direction outbound, control both_ours, fidelity lossless).
// Standard: rfc9457. Discriminator: type.

// What `transport.toml` says of the boundary `ui-api`, as data.

/// `[boundary.ui-api.mark]`: what `type` begins with.
pub const MARK: &str = "urn:metalake:condition:";

/// `[standard.rfc9457]`: its media type.
pub const MEDIA: &str = "application/problem+json";

/// A member of what the boundary writes: a slot of `rfc9457`, or a member of one of its json slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Member {
    /// `type`: `condition.name`.
    Type,
    /// `detail`: `condition.message`.
    Detail,
    /// `instance`: `instance`.
    Instance,
    /// `condition`: `raw`, `condition.reason`.
    Condition,
    /// `params`: `raw`, `condition.params`.
    Params,
    /// `sqlstate`: `condition.sqlstate`.
    Sqlstate,
    /// `kind`: `condition.kind`.
    Kind,
    /// `retry`: `condition.retry`.
    Retry,
    /// `class`: `condition.class`.
    Class,
    /// `rule`: `condition.rule`.
    Rule,
    /// `hint`: `condition.hint`.
    Hint,
    /// `frames`: `frames.object`, `frames.operation`, `frames.span`, `frames.site`.
    Frames,
    /// `site`: `site`.
    Site,
    /// `causes`: `cause`.
    Causes,
}

/// `[boundary.ui-api.encode]`: the members, in the order of its rows.
pub const MEMBERS: [Member; 14] = [
    Member::Type,
    Member::Detail,
    Member::Instance,
    Member::Condition,
    Member::Params,
    Member::Sqlstate,
    Member::Kind,
    Member::Retry,
    Member::Class,
    Member::Rule,
    Member::Hint,
    Member::Frames,
    Member::Site,
    Member::Causes,
];
