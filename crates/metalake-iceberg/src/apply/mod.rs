//! What a client asks to change, turned into what the protocol commits. Nothing here knows HTTP.

use metalake_errors_transport::report::Report;
pub mod commit;
pub mod create;
pub mod ddl;
pub mod files;
pub mod schema;
pub mod update;

/// The capsule: what carries an error between layers.
pub type Refused = Report;

/// That `on` takes commits: a branch does, a tag does not.
pub fn writable(on: &metalake::Ref) -> Result<(), Refused> {
    match on.kind() {
        "tag" => Err(Refused::new(metalake_errors::IcebergRefReadOnly::new(format!(
            "{} is a tag, which no commit moves: connect to a branch to write",
            on.name()
        )))),
        _ => Ok(()),
    }
}

/// The capsule: what carries an error between layers.
pub type ApplyError = Report;
