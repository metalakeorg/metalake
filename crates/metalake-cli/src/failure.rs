//! How a failure shows on a command line: one place for the exit codes.

use metalake_client::Error;

use crate::out::Format;

/// How the process ends. A program acts on these, so they do not change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    Failed = 1,
    Usage = 2,
    /// A write that conflicts with another was refused; nothing changed. Writing again is the caller's choice.
    Conflict = 3,
    /// The connection was lost, and a write that was sent may or may not have taken effect.
    Unknown = 4,
}

/// Prints a failure on stderr, so that stdout holds only what was asked for, and answers the process's exit code:
/// the transport's `cli` codec, which gives the [`Exit`] of the condition's kind, and on stderr its problem object for a
/// program, its condition, frames and causes for a person.
pub fn report(error: &Error, format: Option<Format>) -> i32 {
    let json = matches!(format, Some(Format::Json));
    let end = metalake_errors_transport::codec::cli::project(error, json);
    if json {
        eprintln!("{}", end.stderr);
    } else {
        eprint!("{}", end.stderr);
    }
    i32::try_from(end.exit).unwrap_or(Exit::Failed as i32)
}
