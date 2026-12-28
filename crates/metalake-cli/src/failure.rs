use metalake_client::Error;

use crate::out::Format;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    Failed = 1,
    Usage = 2,
    Conflict = 3,
    Unknown = 4,
}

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
