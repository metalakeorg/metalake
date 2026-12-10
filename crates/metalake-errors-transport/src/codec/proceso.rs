//! The codec of a child process, written by hand: a failed run back into a report (CT1).

use std::io;

use crate::codec::Undecoded;
use crate::codec::entrada::{Inbound, Value, build, decide, unforeseen};
use crate::generado::{motor_local, postgres_local};

/// How a run of a child process ended badly.
#[derive(Debug)]
pub enum Run<'a> {
    /// It could not be started.
    Unstarted(&'a io::Error),
    /// It ended with an error: its exit code (none when a signal ended it) and what it wrote on stderr.
    Failed {
        /// The exit code.
        code: Option<i32>,
        /// Its stderr.
        stderr: &'a str,
    },
}

/// The report of a failed run.
///
/// What the process wrote is the cause; its exit code has no parameter in the condition, so it stays out (the
/// codec's projection loses it, as `fidelity = "projection"` says).
///
/// # Errors
///
/// [`Undecoded`] when the table names a condition the values do not fill.
pub fn decode(run: &Run<'_>) -> Result<Inbound, Undecoded> {
    let (cause, launch, exit) = match run {
        Run::Unstarted(error) => (error.to_string(), true, None),
        Run::Failed { code, stderr } => (stderr.trim().to_owned(), false, Some(code.map_or(-1, i64::from))),
    };
    let target = decide(&postgres_local::MATCH, |slot| match slot {
        "lanzamiento" if launch => Some(Value::Text(&cause)),
        "estado-de-salida" => exit.map(Value::Integer),
        _ => None,
    })
    .ok_or_else(|| unforeseen("postgres-local"))?;
    build(target, &[("cause", cause.clone())])
}

/// The report of a failed run of an engine that runs here (a child process): its exit code chooses the condition,
/// what it wrote on stderr is the cause, and `engine` names it.
///
/// # Errors
///
/// [`Undecoded`] when the run is one the table does not foresee (an engine that could not start), or the table names
/// a condition the values do not fill.
pub fn engine(run: &Run<'_>, engine: &str) -> Result<Inbound, Undecoded> {
    let (cause, exit) = match run {
        Run::Unstarted(error) => (error.to_string(), None),
        Run::Failed { code, stderr } => (stderr.trim().to_owned(), Some(code.map_or(-1, i64::from))),
    };
    let target = decide(&motor_local::MATCH, |slot| match slot {
        "estado-de-salida" => exit.map(Value::Integer),
        _ => None,
    })
    .ok_or_else(|| unforeseen("motor-local"))?;
    build(target, &[("engine", engine.to_owned()), ("cause", cause)])
}
