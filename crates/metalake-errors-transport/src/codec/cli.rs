//! The cli codec, written by hand: a report as the end of a command (CT1). Its exit code by its kind; on stderr,
//! for a program, the same problem object the API answers; for a person, the condition, its frames and its causes.

use std::fmt::Write as _;

use crate::codec::predicado::value;
use crate::codec::problem;
use crate::generado::cli::PROJECT;
use crate::report::Report;

/// How a command ends.
#[derive(Debug, PartialEq)]
pub struct End {
    /// The exit code.
    pub exit: i64,
    /// What goes to stderr.
    pub stderr: String,
}

/// The end of a command that failed with this report: `json` for a program, text for a person.
#[must_use]
pub fn project(report: &Report, json: bool) -> End {
    let exit = value(&PROJECT, "salida", report);
    let stderr = if json { problem::wire(report) } else { text(report) };
    End { exit, stderr }
}

/// For a person: `metalake: [NAME] message`, each frame on its line, and each cause below.
fn text(report: &Report) -> String {
    let mut out = String::new();
    for (depth, r) in report.chain().enumerate() {
        let c = r.condition();
        let lead = if depth == 0 { "metalake:" } else { "  caused by:" };
        let _ = writeln!(out, "{lead} [{}] {}", c.name(), c.message());
        for frame in r.frames() {
            let (file, line) = frame.site();
            let _ = writeln!(out, "    {} ({file}:{line})", frame.kind());
        }
    }
    out
}
