use std::fmt::Write as _;

use crate::codec::predicado::value;
use crate::codec::problem;
use crate::generado::cli::PROJECT;
use crate::report::Report;

#[derive(Debug, PartialEq)]
pub struct End {
    pub exit: i64,
    pub stderr: String,
}

#[must_use]
pub fn project(report: &Report, json: bool) -> End {
    let exit = value(&PROJECT, "salida", report);
    let stderr = if json { problem::wire(report) } else { text(report) };
    End { exit, stderr }
}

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
