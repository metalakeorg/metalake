//! A warning: what goes on without failing, which no condition says, as a condition's message is said: dry, one
//! shape for all, `<source>: <event>[, <name> <value>]…[: <cause>]`, on stderr.

use std::fmt::{Display, Write};

/// Writes the warning `event` of `source`, with its values and, when there is one, the foreign error it comes of.
pub fn warn(source: &str, event: &str, params: &[(&str, String)], cause: Option<&dyn Display>) {
    eprintln!("{}", said(source, event, params, cause));
}

/// The line a warning is.
#[must_use]
pub fn said(source: &str, event: &str, params: &[(&str, String)], cause: Option<&dyn Display>) -> String {
    let mut line = format!("{source}: {event}");
    for (name, value) in params {
        let _ = write!(line, ", {name} {value}");
    }
    if let Some(cause) = cause {
        let _ = write!(line, ": {cause}");
    }
    line
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_shape_of_a_warning() {
        assert_eq!(
            said("metalake-iceberg", "lead lost", &[], None),
            "metalake-iceberg: lead lost"
        );
        let e = "timed out";
        assert_eq!(
            said(
                "metalake ui",
                "browser not opened",
                &[("url", "http://x".to_string())],
                Some(&e)
            ),
            "metalake ui: browser not opened, url http://x: timed out"
        );
    }
}
