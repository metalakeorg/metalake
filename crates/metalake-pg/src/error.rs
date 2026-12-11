//! The one error of the SDK: a kind that says what to do, the rule the protocol named, and where it came from
//! (ADR 0003 §3.4, §3.6).

use metalake_errors_transport::report::Report;

/// The capsule: what carries an error between layers.
pub type Error = Report;
