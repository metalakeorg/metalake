//! The core's error: the protocol's, as the SDK classified it, or one of the core's own.

use metalake_errors_transport::report::Report;

/// The capsule: what carries an error between layers.
pub type Error = Report;

pub type Result<T, E = Report> = std::result::Result<T, E>;
