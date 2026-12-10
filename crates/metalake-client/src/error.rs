//! Every way a verb fails, as what a person reads and what a program acts on. A face decides how each kind shows: an
//! exit code, an exception.

use metalake_errors_transport::report::Report;

pub type Result<T> = std::result::Result<T, Report>;

/// The capsule: what carries an error between layers.
pub type Error = Report;
