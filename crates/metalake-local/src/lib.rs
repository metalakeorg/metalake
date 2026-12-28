use metalake_errors_transport::report::Report;
mod binaries;
mod cluster;

pub use binaries::{Binaries, MAJOR};
pub use cluster::Cluster;

pub type Error = Report;

pub type Result<T, E = Report> = std::result::Result<T, E>;
