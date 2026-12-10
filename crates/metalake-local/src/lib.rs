//! A Postgres of a lake's own, for a lake on one machine (ADR 0003 §7, C10e). Postgres cannot be embedded: it is a
//! server in processes of its own, so this crate holds what that takes: its binaries and its cluster, inside the lake.
//! The rest of MetaLake gets a connection string, and cannot tell this Postgres from any other.

use metalake_errors_transport::report::Report;
mod binaries;
mod cluster;

pub use binaries::{Binaries, MAJOR};
pub use cluster::Cluster;

/// The capsule: what carries an error between layers.
pub type Error = Report;

pub type Result<T, E = Report> = std::result::Result<T, E>;
