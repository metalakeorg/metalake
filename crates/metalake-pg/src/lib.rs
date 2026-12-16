//! The protocol's SDK (ADR 0003 §3.2, §3.6).
//!
//! MetaLake's protocol is the API, and it runs in Postgres: SQL functions installed in every catalog, which lock,
//! check the rules of the format and write. This crate decides nothing. It installs the protocol in Postgres
//! ([`init`], [`migrate`]), calls it with types from wherever it is linked, and translates what it answers: rows
//! into values, refusals into errors that say what to do.
//!
//! No other crate of MetaLake talks to Postgres.

mod calls;
mod entrada;
mod error;
mod install;
mod pool;
pub mod records;
pub mod requirements;
mod seed;
mod session;
mod sources;
pub mod tls;
mod version;
mod window;

pub use calls::{BATCH, Commit, CreateRef, INTERFACE, Merge, Protocol, Prune, Retention, Sweep};
pub use entrada::postgres as from_postgres;
pub use error::Error;
pub use install::{Roles, init, migrate};
pub use pool::{Credential, Listener, Password, Pool, PooledSession, Target};
pub use requirements::check_commit_time;
pub use seed::{DEFAULT_CATALOG, DEFAULT_NAMESPACE, seed};
pub use session::Session;
pub use sources::{quote_ident, render};
pub use version::{
    FORMAT_VERSION, FORMAT_VERSIONS, PROTOCOL_VERSION, Versions, WRITER_VERSION, check_versions, versions, warehouse,
};
pub use window::Window;

pub type Result<T, E = Error> = std::result::Result<T, E>;
