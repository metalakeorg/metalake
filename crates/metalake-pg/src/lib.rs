mod calls;
mod error;
mod install;
mod pool;
pub mod records;
pub mod requirements;
mod session;
mod sources;
pub mod tls;
mod version;

pub use calls::{BATCH, Commit, CreateRef, INTERFACE, Merge, Protocol, Prune, Retention, Sweep};
pub use error::{Error, ErrorKind};
pub use install::{Roles, init, migrate};
pub use pool::{Credential, Listener, Password, Pool, PooledSession, Target};
pub use requirements::check_commit_time;
pub use session::Session;
pub use sources::{quote_ident, render};
pub use version::{
    FORMAT_VERSION, FORMAT_VERSIONS, PROTOCOL_VERSION, Versions, WRITER_VERSION, check_versions, versions, warehouse,
};

pub type Result<T, E = Error> = std::result::Result<T, E>;
