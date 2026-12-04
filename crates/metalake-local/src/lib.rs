mod binaries;
mod cluster;

pub use binaries::{Binaries, MAJOR};
pub use cluster::Cluster;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("Postgres binaries: {0}")]
    Archive(#[from] postgresql_archive::Error),
    #[error("Postgres binaries: {0}")]
    Binaries(String),
    #[error("the lake's Postgres is version {found}, and this metalake runs {MAJOR}")]
    Version { found: String },
    #[error("{what}: {detail}")]
    Failed { what: String, detail: String },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;
