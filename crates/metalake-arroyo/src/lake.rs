//! What the source and the sink open in each subtask: the catalog, the table on its branch, and the store of its files;
//! and how the core's errors reach Arroyo, by what to do about them.

use arroyo_rpc::errors::{DataflowError, ErrorDomain, RetryHint};
use metalake::environment;
use metalake::{Catalog, CatalogConfig, Ref, Storage, Table};

use crate::config::{MetaLakeProfile, MetaLakeTable};

/// Connections a subtask's catalog pool holds.
const CONNECTIONS: usize = 2;

/// A table on its branch, as one subtask reaches it.
pub struct Lake {
    pub catalog: Catalog,
    pub branch: Ref,
    pub table: Table,
    pub storage: Storage,
}

impl Lake {
    pub async fn open(profile: &MetaLakeProfile, at: &MetaLakeTable) -> Result<Self, DataflowError> {
        let name = at.qualified_name();
        let config = catalog_config(profile, CONNECTIONS).map_err(|e| option(&name, "catalog.postgres", e))?;
        let catalog = Catalog::connect(config).await.map_err(|e| core(&name, e))?;
        let branch = catalog.branch(&at.branch).await.map_err(|e| core(&name, e))?;
        let namespace: Vec<&str> = at.namespace.iter().map(String::as_str).collect();
        let table = branch.table(&namespace, &at.table).await.map_err(|e| core(&name, e))?;
        let options = profile
            .storage
            .iter()
            .map(|(k, v)| {
                v.sub_env_vars()
                    .map(|v| (k.clone(), v))
                    .map_err(|e| option(&name, &format!("storage.{k}"), e))
            })
            .collect::<Result<Vec<(String, String)>, DataflowError>>()?;
        // A table registered from under a remote path reads its files there, with the credential the environment
        // gives it (EnvResolver); what the table writes is under its location.
        let remote = catalog
            .remote(std::sync::Arc::new(environment::EnvResolver))
            .await
            .map_err(|e| core(&name, e))?;
        let storage = Storage::new(table.location(), options)
            .map_err(|e| core(&name, e))?
            .with_remote(remote);
        Ok(Self {
            catalog,
            branch,
            table,
            storage,
        })
    }

    /// The table as its branch has it now, for a commit that reads it.
    pub async fn latest_table(&self) -> metalake::Result<Table> {
        let namespace: Vec<&str> = self.table.namespace().iter().map(String::as_str).collect();
        self.branch.table(&namespace, self.table.name()).await
    }
}

/// How a worker reaches the profile's catalog: its connection string, its schema, and the way it signs in, with a pool of
/// `connections`.
pub fn catalog_config(profile: &MetaLakeProfile, connections: usize) -> anyhow::Result<CatalogConfig> {
    let mut config = CatalogConfig::new(postgres_of(profile)?, &profile.schema).auth(profile.auth()?);
    config.connections = connections;
    Ok(config)
}

/// The catalog's connection string, its `{{ VAR }}` read from the environment, with `PGPASSWORD` as a client adds it:
/// the driver does not read the password from the environment by itself.
pub fn postgres_of(profile: &MetaLakeProfile) -> anyhow::Result<String> {
    let postgres = profile.postgres.sub_env_vars()?;
    let password = std::env::var(environment::PASSWORD).ok();
    Ok(environment::with_password(&postgres, password.as_deref()))
}

/// A core error as Arroyo takes it: the transport's arroyo codec gives its domain and its retry, by its condition (R4),
/// and its text, the message then the line with the capsule, which MetaLake reads back from Arroyo's log.
pub fn core(table: &str, e: metalake::Error) -> DataflowError {
    let said = metalake_errors_transport::codec::arroyo::encode(&e);
    let domain = match said.domain {
        "User" => ErrorDomain::User,
        "Internal" => ErrorDomain::Internal,
        _ => ErrorDomain::External,
    };
    let retry = match said.retry {
        "NoRetry" => RetryHint::NoRetry,
        _ => RetryHint::WithBackoff,
    };
    DataflowError::ConnectorError {
        domain,
        retry,
        error: format!("{table}: {}", said.error),
        source: Some(e.into()),
    }
}

/// An option of the connector that does not resolve: its condition, as a core error. A condition the error holds already
/// (the catalog's auth, a time) is the one that reaches Arroyo.
pub fn option(table: &str, name: &str, e: anyhow::Error) -> DataflowError {
    match e.downcast::<metalake::Error>() {
        Ok(report) => core(table, report),
        Err(e) => core(
            table,
            metalake::Error::new(
                metalake_errors::InvalidConnectorOption::new(name)
                    .cause(metalake_errors::Cause::foreign(e.to_string())),
            ),
        ),
    }
}
