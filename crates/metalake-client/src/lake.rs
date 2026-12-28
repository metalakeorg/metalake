use std::collections::BTreeMap;
use std::env;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use metalake::environment::{self, has_password, storage_options, without_password};
use metalake::{Auth, Catalog, CatalogConfig, RemotePaths, Storage};
use metalake_errors::{
    AmbiguousPostgresCredential, CannotUseCloudCredentialOnLocalPostgres, Cause, EngineAlreadyExists,
    InternalErrorClient, InvalidLakeFile, InvalidLakePath, InvalidWarehousePath, LakeFileAlreadyExists,
    LakeFileNotFound, LakeFileParseFailed, LakeFileReadFailed, LakeFileWriteFailed, LakeNotFound,
    LocalPostgresNotFound, MissingWarehouse, UnexpectedConnectionStringCredential, WarehouseNotConfigured,
    WarehouseProbeFailed,
};
use metalake_local::{Binaries, Cluster};
use serde::{Deserialize, Serialize};
use url::Url;

use crate::credentials::{Credential, CredentialValue, Credentials, TomlResolver};
use crate::engine::{EngineConfig, Engines, check_engine_name};
use crate::{Error, Result};

const FILE: &str = "metalake.toml";
const SCHEMA: &str = environment::DEFAULT_SCHEMA;
const CLUSTER: &str = "postgres";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Location {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    postgres: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    local: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    schema: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    scheduler: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    auth: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    engines: Engines,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    credentials: Credentials,
    #[serde(skip)]
    directory: Option<PathBuf>,
}

impl Location {
    fn schema(&self) -> &str {
        self.schema.as_deref().unwrap_or(SCHEMA)
    }

    fn scheduler(&self) -> Option<String> {
        let named = || env::var(environment::SCHEDULER).ok().filter(|s| !s.is_empty());
        self.scheduler.clone().or_else(named)
    }

    fn auth(&self) -> Result<Auth> {
        Ok(self.auth.as_deref().map(Auth::parse).transpose()?.unwrap_or_default())
    }

    fn auth_of_env() -> Option<String> {
        env::var(environment::POSTGRES_AUTH).ok().filter(|a| !a.is_empty())
    }

    fn identity(&self) -> String {
        match (&self.local, &self.postgres) {
            (Some(local), _) => format!("local:{}", local.display()),
            (None, Some(postgres)) => format!("catalog:{}", without_password(postgres)),
            (None, None) => String::new(),
        }
    }

    fn stop_server(&self) -> Result<bool> {
        crate::server::stop(&self.identity(), self.schema())
    }

    fn config(&self, connections: Option<usize>) -> Result<CatalogConfig> {
        let auth = self.auth()?;
        let connection = match (&self.postgres, &self.local, auth) {
            (Some(postgres), None, Auth::Password) => with_password(postgres),
            (Some(_), None, auth) if env::var_os(environment::PASSWORD).is_some() => {
                return Err(Error::new(AmbiguousPostgresCredential::new(auth.name())));
            }
            (Some(postgres), None, _) => postgres.clone(),
            (None, Some(_), Auth::Password) => self.cluster()?.ensure()?,
            (None, Some(_), auth) => {
                return Err(Error::new(CannotUseCloudCredentialOnLocalPostgres::new(
                    self.directory
                        .as_deref()
                        .map(|d| d.display().to_string())
                        .unwrap_or_default(),
                    auth.name(),
                )));
            }
            _ => return Err(Error::new(InvalidLakeFile::new(FILE).ambiguous_postgres())),
        };
        let mut config = CatalogConfig::new(connection, self.schema()).auth(auth);
        if self.local.is_some() {
            config.recovery = Duration::ZERO;
        }
        if let Some(connections) = connections {
            config.connections = connections;
        }
        Ok(config)
    }

    async fn install(&self, warehouse: String, connections: Option<usize>) -> Result<Catalog> {
        check_warehouse(&warehouse).await?;
        if let Some(local) = &self.local {
            Cluster::init(local, Binaries::find()?)?;
        }
        Catalog::init(self.config(connections)?.warehouse(warehouse), None).await
    }

    fn cluster(&self) -> Result<Cluster> {
        let local = self.local.as_ref().ok_or_else(|| {
            let missing = LocalPostgresNotFound::new();
            Error::new(match self.directory.as_deref() {
                Some(directory) => missing.lake(directory.display().to_string()),
                None => missing,
            })
        })?;
        Cluster::open(local, Binaries::find()?)
    }

    fn find(dir: Option<&Path>) -> Result<Self> {
        if let Some(dir) = dir {
            return Self::read(
                &std::path::absolute(dir)
                    .map_err(|_e| {
                        metalake_errors_transport::report::Report::new(metalake_errors::InvalidLakePath::new(
                            dir.display().to_string(),
                        ))
                    })?
                    .join(FILE),
            );
        }
        if let Ok(postgres) = env::var(environment::POSTGRES) {
            let schema = env::var(environment::SCHEMA).ok();
            return Ok(Self {
                postgres: Some(postgres),
                local: None,
                schema,
                scheduler: None,
                auth: Self::auth_of_env(),
                engines: Engines::new(),
                credentials: Credentials::new(),
                directory: None,
            });
        }
        let here = env::current_dir().map_err(|_e| {
            metalake_errors_transport::report::Report::new(metalake_errors::InvalidLakePath::new(".".to_string()))
        })?;
        match here.ancestors().map(|d| d.join(FILE)).find(|f| f.is_file()) {
            Some(file) => Self::read(&file),
            None => Err(Error::new(LakeNotFound::new(here.display().to_string()).search())),
        }
    }

    fn named(target: Option<&str>, schema: Option<&str>) -> Result<Self> {
        let mut location = match target {
            None => Self::find(None)?,
            Some(postgres) if is_postgres(postgres) => Self {
                postgres: Some(postgres.to_string()),
                local: None,
                schema: None,
                scheduler: None,
                auth: Self::auth_of_env(),
                engines: Engines::new(),
                credentials: Credentials::new(),
                directory: None,
            },
            Some(directory) => {
                let directory = std::path::absolute(directory).map_err(|_e| {
                    metalake_errors_transport::report::Report::new(metalake_errors::InvalidLakePath::new(
                        directory.to_string(),
                    ))
                })?;
                match (directory.join(FILE), directory.join(CLUSTER)) {
                    (file, _) if file.is_file() => Self::read(&file)?,
                    (_, cluster) if cluster.is_dir() => Self {
                        postgres: None,
                        local: Some(directory),
                        schema: None,
                        scheduler: None,
                        auth: None,
                        engines: Engines::new(),
                        credentials: Credentials::new(),
                        directory: None,
                    },
                    _ => {
                        return Err(Error::new(
                            LakeNotFound::new(directory.display().to_string())
                                .path(directory.display().to_string())
                                .at_path(),
                        ));
                    }
                }
            }
        };
        location.schema = schema.map(str::to_string).or(location.schema);
        Ok(location)
    }

    fn read(file: &Path) -> Result<Self> {
        let text = fs::read_to_string(file)
            .map_err(|e| Error::new(LakeFileReadFailed::new(file.display().to_string(), Cause::of(e))))?;
        let mut location: Self = toml::from_str(&text)
            .map_err(|e| Error::new(LakeFileParseFailed::new(file.display().to_string(), Cause::of(e))))?;
        let directory = file.parent().unwrap_or(Path::new("."));
        location.local = location.local.map(|local| within(directory, &local));
        location.directory = Some(std::path::absolute(directory).map_err(|_e| {
            metalake_errors_transport::report::Report::new(metalake_errors::InvalidLakePath::new(
                directory.display().to_string(),
            ))
        })?);
        Ok(location)
    }
}

fn edit_engines<T>(file: &Path, edit: impl FnOnce(&mut toml_edit::Table) -> Result<T>) -> Result<T> {
    edit_section(file, "engines", edit)
}

fn edit_section<T>(file: &Path, key: &str, edit: impl FnOnce(&mut toml_edit::Table) -> Result<T>) -> Result<T> {
    let text = fs::read_to_string(file)
        .map_err(|e| Error::new(LakeFileReadFailed::new(file.display().to_string(), Cause::of(e))))?;
    let mut document: toml_edit::DocumentMut = text
        .parse()
        .map_err(|e| Error::new(LakeFileParseFailed::new(file.display().to_string(), Cause::of(e))))?;
    let engines = document
        .entry(key)
        .or_insert_with(|| {
            let mut table = toml_edit::Table::new();
            table.set_implicit(true);
            toml_edit::Item::Table(table)
        })
        .as_table_mut()
        .ok_or_else(|| {
            Error::new(
                InvalidLakeFile::new(file.display().to_string())
                    .file(file.display().to_string())
                    .malformed_engines(),
            )
        })?;
    let answer = edit(engines)?;
    let written = file.with_extension("toml.writing");
    fs::write(&written, document.to_string()).map_err(|e| Error::new(LakeFileWriteFailed::new(Cause::of(e))))?;
    fs::rename(&written, file).map_err(|e| Error::new(LakeFileWriteFailed::new(Cause::of(e))))?;
    Ok(answer)
}

fn engine_table(config: &EngineConfig) -> toml_edit::Table {
    let mut table = toml_edit::Table::new();
    table["type"] = toml_edit::value(config.kind.name());
    table["url"] = toml_edit::value(&config.url);
    for (key, value) in [
        ("user", &config.user),
        ("token_env", &config.token_env),
        ("password_env", &config.password_env),
        ("catalog", &config.catalog),
        ("lake_url", &config.lake_url),
    ] {
        if let Some(value) = value {
            table[key] = toml_edit::value(value);
        }
    }
    if let Some(mode) = config.mode {
        table["mode"] = toml_edit::value(mode.name());
    }
    table
}

#[derive(Debug, Clone)]
pub struct LakeFile {
    path: PathBuf,
}

impl LakeFile {
    pub fn find(dir: Option<&Path>) -> Result<Self> {
        let location = Location::find(dir)?;
        let directory = location
            .directory
            .ok_or_else(|| Error::new(LakeFileNotFound::new(FILE)))?;
        Ok(Self {
            path: directory.join(FILE),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn engines(&self) -> Result<Engines> {
        Ok(Location::read(&self.path)?.engines)
    }

    pub fn add_engine(&self, name: &str, config: &EngineConfig, replace: bool) -> Result<()> {
        add_engine_in(&self.path, name, config, replace)
    }

    pub fn remove_engine(&self, name: &str) -> Result<()> {
        remove_engine_in(&self.path, name)
    }

    pub fn engine(&self, name: &str) -> Result<crate::Remote> {
        crate::Remote::new(name, &named_engine(self.engines()?, name)?)
    }

    pub fn credentials(&self) -> Result<Credentials> {
        Ok(Location::read(&self.path)?.credentials)
    }

    pub fn add_credential(&self, name: &str, options: &Credential) -> Result<()> {
        edit_section(&self.path, "credentials", |credentials| {
            let mut table = toml_edit::Table::new();
            for (key, value) in options {
                table[key.as_str()] = match value {
                    CredentialValue::Given(value) => toml_edit::value(value),
                    CredentialValue::Env { env } => {
                        let mut inline = toml_edit::InlineTable::new();
                        inline.insert("env", env.as_str().into());
                        toml_edit::value(inline)
                    }
                };
            }
            credentials.insert(name, toml_edit::Item::Table(table));
            Ok(())
        })
    }

    pub fn remove_credential(&self, name: &str) -> Result<()> {
        edit_section(&self.path, "credentials", |credentials| {
            credentials.remove(name);
            Ok(())
        })
    }
}

pub(crate) fn named_engine(mut engines: Engines, name: &str) -> Result<EngineConfig> {
    engines.remove(name).ok_or_else(|| {
        Error::new(crate::engine::engine_not_found(
            name,
            engines.keys().map(|name| name.to_string()).collect(),
        ))
    })
}

fn add_engine_in(file: &Path, name: &str, config: &EngineConfig, replace: bool) -> Result<()> {
    check_engine_name(name)?;
    config.validate()?;
    edit_engines(file, |engines| {
        if engines.contains_key(name) && !replace {
            return Err(Error::new(EngineAlreadyExists::new(name)));
        }
        engines.insert(name, toml_edit::Item::Table(engine_table(config)));
        Ok(())
    })
}

fn remove_engine_in(file: &Path, name: &str) -> Result<()> {
    edit_engines(file, |engines| match engines.remove(name) {
        Some(_) => Ok(()),
        None => Err(Error::new(crate::engine::engine_not_found(
            name,
            engines.iter().map(|(name, _)| name.to_string()).collect(),
        ))),
    })
}

#[derive(Debug, Clone)]
pub struct Lake {
    pub catalog: Catalog,
    location: Location,
    remote: RemotePaths,
    resolver: std::sync::Arc<dyn metalake::CredentialResolver>,
}

impl Lake {
    pub const ONE_COMMAND: Option<usize> = Some(4);

    pub fn scheduler(&self) -> Option<String> {
        self.location.scheduler()
    }

    pub fn with_scheduler(mut self, url: impl Into<String>) -> Self {
        self.location.scheduler = Some(url.into());
        self
    }

    fn file(&self) -> Result<PathBuf> {
        let directory = self
            .location
            .directory
            .as_ref()
            .ok_or_else(|| Error::new(LakeFileNotFound::new(FILE)))?;
        Ok(directory.join(FILE))
    }

    pub fn engines(&self) -> Result<Engines> {
        match self.location.directory {
            Some(_) => Ok(Location::read(&self.file()?)?.engines),
            None => Ok(Engines::new()),
        }
    }

    pub fn engine_config(&self, name: &str) -> Result<EngineConfig> {
        named_engine(self.engines()?, name)
    }

    pub fn engine(&self, name: &str) -> Result<crate::Remote> {
        crate::Remote::new(name, &self.engine_config(name)?)
    }

    pub fn add_engine(&self, name: &str, config: &EngineConfig, replace: bool) -> Result<()> {
        add_engine_in(&self.file()?, name, config, replace)
    }

    pub fn remove_engine(&self, name: &str) -> Result<()> {
        remove_engine_in(&self.file()?, name)
    }

    pub fn credentials(&self) -> Result<Credentials> {
        LakeFile { path: self.file()? }.credentials()
    }

    pub fn add_credential(&self, name: &str, options: &Credential) -> Result<()> {
        LakeFile { path: self.file()? }.add_credential(name, options)
    }

    pub fn remove_credential(&self, name: &str) -> Result<()> {
        LakeFile { path: self.file()? }.remove_credential(name)
    }

    async fn reached(catalog: Catalog, location: Location) -> Result<Self> {
        let resolver = Self::resolver_of(&location);
        let remote = RemotePaths::new(resolver.clone());
        remote.set(catalog.remote_paths().await?);
        Ok(Self {
            catalog,
            location,
            remote,
            resolver,
        })
    }

    pub async fn resolving(mut self, resolver: std::sync::Arc<dyn metalake::CredentialResolver>) -> Result<Self> {
        let remote = RemotePaths::new(resolver.clone());
        remote.set(self.catalog.remote_paths().await?);
        self.remote = remote;
        self.resolver = resolver;
        Ok(self)
    }

    pub fn credential_resolver(&self) -> std::sync::Arc<dyn metalake::CredentialResolver> {
        self.resolver.clone()
    }

    fn resolver_of(location: &Location) -> std::sync::Arc<dyn metalake::CredentialResolver> {
        match &location.directory {
            Some(directory) => std::sync::Arc::new(TomlResolver::of_file(directory.join(FILE))),
            None => std::sync::Arc::new(metalake::environment::EnvResolver),
        }
    }

    pub async fn reload_remote_paths(&self) -> Result<()> {
        self.remote.set(self.catalog.remote_paths().await?);
        Ok(())
    }

    pub async fn open(dir: Option<&Path>) -> Result<Self> {
        let location = Location::find(dir)?;
        let catalog = Catalog::connect(location.config(Self::ONE_COMMAND)?).await?;
        Self::reached(catalog, location).await
    }

    pub async fn connect(target: Option<&str>, schema: Option<&str>) -> Result<Self> {
        let location = Location::named(target, schema)?;
        let catalog = Catalog::connect(location.config(None)?).await?;
        Self::reached(catalog, location).await
    }

    pub fn stop(dir: Option<&Path>) -> Result<PathBuf> {
        Self::stop_at(Location::find(dir)?)
    }

    pub fn stop_server(dir: Option<&Path>) -> Result<bool> {
        Location::find(dir)?.stop_server()
    }

    pub fn stop_named(target: Option<&str>) -> Result<PathBuf> {
        Self::stop_at(Location::named(target, None)?)
    }

    fn stop_at(location: Location) -> Result<PathBuf> {
        let cluster = location.cluster()?;
        location.stop_server()?;
        cluster.stop()?;
        Ok(location.local.expect("a cluster has a directory"))
    }

    pub async fn migrate(dir: Option<&Path>) -> Result<(Self, Option<i64>)> {
        Self::migrate_at(Location::find(dir)?, Self::ONE_COMMAND).await
    }

    pub async fn migrate_named(target: Option<&str>, schema: Option<&str>) -> Result<(Self, Option<i64>)> {
        Self::migrate_at(Location::named(target, schema)?, None).await
    }

    async fn migrate_at(location: Location, connections: Option<usize>) -> Result<(Self, Option<i64>)> {
        let config = location.config(connections)?;
        let format_migration = Catalog::migrate(&config).await?;
        let catalog = Catalog::connect(config).await?;
        Ok((Self::reached(catalog, location).await?, format_migration))
    }

    pub async fn init(catalog: &str, warehouse: Option<&str>, schema: Option<&str>) -> Result<Self> {
        Self::init_with(catalog, warehouse, schema, Auth::Password).await
    }

    pub async fn init_with(catalog: &str, warehouse: Option<&str>, schema: Option<&str>, auth: Auth) -> Result<Self> {
        if is_postgres(catalog) {
            return Self::create_with(catalog, warehouse, schema, None, None, auth).await;
        }
        if auth != Auth::Password {
            return Err(Error::new(CannotUseCloudCredentialOnLocalPostgres::new(
                catalog,
                auth.name(),
            )));
        }
        let path = std::path::absolute(catalog).map_err(|_e| {
            metalake_errors_transport::report::Report::new(metalake_errors::InvalidLakePath::new(catalog.to_string()))
        })?;
        let (Some(parent), Some(name)) = (path.parent(), path.file_name().and_then(|n| n.to_str())) else {
            return Err(Error::new(
                InvalidLakePath::new(path.display().to_string()).catalog(catalog),
            ));
        };
        Self::create(name, warehouse, schema, Some(parent), None).await
    }

    pub async fn create(
        catalog: &str,
        warehouse: Option<&str>,
        schema: Option<&str>,
        dir: Option<&Path>,
        connections: Option<usize>,
    ) -> Result<Self> {
        Self::create_with(catalog, warehouse, schema, dir, connections, Auth::Password).await
    }

    pub async fn create_with(
        catalog: &str,
        warehouse: Option<&str>,
        schema: Option<&str>,
        dir: Option<&Path>,
        connections: Option<usize>,
        auth: Auth,
    ) -> Result<Self> {
        if has_password(catalog) {
            return Err(Error::new(UnexpectedConnectionStringCredential::new("password")));
        }
        let dir = dir.unwrap_or(Path::new("."));
        let own = !is_postgres(catalog);
        let warehouse = match warehouse {
            Some(warehouse) => warehouse_url(warehouse)?,
            None if own => {
                let data = dir.join(catalog).join("data");
                warehouse_url(&data.to_string_lossy())?
            }
            None => return Err(Error::new(MissingWarehouse::new())),
        };
        let mut location = Location {
            postgres: (!own).then(|| catalog.to_string()),
            local: own.then(|| PathBuf::from(catalog)),
            schema: schema.filter(|s| *s != SCHEMA).map(str::to_string),
            scheduler: None,
            auth: (auth != Auth::Password).then(|| auth.name().to_string()),
            engines: Engines::new(),
            credentials: Credentials::new(),
            directory: None,
        };
        location.auth()?;
        if own && auth != Auth::Password {
            return Err(Error::new(CannotUseCloudCredentialOnLocalPostgres::new(
                dir.display().to_string().to_string(),
                auth.name(),
            )));
        }
        fs::create_dir_all(dir).map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::LakeFileWriteFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })?;
        let file = dir.join(FILE);
        let text =
            toml::to_string(&location).map_err(|_| Error::new(InternalErrorClient::state_file_serialize_failed()))?;
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&file)
            .and_then(|mut f| f.write_all(text.as_bytes()))
            .map_err(|e| match e.kind() {
                ErrorKind::AlreadyExists => {
                    Error::new(LakeFileAlreadyExists::new(FILE, file.display().to_string().to_string()))
                }
                _ => Error::new(LakeFileWriteFailed::new(Cause::of(e))),
            })?;
        location.local = location.local.map(|local| within(dir, &local));
        location.directory = Some(std::path::absolute(dir).map_err(|_e| {
            metalake_errors_transport::report::Report::new(metalake_errors::InvalidLakePath::new(
                dir.display().to_string(),
            ))
        })?);
        let catalog = match location.install(warehouse, connections).await {
            Ok(catalog) => catalog,
            Err(e) => {
                fs::remove_file(&file).map_err(|e| {
                    metalake_errors_transport::report::Report::new(metalake_errors::LakeFileWriteFailed::new(
                        metalake_errors::Cause::of(e),
                    ))
                })?;
                return Err(e);
            }
        };
        catalog.seed().await?;
        Self::reached(catalog, location).await
    }

    pub fn close(&self) {
        self.catalog.close();
    }

    pub fn storage(&self) -> Result<Storage> {
        let warehouse = self.catalog.warehouse().ok_or_else(|| {
            Error::new(WarehouseNotConfigured::new(
                self.location.schema.clone().unwrap_or_default(),
            ))
        })?;
        Ok(Storage::new(warehouse, storage_options(env::vars_os()))?.with_remote(self.remote.clone()))
    }

    pub fn schema(&self) -> &str {
        self.location.schema()
    }

    pub fn directory(&self) -> Option<&Path> {
        self.location.directory.as_deref()
    }

    pub fn ui_port(&self) -> u16 {
        crate::server::port_in(crate::server::UI_PORTS, &self.identity(), self.schema())
    }

    pub(crate) fn identity(&self) -> String {
        self.location.identity()
    }

    pub(crate) fn warehouse(&self) -> Result<String> {
        self.catalog.warehouse().map(str::to_string).ok_or_else(|| {
            Error::new(WarehouseNotConfigured::new(
                self.location.schema.clone().unwrap_or_default(),
            ))
        })
    }

    pub fn catalog_postgres(&self) -> Result<String> {
        Ok(self.location.config(None)?.postgres)
    }

    pub fn catalog_auth(&self) -> Result<Auth> {
        self.location.auth()
    }

    pub fn postgres(&self) -> Option<String> {
        self.location.postgres.as_deref().map(without_password)
    }

    pub fn local(&self) -> Option<&Path> {
        self.location.local.as_deref()
    }
}

async fn check_warehouse(warehouse: &str) -> Result<()> {
    let failed = |e: metalake::Error| Error::new(WarehouseProbeFailed::new(warehouse, Cause::of(e)));
    let storage = Storage::new(warehouse, storage_options(env::vars_os())).map_err(failed)?;
    let probe = format!(
        "{}/.metalake-{}",
        warehouse.trim_end_matches('/'),
        uuid::Uuid::new_v4().simple()
    );
    storage.put(&probe, Vec::new().into()).await.map_err(failed)?;
    storage.delete(&probe).await.map_err(failed)
}

fn within(directory: &Path, local: &Path) -> PathBuf {
    directory.join(local).components().collect()
}

fn warehouse_url(warehouse: &str) -> Result<String> {
    if let Ok(url) = Url::parse(warehouse)
        && url.scheme().len() > 1
    {
        return Ok(warehouse.to_string());
    }
    fs::create_dir_all(warehouse).map_err(|_e| {
        metalake_errors_transport::report::Report::new(metalake_errors::InvalidWarehousePath::new(
            warehouse.to_string(),
        ))
    })?;
    let path: PathBuf = std::path::absolute(warehouse).map_err(|_e| {
        metalake_errors_transport::report::Report::new(metalake_errors::InvalidLakePath::new(warehouse.to_string()))
    })?;
    let url = Url::from_directory_path(&path)
        .map_err(|()| Error::new(InvalidWarehousePath::new(path.display().to_string())))?;
    Ok(url.to_string())
}

fn is_postgres(catalog: &str) -> bool {
    environment::is_url(catalog) || catalog.contains('=')
}

fn with_password(postgres: &str) -> String {
    environment::with_password(postgres, env::var(environment::PASSWORD).ok().as_deref())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_relative_and_absolute() {
        let name = format!("lake-identity-{}", uuid::Uuid::new_v4().simple());
        fs::create_dir_all(&name).unwrap();
        fs::write(Path::new(&name).join(FILE), "local = \"lake\"\n").unwrap();
        let relative = Location::find(Some(Path::new(&name))).unwrap();
        let absolute = Location::find(Some(&std::path::absolute(&name).unwrap())).unwrap();
        let dotted = Location::find(Some(&Path::new(&name).join("."))).unwrap();
        fs::remove_dir_all(&name).unwrap();
        assert!(
            Path::new(&relative.identity()["local:".len()..]).is_absolute(),
            "{}",
            relative.identity()
        );
        assert_eq!(relative.identity(), absolute.identity());
        assert_eq!(dotted.identity(), absolute.identity());
    }

    #[test]
    fn config_file_omits_defaults() {
        let plain = Location {
            postgres: Some("postgresql://host/db".into()),
            local: None,
            schema: None,
            scheduler: None,
            auth: None,
            engines: Engines::new(),
            credentials: Credentials::new(),
            directory: None,
        };
        assert_eq!(
            toml::to_string(&plain).unwrap(),
            "postgres = \"postgresql://host/db\"\n"
        );
        let named = Location {
            postgres: Some("host=h".into()),
            local: None,
            schema: Some("other".into()),
            scheduler: None,
            auth: Some("aws-iam".into()),
            engines: Engines::new(),
            credentials: Credentials::new(),
            directory: None,
        };
        let own = Location {
            postgres: None,
            local: Some("./lake".into()),
            schema: None,
            scheduler: None,
            auth: None,
            engines: Engines::new(),
            credentials: Credentials::new(),
            directory: None,
        };
        assert!(toml::to_string(&named).unwrap().contains("auth = \"aws-iam\"\n"));
        assert_eq!(named.auth().unwrap(), Auth::AwsIam);
        let unknown = Location {
            auth: Some("kerberos".into()),
            ..named.clone()
        };
        assert!(unknown.config(None).is_err(), "an auth no client knows is refused");
        let own_in_cloud = Location {
            auth: Some("gcp-iam".into()),
            ..own.clone()
        };
        let refused = own_in_cloud.config(None).unwrap_err();
        let r = &refused;
        assert_eq!(r.condition().name(), "CANNOT_USE_CLOUD_CREDENTIAL_ON_LOCAL_POSTGRES");
        assert_eq!(r.param("credential").as_deref(), Some("gcp-iam"));
        assert_eq!(toml::to_string(&own).unwrap(), "local = \"./lake\"\n");
        assert!(is_postgres("postgresql://h/db") && is_postgres("host=h user=u"));
        assert!(!is_postgres("./lake") && !is_postgres(r"C:\lake"));
        assert_eq!(
            toml::from_str::<Location>(&toml::to_string(&named).unwrap()).unwrap(),
            named
        );
        assert_eq!(plain.schema(), SCHEMA);
        assert!(toml::from_str::<Location>("postgres = 'h'\nwarehouse = 's3://b'\n").is_err());
    }

    #[test]
    fn location_forms() {
        let postgres = Location::named(Some("postgresql://u@h/db"), Some("other")).unwrap();
        assert_eq!(postgres.postgres.as_deref(), Some("postgresql://u@h/db"));
        assert_eq!(postgres.schema(), "other");

        let dir = env::temp_dir().join(format!("metalake-named-{}", std::process::id()));
        let own = dir.join("lake");
        fs::create_dir_all(own.join(CLUSTER)).unwrap();
        let found = Location::named(own.to_str(), None).unwrap();
        assert_eq!(found.local.as_deref(), Some(own.as_path()));
        assert_eq!(found.schema(), SCHEMA);

        let empty = dir.join("empty");
        fs::create_dir_all(&empty).unwrap();
        let refused = Location::named(empty.to_str(), None).unwrap_err();
        let r = &refused;
        assert_eq!(r.condition().name(), "LAKE_NOT_FOUND.AT_PATH");
        assert_eq!(r.param("lake").as_deref(), empty.to_str());

        fs::write(dir.join(FILE), "local = \"./lake\"\nschema = \"named\"\n").unwrap();
        let from_file = Location::named(dir.to_str(), None).unwrap();
        assert_eq!(from_file.local.as_deref(), Some(own.as_path()));
        assert_eq!(from_file.schema(), "named");
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn warehouse_url_forms() {
        assert_eq!(warehouse_url("s3://bucket/prefix").unwrap(), "s3://bucket/prefix");
        let dir = env::temp_dir().join(format!("metalake-warehouse-{}", std::process::id()));
        let url = warehouse_url(dir.to_str().unwrap()).unwrap();
        assert!(url.starts_with("file:///") && url.ends_with('/'), "{url}");
        assert!(dir.is_dir());
        fs::remove_dir(dir).unwrap();
    }

    fn trino(url: &str) -> EngineConfig {
        EngineConfig {
            kind: crate::EngineKind::Trino,
            url: url.into(),
            user: Some("ana".into()),
            token_env: Some("TRINO_TOKEN".into()),
            password_env: None,
            catalog: None,
            lake_url: None,
            mode: None,
        }
    }

    #[test]
    fn engines_are_named_in_the_file_and_the_rest_is_kept() {
        let dir = std::env::temp_dir().join(format!("engines_{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let file = dir.join(FILE);
        let written = "# the lake of the team
postgres = \"postgresql://a@h/db\"
warehouse = \"gs://b/lake\"
";
        fs::write(
            &file,
            written.replace(
                "warehouse = \"gs://b/lake\"
",
                "",
            ),
        )
        .unwrap();

        add_engine_in(&file, "trino_prod", &trino("https://trino.example:8443"), false).unwrap();
        let read = Location::read(&file).unwrap();
        assert_eq!(
            read.engines.get("trino_prod"),
            Some(&trino("https://trino.example:8443"))
        );
        let text = fs::read_to_string(&file).unwrap();
        assert!(
            text.starts_with(
                "# the lake of the team
postgres"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "[engines.trino_prod]
"
            ),
            "{text}"
        );
        assert!(
            !text.contains(
                "[engines]
"
            ),
            "no empty header: {text}"
        );

        let taken = add_engine_in(&file, "trino_prod", &trino("https://other:8443"), false).unwrap_err();
        let r = &taken;
        assert_eq!(r.condition().name(), "ENGINE_ALREADY_EXISTS");
        assert_eq!(r.param("engine").as_deref(), Some("trino_prod"));
        add_engine_in(&file, "trino_prod", &trino("https://other:8443"), true).unwrap();
        assert_eq!(
            Location::read(&file).unwrap().engines["trino_prod"].url,
            "https://other:8443"
        );

        assert!(add_engine_in(&file, "Bad-Name", &trino("https://x"), false).is_err());
        assert!(add_engine_in(&file, "t", &trino("ftp://x"), false).is_err());

        remove_engine_in(&file, "trino_prod").unwrap();
        assert!(Location::read(&file).unwrap().engines.is_empty());
        assert!(remove_engine_in(&file, "trino_prod").is_err());
        assert!(!dir.join("metalake.toml.writing").exists());
        let _ = fs::remove_dir_all(dir);
    }
}
