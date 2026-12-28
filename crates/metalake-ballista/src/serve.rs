use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use ballista_executor::executor_process::{ExecutorProcessConfig, start_executor_process};
use ballista_scheduler::cluster::BallistaCluster;
use ballista_scheduler::config::SchedulerConfig;
use ballista_scheduler::scheduler_process::start_server;
use datafusion::error::{DataFusionError, Result};
use metalake::environment::{self, storage_options, with_password};
use metalake::{Catalog, CatalogConfig, Storage};
use metalake_datafusion::MetaLake;
use metalake_errors::{
    BallistaStartFailed, Cause, InvalidEngineVariable, MissingEngineVariable, WarehouseNotConfigured,
};
use metalake_errors_transport::{codec::datafusion::tunnel, report::Report};

use crate::{address, executor, scheduler};

const DEFAULT_SCHEDULER_BIND: &str = "0.0.0.0:50050";
const DEFAULT_EXECUTOR_BIND: &str = "0.0.0.0";
const DEFAULT_EXECUTOR_PORT: u16 = 50051;
const DEFAULT_EXECUTOR_GRPC_PORT: u16 = 50052;

pub const SCHEDULER: &str = environment::SCHEDULER;
pub const SCHEDULER_BIND: &str = "METALAKE_SCHEDULER_BIND";
pub const SCHEDULER_HOST: &str = "METALAKE_SCHEDULER_HOST";
pub const WAREHOUSE: &str = "METALAKE_WAREHOUSE";
pub const EXECUTOR_BIND_HOST: &str = "METALAKE_EXECUTOR_BIND";
pub const EXECUTOR_HOST: &str = "METALAKE_EXECUTOR_HOST";
pub const EXECUTOR_PORT: &str = "METALAKE_EXECUTOR_PORT";
pub const EXECUTOR_GRPC_PORT: &str = "METALAKE_EXECUTOR_GRPC_PORT";
pub const EXECUTOR_SLOTS: &str = "METALAKE_EXECUTOR_SLOTS";
pub const EXECUTOR_WORK_DIR: &str = "METALAKE_EXECUTOR_WORK_DIR";

#[derive(Debug, Clone)]
pub struct SchedulerSettings {
    pub catalog: CatalogConfig,
    pub bind: SocketAddr,
    pub host: String,
}

impl SchedulerSettings {
    pub fn from_env() -> Result<Self> {
        let bind = var(SCHEDULER_BIND).unwrap_or_else(|| DEFAULT_SCHEDULER_BIND.into());
        let bind: SocketAddr = parsed(SCHEDULER_BIND, &bind)?;
        Ok(Self {
            catalog: catalog().ok_or_else(|| {
                tunnel(Report::new(
                    MissingEngineVariable::new(("ballista").to_string())
                        .variable(environment::POSTGRES)
                        .usage("scheduler"),
                ))
            })?,
            bind,
            host: var(SCHEDULER_HOST).unwrap_or_else(|| "localhost".into()),
        })
    }
}

#[derive(Debug, Clone)]
pub struct ExecutorSettings {
    pub scheduler: (String, u16),
    pub warehouse: Option<String>,
    pub catalog: Option<CatalogConfig>,
    pub bind_host: String,
    pub host: Option<String>,
    pub port: u16,
    pub grpc_port: u16,
    pub slots: usize,
    pub work_dir: Option<PathBuf>,
}

impl ExecutorSettings {
    pub fn from_env() -> Result<Self> {
        let scheduler = var(SCHEDULER).ok_or_else(|| {
            tunnel(Report::new(
                MissingEngineVariable::new("ballista")
                    .variable(SCHEDULER)
                    .usage("executor"),
            ))
        })?;
        let catalog = catalog();
        let warehouse = var(WAREHOUSE);
        if warehouse.is_none() && catalog.is_none() {
            return Err(tunnel(Report::new(
                MissingEngineVariable::new("ballista")
                    .variable(WAREHOUSE)
                    .usage("executor"),
            )));
        }
        let number = |name: &str, default: usize| match var(name) {
            Some(value) => parsed::<usize>(name, &value),
            None => Ok(default),
        };
        let port = |name: &str, default: u16| match var(name) {
            Some(value) => parsed::<u16>(name, &value),
            None => Ok(default),
        };
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        Ok(Self {
            scheduler: address::host_port(&scheduler)?,
            warehouse,
            catalog,
            bind_host: var(EXECUTOR_BIND_HOST).unwrap_or_else(|| DEFAULT_EXECUTOR_BIND.into()),
            host: var(EXECUTOR_HOST),
            port: port(EXECUTOR_PORT, DEFAULT_EXECUTOR_PORT)?,
            grpc_port: port(EXECUTOR_GRPC_PORT, DEFAULT_EXECUTOR_GRPC_PORT)?,
            slots: number(EXECUTOR_SLOTS, cores)?,
            work_dir: var(EXECUTOR_WORK_DIR).map(PathBuf::from),
        })
    }
}

pub async fn run_scheduler(settings: SchedulerSettings) -> Result<()> {
    let catalog = Catalog::connect(settings.catalog)
        .await
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
    let warehouse = catalog
        .warehouse()
        .ok_or_else(|| {
            tunnel(Report::new(
                WarehouseNotConfigured::new(catalog.schema_name().to_string()).distributed_engine(),
            ))
        })?
        .to_string();
    let storage = storage(&warehouse)?.with_remote(remote(&catalog).await?);
    let lake = MetaLake::new(catalog, storage)
        .await
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
    let parts = scheduler::scheduler(lake)?;
    let mut config = SchedulerConfig::default()
        .with_hostname(settings.host)
        .with_port(settings.bind.port())
        .with_enable_embedded_flight_proxy(true)
        .with_override_config_producer(parts.config_producer)
        .with_override_session_builder(parts.session_builder);
    config.bind_host = settings.bind.ip().to_string();
    config.override_logical_codec = Some(parts.logical);
    config.override_physical_codec = Some(parts.physical);
    let cluster = BallistaCluster::new_from_config(&config).await.map_err(external)?;
    start_server(cluster, settings.bind, Arc::new(config))
        .await
        .map_err(external)
}

pub async fn run_executor(settings: ExecutorSettings) -> Result<()> {
    let catalog = match settings.catalog {
        Some(config) => Some(
            Catalog::connect(config)
                .await
                .map_err(metalake_errors_transport::codec::datafusion::tunnel)?,
        ),
        None => None,
    };
    let warehouse = match (&settings.warehouse, &catalog) {
        (Some(warehouse), _) => warehouse.clone(),
        (None, Some(catalog)) => catalog
            .warehouse()
            .ok_or_else(|| {
                tunnel(Report::new(
                    WarehouseNotConfigured::new(catalog.schema_name()).distributed_engine(),
                ))
            })?
            .to_string(),
        (None, None) => unreachable!("settings name a warehouse or a catalog"),
    };
    let storage = match &catalog {
        Some(catalog) => storage(&warehouse)?.with_remote(remote(catalog).await?),
        None => storage(&warehouse)?,
    };
    let parts = executor::executor(storage, catalog)?;
    let config = ExecutorProcessConfig {
        scheduler_host: settings.scheduler.0,
        scheduler_port: settings.scheduler.1,
        bind_host: settings.bind_host,
        external_host: settings.host,
        port: settings.port,
        grpc_port: settings.grpc_port,
        vcores: settings.slots,
        work_dir: settings.work_dir.map(|d| d.to_string_lossy().into_owned()),
        override_config_producer: Some(parts.config_producer),
        override_runtime_producer: Some(parts.runtime_producer),
        override_physical_codec: Some(parts.physical),
        ..ExecutorProcessConfig::default()
    };
    start_executor_process(Arc::new(config)).await.map_err(external)
}

fn catalog() -> Option<CatalogConfig> {
    let postgres = var(environment::POSTGRES)?;
    let postgres = with_password(&postgres, var(environment::PASSWORD).as_deref());
    let schema = var(environment::SCHEMA).unwrap_or_else(|| environment::DEFAULT_SCHEMA.into());
    Some(CatalogConfig::new(postgres, &schema))
}

fn storage(warehouse: &str) -> Result<Storage> {
    Storage::new(warehouse, storage_options(env::vars_os()))
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)
}

async fn remote(catalog: &Catalog) -> Result<metalake::RemotePaths> {
    catalog
        .remote(Arc::new(environment::EnvResolver))
        .await
        .map_err(metalake_errors_transport::codec::datafusion::tunnel)
}

fn var(name: &str) -> Option<String> {
    env::var(name).ok().filter(|v| !v.is_empty())
}

fn parsed<T: std::str::FromStr>(name: &str, value: &str) -> Result<T>
where
    T::Err: std::fmt::Display,
{
    value.parse().map_err(|e: T::Err| {
        tunnel(Report::new(
            InvalidEngineVariable::new("ballista")
                .variable(name)
                .value(value)
                .cause(metalake_errors::Cause::foreign(e.to_string())),
        ))
    })
}

fn external(e: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    tunnel(Report::new(BallistaStartFailed::new(Cause::of(e))))
}
