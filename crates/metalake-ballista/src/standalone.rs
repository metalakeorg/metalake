use std::ops::Deref;
use std::time::Duration;

use ballista_core::registry::BallistaFunctionRegistry;
use ballista_core::serde::protobuf::scheduler_grpc_client::SchedulerGrpcClient;
use ballista_executor::new_standalone_executor_from_builder;
use ballista_scheduler::standalone::new_standalone_scheduler_with_builder;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use metalake::{Catalog, Storage};
use metalake_datafusion::MetaLake;
use metalake_errors::{BallistaStartFailed, Cause};
use metalake_errors_transport::{codec::datafusion::tunnel, report::Report};
use tokio::runtime::Runtime;

use crate::{client, executor, scheduler};

const SLOTS: usize = 4;

pub struct Standalone {
    session: SessionContext,
    scheduler: String,
    _servers: Servers,
}

struct Servers(Option<Runtime>);

impl Drop for Servers {
    fn drop(&mut self) {
        if let Some(servers) = self.0.take() {
            servers.shutdown_background();
        }
    }
}

impl Standalone {
    pub fn scheduler(&self) -> &str {
        &self.scheduler
    }
}

impl Deref for Standalone {
    type Target = SessionContext;

    fn deref(&self) -> &SessionContext {
        &self.session
    }
}

pub async fn standalone(
    client: &MetaLake,
    scheduler: MetaLake,
    executor: Storage,
    writes: Option<Catalog>,
) -> Result<Standalone> {
    let servers = Servers(Some(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("metalake-standalone")
            .enable_all()
            .build()
            .map_err(external)?,
    ));
    let scheduler_parts = scheduler::scheduler(scheduler)?;
    let executor_parts = executor::executor(executor, writes)?;
    let started = servers.0.as_ref().expect("just built").spawn(async move {
        let address = new_standalone_scheduler_with_builder(
            scheduler_parts.session_builder,
            scheduler_parts.config_producer,
            scheduler_parts.codec,
        )
        .await
        .map_err(external)?;
        let url = format!("http://localhost:{}", address.port());
        let grpc = loop {
            match SchedulerGrpcClient::connect(url.clone()).await {
                Ok(grpc) => break grpc,
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        };
        new_standalone_executor_from_builder(
            grpc,
            SLOTS,
            executor_parts.config_producer,
            executor_parts.runtime_producer,
            executor_parts.codec,
            BallistaFunctionRegistry::default(),
        )
        .await
        .map_err(external)?;
        Ok::<_, DataFusionError>(address)
    });
    let address = match started.await {
        Ok(address) => address?,
        Err(e) => return Err(external(e)),
    };
    let scheduler = format!("df://localhost:{}", address.port());
    let session = client::session(client, &scheduler).await?;
    Ok(Standalone {
        session,
        scheduler,
        _servers: servers,
    })
}

fn external(e: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    tunnel(Report::new(BallistaStartFailed::new(Cause::of(e))))
}
