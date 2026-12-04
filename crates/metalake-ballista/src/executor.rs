use std::sync::Arc;

use ballista_core::serde::{BallistaCodec, BallistaLogicalExtensionCodec, BallistaPhysicalExtensionCodec};
use ballista_core::utils::default_config_producer;
use ballista_core::{ConfigProducer, RuntimeProducer};
use datafusion::error::Result;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion_proto::physical_plan::PhysicalExtensionCodec;
use metalake::{Catalog, Storage};
use metalake_datafusion::{MetaLakeOptions, MetaLakePhysicalCodec};

pub struct ExecutorParts {
    pub config_producer: ConfigProducer,
    pub runtime_producer: RuntimeProducer,
    pub codec: BallistaCodec,
    pub physical: Arc<dyn PhysicalExtensionCodec>,
}

pub fn executor(storage: Storage, catalog: Option<Catalog>) -> Result<ExecutorParts> {
    let url = ObjectStoreUrl::parse(storage.base())?;
    let store = storage.store().clone();
    let runtime_producer: RuntimeProducer = Arc::new(move |_| {
        let runtime = RuntimeEnvBuilder::new().build()?;
        runtime.register_object_store(url.as_ref(), store.clone());
        Ok(Arc::new(runtime))
    });
    let mut codec = MetaLakePhysicalCodec::new(storage, Arc::new(BallistaPhysicalExtensionCodec::default()));
    if let Some(catalog) = catalog {
        codec = codec.with_catalog(catalog);
    }
    let physical: Arc<dyn PhysicalExtensionCodec> = Arc::new(codec);
    Ok(ExecutorParts {
        // register MetaLake options or a job's settings are dropped
        config_producer: Arc::new(|| MetaLakeOptions::register(default_config_producer())),
        runtime_producer,
        codec: BallistaCodec::new(Arc::new(BallistaLogicalExtensionCodec::default()), physical.clone()),
        physical,
    })
}
