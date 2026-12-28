use std::sync::Arc;

use ballista_core::ConfigProducer;
use ballista_core::extension::SessionConfigExt;
use ballista_core::serde::{BallistaCodec, BallistaLogicalExtensionCodec, BallistaPhysicalExtensionCodec};
use ballista_scheduler::scheduler_server::SessionBuilder;
use datafusion::error::Result;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionConfig;
use datafusion_proto::logical_plan::LogicalExtensionCodec;
use datafusion_proto::physical_plan::PhysicalExtensionCodec;
use metalake_datafusion::MetaLake;

pub struct SchedulerParts {
    pub session_builder: SessionBuilder,
    pub config_producer: ConfigProducer,
    pub codec: BallistaCodec,
    pub logical: Arc<dyn LogicalExtensionCodec>,
    pub physical: Arc<dyn PhysicalExtensionCodec>,
}

pub fn scheduler(lake: MetaLake) -> Result<SchedulerParts> {
    let base = lake.context()?.state();
    let config = base.config().clone().upgrade_for_ballista();
    let session_builder: SessionBuilder = Arc::new(move |config: SessionConfig| {
        let config = config.with_create_default_catalog_and_schema(false);
        Ok(SessionStateBuilder::new_from_existing(base.clone())
            .with_config(config)
            .build())
    });
    let logical: Arc<dyn LogicalExtensionCodec> =
        Arc::new(lake.logical_codec(Arc::new(BallistaLogicalExtensionCodec::default())));
    let physical: Arc<dyn PhysicalExtensionCodec> =
        Arc::new(lake.physical_codec(Arc::new(BallistaPhysicalExtensionCodec::default())));
    Ok(SchedulerParts {
        session_builder,
        config_producer: Arc::new(move || config.clone()),
        codec: BallistaCodec::new(logical.clone(), physical.clone()),
        logical,
        physical,
    })
}
