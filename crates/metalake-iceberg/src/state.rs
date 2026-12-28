use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use metalake::{Auth, Catalog, CatalogConfig, Error, Ref, Result, Storage, Table};
use metalake_errors::WarehouseNotConfigured;
use uuid::Uuid;

use crate::footers::{Footers, Job, QUEUE};
use crate::generations::Generations;
use crate::load::load;
use crate::materialize::Materializer;
use crate::prune::{PRUNE_EVERY, prune};
use crate::vend::azure::Azure;
use crate::vend::gcs::Gcs;
use crate::vend::s3::S3;
use crate::vend::{Minter, Vendor};

const FOOTERS_DRAIN: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
pub struct State {
    catalog: Catalog,
    main: Ref,
    footers: Footers,
    materializer: Option<Materializer>,
    pruned: Arc<Mutex<HashMap<Uuid, Instant>>>,
    generations: Generations,
    vendor: Vendor,
    sessions: Arc<Mutex<HashMap<String, String>>>,
}

const RECOVERY: Duration = Duration::from_secs(30);

impl State {
    pub async fn connect(postgres: &str, schema: &str) -> Result<Self> {
        Self::connect_with(postgres, schema, Auth::Password).await
    }

    pub async fn connect_with(postgres: &str, schema: &str, auth: Auth) -> Result<Self> {
        let config = CatalogConfig::new(postgres, schema).auth(auth).recovery(RECOVERY);
        let catalog = Catalog::connect(config).await?;
        let main = catalog.branch("main").await?;
        let keeper = catalog.clone();
        let footers = Footers::start(QUEUE, move |job: Job| {
            let catalog = keeper.clone();
            async move {
                let storage = warehouse(&catalog).map_err(|e| e.to_string())?;
                let maintenance = catalog.maintenance();
                let kept = maintenance.keep_footers(job.table_id, job.files, &storage).await;
                kept.map_err(|e| e.to_string())
            }
        });
        let remote = catalog.remote(Arc::new(metalake::environment::EnvResolver)).await?;
        Ok(Self {
            catalog,
            main,
            footers,
            materializer: None,
            pruned: Arc::default(),
            sessions: Arc::default(),
            generations: Generations::default(),
            vendor: stores().with_remote(remote),
        })
    }

    pub fn vending(mut self, scheme: &str, minter: std::sync::Arc<dyn Minter>) -> Self {
        self.vendor = self.vendor.with(scheme, minter);
        self
    }

    pub async fn resolving(mut self, resolver: Arc<dyn metalake::CredentialResolver>) -> Result<Self> {
        let remote = self.catalog.remote(resolver).await?;
        self.vendor = self.vendor.with_remote(remote);
        Ok(self)
    }

    pub fn remote_minting(mut self, minter: crate::vend::RemoteMinter) -> Self {
        self.vendor = self.vendor.with_remote_minter(minter);
        self
    }

    pub(crate) fn vendor(&self) -> &Vendor {
        &self.vendor
    }

    pub fn materializing(mut self) -> Self {
        let serving = self.clone();
        let load = move |table: uuid::Uuid| {
            let state = serving.clone();
            async move {
                let table = state.main().table_with_id(table).await?;
                load(&state, state.main(), &table).await.map(|_| ())
            }
        };
        self.materializer = Some(Materializer::start(self.catalog.clone(), load));
        self
    }

    pub(crate) fn generations(&self) -> &Generations {
        &self.generations
    }

    pub(crate) fn prune_later(&self, table: &Table, kept: Vec<i64>) {
        let now = Instant::now();
        {
            let mut pruned = self.pruned.lock().expect("not poisoned");
            if pruned
                .get(&table.id())
                .is_some_and(|at| now.duration_since(*at) < PRUNE_EVERY)
            {
                return;
            }
            pruned.insert(table.id(), now);
        }
        let (catalog, id, location) = (self.catalog.clone(), table.id(), table.location().to_string());
        tokio::spawn(async move {
            let pruned = async {
                let storage = warehouse(&catalog)?;
                let grace = catalog.collect_grace().await?;
                prune(&storage, &location, &kept, grace).await
            };
            if let Err(e) = pruned.await {
                metalake_errors_transport::warning::warn(
                    "metalake-iceberg",
                    "pruning failed",
                    &[("table", id.to_string())],
                    Some(&e),
                );
            }
        });
    }

    pub(crate) fn wake_materializer(&self) {
        if let Some(materializer) = &self.materializer {
            materializer.wake();
        }
    }

    pub(crate) fn footers(&self) -> &Footers {
        &self.footers
    }

    pub(crate) fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub(crate) async fn named(&self, name: &str) -> Result<Ref> {
        match self.catalog.branch(name).await {
            Err(e) if e.is("REF_NOT_FOUND") => self.catalog.tag(name).await,
            found => found,
        }
    }

    pub(crate) fn storage(&self) -> Result<Storage> {
        warehouse(&self.catalog)
    }

    pub(crate) fn main(&self) -> &Ref {
        &self.main
    }

    pub(crate) fn follow(&self, id: &str, on: &str) {
        let mut sessions = self.sessions.lock().expect("not poisoned");
        sessions.insert(id.to_string(), on.to_string());
    }

    pub(crate) fn session(&self, id: &str) -> Option<String> {
        self.sessions.lock().expect("not poisoned").get(id).cloned()
    }

    pub(crate) async fn close(&self) {
        if let Some(materializer) = &self.materializer {
            materializer.stop().await;
        }
        self.footers.stop(FOOTERS_DRAIN).await;
        self.catalog.close();
    }
}

fn stores() -> Vendor {
    let s3: Arc<dyn Minter> = Arc::new(S3::from_env());
    let azure: Arc<dyn Minter> = Arc::new(Azure::from_env());
    let gcs: Arc<dyn Minter> = Arc::new(Gcs::from_env());
    let vendor = Vendor::default().with("s3", s3.clone()).with("s3a", s3).with("gs", gcs);
    ["abfs", "abfss", "az", "azure"]
        .into_iter()
        .fold(vendor, |vendor, scheme| vendor.with(scheme, azure.clone()))
}

fn warehouse(catalog: &Catalog) -> Result<Storage> {
    const CREDENTIALS: [&str; 3] = ["AWS_", "GOOGLE_", "AZURE_"];
    let warehouse = catalog
        .warehouse()
        .ok_or_else(|| Error::new(WarehouseNotConfigured::new(catalog.schema_name().to_string())))?;
    let options =
        std::env::vars_os().filter_map(|(key, value)| Some((key.into_string().ok()?, value.into_string().ok()?)));
    let options = options
        .filter(|(key, _)| CREDENTIALS.iter().any(|prefix| key.starts_with(prefix)))
        .map(|(key, value)| (key.to_ascii_lowercase(), value));
    Storage::new(warehouse, options)
}
