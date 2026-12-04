use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::error::Result;
use datafusion::execution::context::QueryPlanner;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use metalake_datafusion::{Engine, Measure, MetaLakeOptions, measure};

use crate::address;
use tokio::net::TcpStream;

pub const THRESHOLD: u64 = 1 << 30;

pub const SHUFFLE_THRESHOLD: u64 = 256 << 20;

const REACHABLE_FOR: Duration = Duration::from_secs(30);

const CONNECT_WITHIN: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    Local,
    Cluster,
}

pub fn route(measure: &Measure, options: &MetaLakeOptions) -> (Route, u64) {
    let threshold = match measure.shuffle {
        true => options.engine_shuffle_threshold.unwrap_or(SHUFFLE_THRESHOLD),
        false => options.engine_threshold.unwrap_or(THRESHOLD),
    };
    let route = match measure.scans > 0 && measure.bytes >= threshold {
        true => Route::Cluster,
        false => Route::Local,
    };
    (route, threshold)
}

#[derive(Debug)]
pub struct Router {
    local: Arc<dyn QueryPlanner + Send + Sync>,
    cluster: Arc<dyn QueryPlanner + Send + Sync>,
    scheduler: Scheduler,
}

impl Router {
    pub fn new(
        local: Arc<dyn QueryPlanner + Send + Sync>,
        cluster: Arc<dyn QueryPlanner + Send + Sync>,
        scheduler: &str,
    ) -> Self {
        Self {
            local,
            cluster,
            scheduler: Scheduler::new(scheduler),
        }
    }

    fn options(session: &dyn Session) -> MetaLakeOptions {
        let options = session.config_options().extensions.get::<MetaLakeOptions>();
        options.cloned().unwrap_or_default()
    }

    async fn decide(&self, plan: &Arc<dyn ExecutionPlan>, options: &MetaLakeOptions) -> Result<Route> {
        let measured = measure(plan).await?;
        let (mut route, threshold) = route(&measured, options);
        if route == Route::Cluster && !self.scheduler.reachable().await {
            log::warn!(
                "metalake: the cluster at {} does not answer; running locally",
                self.scheduler
            );
            route = Route::Local;
        }
        log::info!(
            "metalake: {route:?}: {} bytes, {:?} rows, {} scans, shuffle {}, threshold {threshold}",
            measured.bytes,
            measured.rows,
            measured.scans,
            measured.shuffle
        );
        Ok(route)
    }
}

#[async_trait]
impl QueryPlanner for Router {
    async fn create_physical_plan(&self, plan: &LogicalPlan, session: &dyn Session) -> Result<Arc<dyn ExecutionPlan>> {
        let options = Self::options(session);
        match options.engine.unwrap_or(Engine::Auto) {
            Engine::Local => self.local.create_physical_plan(plan, session).await,
            Engine::Cluster => self.cluster.create_physical_plan(plan, session).await,
            Engine::Auto => {
                let local = self.local.create_physical_plan(plan, session).await?;
                match self.decide(&local, &options).await? {
                    Route::Local => Ok(local),
                    Route::Cluster => self.cluster.create_physical_plan(plan, session).await,
                }
            }
        }
    }
}

struct Scheduler {
    address: String,
    last: Mutex<Option<(Instant, bool)>>,
}

impl Scheduler {
    fn new(url: &str) -> Self {
        let address = match address::host_port(url) {
            Ok((host, port)) => format!("{host}:{port}"),
            Err(_) => url.to_string(),
        };
        Self {
            address,
            last: Mutex::default(),
        }
    }

    async fn reachable(&self) -> bool {
        if let Some((at, answer)) = *self.last.lock().expect("an answer is only replaced")
            && at.elapsed() < REACHABLE_FOR
        {
            return answer;
        }
        let answer = matches!(
            tokio::time::timeout(CONNECT_WITHIN, TcpStream::connect(&self.address)).await,
            Ok(Ok(_))
        );
        *self.last.lock().expect("an answer is only replaced") = Some((Instant::now(), answer));
        answer
    }
}

impl fmt::Debug for Scheduler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scheduler").field("address", &self.address).finish()
    }
}

impl fmt::Display for Scheduler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.address)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn measured(bytes: u64, scans: usize, shuffle: bool) -> Measure {
        Measure {
            bytes,
            rows: None,
            scans,
            shuffle,
        }
    }

    #[test]
    fn reads_no_table_runs_locally() {
        let options = MetaLakeOptions {
            engine_threshold: Some(0),
            ..Default::default()
        };
        assert_eq!(route(&measured(0, 0, false), &options).0, Route::Local);
    }

    #[test]
    fn past_the_threshold_goes_to_the_cluster() {
        let options = MetaLakeOptions::default();
        assert_eq!(
            route(&measured(THRESHOLD - 1, 1, false), &options),
            (Route::Local, THRESHOLD)
        );
        assert_eq!(
            route(&measured(THRESHOLD, 1, false), &options),
            (Route::Cluster, THRESHOLD)
        );
    }

    #[test]
    fn a_shuffle_goes_sooner() {
        let options = MetaLakeOptions::default();
        let bytes = 300 << 20;
        assert_eq!(route(&measured(bytes, 2, false), &options).0, Route::Local);
        assert_eq!(
            route(&measured(bytes, 2, true), &options),
            (Route::Cluster, SHUFFLE_THRESHOLD)
        );
    }

    #[test]
    fn options_set_the_thresholds() {
        let options = MetaLakeOptions {
            engine_threshold: Some(10),
            engine_shuffle_threshold: Some(1 << 40),
            ..Default::default()
        };
        assert_eq!(route(&measured(10, 1, false), &options).0, Route::Cluster);
        assert_eq!(route(&measured(1 << 30, 1, true), &options).0, Route::Local);
    }

    #[test]
    fn scheduler_address() {
        assert_eq!(Scheduler::new("df://localhost:50051").address, "localhost:50051");
        assert_eq!(Scheduler::new("df://scheduler").address, "scheduler:50050");
        assert_eq!(Scheduler::new("df://[::1]").address, "[::1]:50050");
    }
}
