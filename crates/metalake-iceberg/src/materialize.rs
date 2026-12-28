pub(crate) mod plan;

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::FutureExt;
use metalake::{Catalog, FeedCursor, Lead, Result};
use tokio::sync::{Notify, watch};
use tokio::task::{JoinHandle, JoinSet};
use uuid::Uuid;

use crate::project::metadata::ICEBERG_METADATA;
use plan::Plan;

pub(crate) const LEAD: &str = "materialize";
const STANDBY: Duration = Duration::from_secs(30);
const FEED_BATCH: usize = 1000;
pub(crate) const DRAIN: Duration = Duration::from_secs(10);
const BEHIND: Duration = Duration::from_secs(10);

type Loaded = (Uuid, std::result::Result<(), String>, Duration);

#[derive(Debug, Clone)]
pub(crate) struct Materializer {
    stop: watch::Sender<bool>,
    bell: Arc<Notify>,
    worker: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl Materializer {
    pub(crate) fn start<L, F>(catalog: Catalog, load: L) -> Self
    where
        L: Fn(Uuid) -> F + Clone + Send + Sync + 'static,
        F: Future<Output = Result<()>> + Send + 'static,
    {
        let (stop, stopped) = watch::channel(false);
        let bell = Arc::new(Notify::new());
        let worker = tokio::spawn(run(catalog, load, stopped, bell.clone()));
        Self {
            stop,
            bell,
            worker: Arc::new(Mutex::new(Some(worker))),
        }
    }

    pub(crate) fn wake(&self) {
        self.bell.notify_one();
    }

    pub(crate) async fn stop(&self) {
        let _ = self.stop.send(true);
        let worker = self.worker.lock().expect("not poisoned").take();
        if let Some(worker) = worker
            && tokio::time::timeout(DRAIN + Duration::from_secs(1), worker)
                .await
                .is_err()
        {
            metalake_errors_transport::warning::warn("metalake-iceberg", "loads running at stop", &[], None);
        }
    }
}

enum Ended {
    Stopped,
    Lost,
}

async fn run<L, F>(catalog: Catalog, load: L, mut stop: watch::Receiver<bool>, bell: Arc<Notify>)
where
    L: Fn(Uuid) -> F + Clone + Send + Sync + 'static,
    F: Future<Output = Result<()>> + Send + 'static,
{
    loop {
        if *stop.borrow() {
            return;
        }
        let lead = match catalog.lead(LEAD).await {
            Ok(Some(lead)) => lead,
            Ok(None) => {
                if stopped_within(&mut stop, STANDBY).await {
                    return;
                }
                continue;
            }
            Err(e) => {
                metalake_errors_transport::warning::warn("metalake-iceberg", "lead not tried", &[], Some(&e));
                if stopped_within(&mut stop, STANDBY).await {
                    return;
                }
                continue;
            }
        };
        match leading(&catalog, &load, &lead, &mut stop, &bell).await {
            Ended::Stopped => {
                let _ = lead.release().await;
                return;
            }
            Ended::Lost => metalake_errors_transport::warning::warn("metalake-iceberg", "lead lost", &[], None),
        }
    }
}

async fn stopped_within(stop: &mut watch::Receiver<bool>, wait: Duration) -> bool {
    tokio::select! {
        changed = stop.changed() => changed.is_err() || *stop.borrow(),
        () = tokio::time::sleep(wait) => false,
    }
}

async fn leading<L, F>(
    catalog: &Catalog,
    load: &L,
    lead: &Lead,
    stop: &mut watch::Receiver<bool>,
    bell: &Notify,
) -> Ended
where
    L: Fn(Uuid) -> F + Clone + Send + Sync + 'static,
    F: Future<Output = Result<()>> + Send + 'static,
{
    let mut plan = Plan::default();
    let mut cursor = None;
    let mut loads: JoinSet<Loaded> = JoinSet::new();
    let mut look_at = Instant::now();
    loop {
        let now = Instant::now();
        if now >= look_at {
            if !lead.held().await {
                loads.abort_all();
                return Ended::Lost;
            }
            if let Err(e) = look(catalog, &mut plan, &mut cursor).await {
                metalake_errors_transport::warning::warn("metalake-iceberg", "feed not read", &[], Some(&e));
            }
            look_at = Instant::now() + plan.pause();
        }
        for table in plan.start(Instant::now()) {
            let load = load.clone();
            loads.spawn(async move {
                let started = Instant::now();
                let loaded = match AssertUnwindSafe(load(table)).catch_unwind().await {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(e)) => Err(e.to_string()),
                    Err(_) => Err("it panicked".to_string()),
                };
                (table, loaded, started.elapsed())
            });
        }
        let wake = plan.wake_at().map_or(look_at, |at| at.min(look_at));
        tokio::select! {
            changed = stop.changed() => {
                if changed.is_err() || *stop.borrow() {
                    drain(&mut loads).await;
                    return Ended::Stopped;
                }
            }
            Some(done) = loads.join_next() => {
                if let Ok(loaded) = done {
                    report(&mut plan, loaded, Instant::now());
                }
            }
            () = bell.notified() => {
                plan.woken();
                look_at = Instant::now();
            }
            () = tokio::time::sleep_until(tokio::time::Instant::from_std(wake)) => {}
        }
    }
}

fn report(plan: &mut Plan, (table, loaded, took): Loaded, now: Instant) {
    let lag = plan.lag(table, now).unwrap_or_default();
    let ms = took.as_millis();
    match (plan.done(table, loaded.is_ok(), now), loaded) {
        (_, Err(e)) => {
            let at = [
                ("table", table.to_string()),
                ("took", format!("{ms} ms")),
                ("behind", format!("{:.1} s", lag.as_secs_f64())),
            ];
            metalake_errors_transport::warning::warn("metalake-iceberg", "materializing failed", &at, Some(&e));
        }
        (Some(lag), Ok(())) if lag >= BEHIND => {
            let at = [
                ("table", table.to_string()),
                ("took", format!("{ms} ms")),
                ("behind", format!("{:.1} s", lag.as_secs_f64())),
            ];
            metalake_errors_transport::warning::warn("metalake-iceberg", "materialized behind", &at, None);
        }
        _ => {}
    }
}

async fn drain(loads: &mut JoinSet<Loaded>) {
    let finished = tokio::time::timeout(DRAIN, async { while loads.join_next().await.is_some() {} }).await;
    if finished.is_err() {
        loads.abort_all();
    }
}

async fn look(catalog: &Catalog, plan: &mut Plan, cursor: &mut Option<FeedCursor>) -> Result<()> {
    let Some(at) = cursor.as_mut().filter(|_| plan.any_marked()) else {
        let start = catalog.feed_start().await?;
        let marked = catalog.tables_with_property(ICEBERG_METADATA, "on-commit").await?;
        *cursor = (!marked.is_empty()).then_some(start);
        plan.marked(marked, Instant::now());
        return Ok(());
    };
    loop {
        let commits = catalog.feed(at, FEED_BATCH).await?;
        let Some(last) = commits.last() else {
            plan.committed(&[], Instant::now());
            return Ok(());
        };
        plan.marked(
            catalog.tables_with_property(ICEBERG_METADATA, "on-commit").await?,
            Instant::now(),
        );
        let seqs: Vec<i64> = commits.iter().map(|c| c.commit_seq).collect();
        let touched: Vec<(i32, Uuid)> = catalog
            .commit_tables(&seqs)
            .await?
            .into_iter()
            .map(|(_, ref_id, table)| (ref_id, table))
            .collect();
        plan.committed(&touched, Instant::now());
        *at = at.after(last);
        if commits.len() < FEED_BATCH {
            return Ok(());
        }
    }
}
