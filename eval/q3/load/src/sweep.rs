//! A sweep: steps of rising offered rate, each an open loop of Poisson arrivals, until two steps in a row fail the
//! ceiling's rule. Latency runs from an arrival's scheduled time, so time queued in the generator, waiting for one of
//! the pool's connections, counts.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use base64::Engine;
use hdrhistogram::Histogram;
use hdrhistogram::serialization::{Serializer, V2DeflateSerializer};
use metalake::{Catalog, Ref};
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::Error;
use crate::arrivals::{Arrivals, ladder, stream_seed};
use crate::lake::{self, Target};
use crate::picker::Picker;
use crate::probe::Probe;
use crate::rule;

pub struct Config {
    pub curve: char,
    pub sweep: u32,
    pub seed: u64,
    pub start_rate: f64,
    pub factor: f64,
    pub cap: f64,
    pub warmup: Duration,
    pub settle: Duration,
    pub measure: Duration,
    pub drain: Duration,
    pub slo_ms: u64,
    pub max_pending: usize,
    pub connections: usize,
}

/// What one operation does, by curve.
pub enum Load {
    Plan { lo: i64, hi: i64, expected: BTreeSet<String> },
    Distinct { targets: Vec<Target>, picker: Picker },
    Hot { target: Target },
}

struct Ctx {
    catalog: Catalog,
    main: Ref,
    load: Load,
}

impl Ctx {
    async fn run(&self) -> Result<(), String> {
        match &self.load {
            Load::Plan { lo, hi, expected } => lake::plan(&self.catalog, &self.main, *lo, *hi, expected).await,
            Load::Distinct { targets, picker } => {
                let i = picker.take().ok_or("no free table")?;
                let result = lake::commit(&self.main, &targets[i]).await.map(|_| ());
                picker.release(i);
                result
            }
            Load::Hot { target } => lake::commit(&self.main, target).await.map(|_| ()),
        }
    }
}

/// The measured window's operations, as they finish.
struct Stats {
    latency: Histogram<u64>,
    served: u64,
    completed: u64,
    errors: BTreeMap<String, u64>,
    closed: bool,
}

fn error_key(e: &str) -> String {
    // Errors are counted by their kind: the message up to its first detail, at most 120 characters.
    e.split(['\n', '(']).next().unwrap_or(e).trim().chars().take(120).collect()
}

/// How long a step waits, after its drain, for what a saturated window left running: the next step starts on an empty
/// queue, its pool and tables free.
const BACKLOG: Duration = Duration::from_secs(300);

/// One step at `rate`: `settle` unmeasured, then `measure` measured, then up to `drain` for the measured window's
/// operations to finish. With no measured window it only warms.
async fn step(ctx: &Arc<Ctx>, probe: &Arc<Probe>, cfg: &Config, k: u32, rate: f64, settle: Duration, measure: Duration)
    -> Result<Value, Error> {
    let stats = Arc::new(std::sync::Mutex::new(Stats {
        latency: Histogram::new_with_bounds(1, 60_000_000, 3)?,
        served: 0,
        completed: 0,
        errors: BTreeMap::new(),
        closed: false,
    }));
    let pending = Arc::new(AtomicUsize::new(0));
    let lake_start = probe.lake_rows().await?;
    let start = Instant::now() + Duration::from_millis(50);
    let (win_start, win_end) = (start + settle, start + settle + measure);
    let grace = win_end + Duration::from_secs(1);
    let window = if measure.is_zero() {
        None
    } else {
        let probe = probe.clone();
        Some(tokio::spawn(async move {
            tokio::time::sleep_until(win_start).await;
            let first = probe.begin().await?;
            tokio::time::sleep_until(win_end).await;
            probe.end(first).await
        }))
    };
    // The arrivals are issued from a thread of their own, never behind the operations' tasks: it sleeps to just before
    // each arrival, then spins to it, and hands the operation to the runtime.
    let issuer = {
        let (ctx, stats, pending, runtime) = (ctx.clone(), stats.clone(), pending.clone(), tokio::runtime::Handle::current());
        let (start, win_start, win_end) = (start.into_std(), win_start.into_std(), win_end.into_std());
        let (seed, max_pending) = (stream_seed(cfg.seed, cfg.curve, cfg.sweep, k), cfg.max_pending);
        std::thread::spawn(move || {
            let (mut scheduled, mut late, mut shed) = (0u64, 0u64, 0u64);
            for t in Arrivals::new(seed, rate) {
                let due = start + Duration::from_secs_f64(t);
                if due >= win_end {
                    break;
                }
                let now = std::time::Instant::now();
                if due > now + Duration::from_millis(2) {
                    std::thread::sleep(due - now - Duration::from_millis(1));
                }
                while std::time::Instant::now() < due {
                    std::hint::spin_loop();
                }
                let measured = due >= win_start;
                if measured {
                    scheduled += 1;
                    if std::time::Instant::now().duration_since(due) > Duration::from_millis(1) {
                        late += 1;
                    }
                }
                if pending.load(Ordering::Acquire) >= max_pending {
                    shed += measured as u64;
                    continue;
                }
                pending.fetch_add(1, Ordering::AcqRel);
                let (ctx, stats, pending) = (ctx.clone(), stats.clone(), pending.clone());
                let due = Instant::from_std(due);
                runtime.spawn(async move {
                    let result = ctx.run().await;
                    let end = Instant::now();
                    pending.fetch_sub(1, Ordering::AcqRel);
                    if measured {
                        let mut s = stats.lock().unwrap();
                        if !s.closed {
                            s.completed += 1;
                            match result {
                                Ok(()) => {
                                    let us = end.duration_since(due).as_micros().clamp(1, 60_000_000) as u64;
                                    s.latency.record(us).ok();
                                    if end <= grace {
                                        s.served += 1;
                                    }
                                }
                                Err(e) => *s.errors.entry(error_key(&e)).or_default() += 1,
                            }
                        }
                    }
                });
            }
            (scheduled, late, shed)
        })
    };
    let (scheduled, late, shed) = tokio::task::spawn_blocking(move || issuer.join())
        .await?
        .map_err(|_| "the issuing thread panicked")?;
    tokio::time::sleep_until(win_end).await;
    let probed = match window {
        Some(w) => Some(w.await??),
        None => None,
    };
    let drained_by = win_end + cfg.drain;
    while pending.load(Ordering::Acquire) > 0 && Instant::now() < drained_by {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut s = stats.lock().unwrap();
    s.closed = true;
    let unfinished = scheduled - shed - s.completed;
    if unfinished > 0 {
        s.errors.insert("unfinished at the drain's end".into(), unfinished);
    }
    if shed > 0 {
        s.errors.insert("shed: pending at its cap".into(), shed);
    }
    let errors: u64 = s.errors.values().sum();
    let p = |q: f64| s.latency.value_at_quantile(q);
    let mut hdr = Vec::new();
    V2DeflateSerializer::new().serialize(&s.latency, &mut hdr)?;
    let summary = rule::Step { scheduled, served: s.served, errors, p99_us: p(0.99) };
    let measured_s = measure.as_secs_f64().max(f64::MIN_POSITIVE);
    let mut line = json!({
        "event": "step", "curve": cfg.curve.to_string(), "sweep": cfg.sweep, "k": k, "rate": rate,
        "offered_rate": scheduled as f64 / measured_s, "scheduled": scheduled, "served": s.served,
        "served_rate": s.served as f64 / measured_s, "errors": s.errors, "error_count": errors,
        "latency_us": {"p50": p(0.5), "p95": p(0.95), "p99": p(0.99), "max": s.latency.max(), "n": s.latency.len()},
        "hdr": base64::engine::general_purpose::STANDARD.encode(&hdr),
        "late_issues": if scheduled > 0 { late as f64 / scheduled as f64 } else { 0.0 },
        "passes": rule::passes(&summary, cfg.slo_ms),
    });
    drop(s);
    let cleared = Instant::now();
    while pending.load(Ordering::Acquire) > 0 && cleared.elapsed() < BACKLOG {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    line["backlog"] = json!({"left_s": cleared.elapsed().as_secs_f64(), "still_pending": pending.load(Ordering::Acquire)});
    line["lake_rows"] = json!({"start": lake_start, "end": probe.lake_rows().await?});
    if let (Some(Value::Object(p)), Value::Object(l)) = (probed, &mut line) {
        l.extend(p);
    }
    Ok(line)
}

/// The sweep, its steps written as they end, one JSON line each, and its last line saying why it stopped.
pub async fn sweep(cfg: Config, catalog: Catalog, main: Ref, load: Load, probe: Arc<Probe>, out: &mut impl Write)
    -> Result<Value, Error> {
    let ctx = Arc::new(Ctx { catalog, main, load });
    let header = json!({"event": "sweep", "curve": cfg.curve.to_string(), "sweep": cfg.sweep, "seed": cfg.seed,
                        "start_rate": cfg.start_rate, "factor": cfg.factor, "cap": cfg.cap,
                        "settle_s": cfg.settle.as_secs_f64(), "measured_s": cfg.measure.as_secs_f64(),
                        "drain_s": cfg.drain.as_secs_f64(), "slo_ms": cfg.slo_ms, "max_pending": cfg.max_pending,
                        "started": crate::probe::now()});
    // Every connection of the pool opened before any step, so none opens, and looks its types up, inside a window.
    let table = match ctx.load { Load::Plan { .. } => lake::PLAN_TABLE, _ => lake::HOT_TABLE };
    let lookups = (0..cfg.connections * 4).map(|_| ctx.main.table(&lake::NAMESPACE, table));
    for looked in futures::future::join_all(lookups).await {
        looked?;
    }
    let mut header = header;
    header["connections_open"] = json!(probe.connections().await?);
    writeln!(out, "{header}")?;
    // The warm-up: one unmeasured settle at the first rate.
    step(&ctx, &probe, &cfg, u32::MAX, cfg.start_rate, cfg.warmup, Duration::ZERO).await?;
    let mut passed = Vec::new();
    let mut k = 0;
    let stopped = loop {
        let rate = ladder(cfg.start_rate, cfg.factor, k);
        if let Some(why) = rule::stop(&passed, rate, cfg.cap) {
            break why;
        }
        let line = step(&ctx, &probe, &cfg, k, rate, cfg.settle, cfg.measure).await?;
        writeln!(out, "{line}")?;
        out.flush()?;
        eprintln!("{} sweep {} step {k}: {:.0}/s offered, {:.0}/s served, p99 {} us, {}", cfg.curve, cfg.sweep,
                  line["offered_rate"].as_f64().unwrap_or(0.0), line["served_rate"].as_f64().unwrap_or(0.0),
                  line["latency_us"]["p99"], if line["passes"] == json!(true) { "passes" } else { "fails" });
        passed.push(line["passes"] == json!(true));
        k += 1;
    };
    let end = json!({"event": "end", "curve": cfg.curve.to_string(), "sweep": cfg.sweep, "steps": k, "stop": stopped,
                     "ended": crate::probe::now()});
    writeln!(out, "{end}")?;
    out.flush()?;
    Ok(end)
}
