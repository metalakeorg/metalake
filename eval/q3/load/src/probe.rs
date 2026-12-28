use std::collections::BTreeMap;
use std::env;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::Error;

pub const PROBE_PASSWORD: &str = "Q3_PROBE_PASSWORD";

pub struct Probe {
    sampler: metalake_pg::Pool,
    reader: metalake_pg::Pool,
    role: String,
    schema: String,
    sampling: Arc<AtomicBool>,
    waits: Arc<Mutex<BTreeMap<String, u64>>>,
    samples: Arc<Mutex<u64>>,
}

pub struct Snapshot {
    statements: BTreeMap<i64, (i64, f64, i64, String)>,
    wal: Value,
    cpu: Option<Cpu>,
    at: String,
}

impl Probe {
    pub async fn connect(url: &str, role: &str, schema: &str) -> Result<Arc<Self>, Error> {
        let password = env::var(PROBE_PASSWORD).ok();
        let url = metalake::environment::with_password(url, password.as_deref());
        let probe = Arc::new(Self {
            sampler: metalake_pg::Pool::new(&url, 1)?,
            reader: metalake_pg::Pool::new(&url, 1)?,
            role: role.to_string(),
            schema: schema.to_string(),
            sampling: Arc::new(AtomicBool::new(false)),
            waits: Arc::new(Mutex::new(BTreeMap::new())),
            samples: Arc::new(Mutex::new(0)),
        });
        drop(probe.reader.get().await?);
        let sampler = probe.clone();
        tokio::spawn(async move { sampler.sample().await });
        Ok(probe)
    }

    async fn sample(&self) {
        let sql = "select coalesce(wait_event_type, 'CPU'), coalesce(wait_event, 'CPU'), count(*)
                     from pg_stat_activity where usename = $1 and state = 'active' and backend_type = 'client backend'
                    group by 1, 2";
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            if !self.sampling.load(Ordering::Acquire) {
                continue;
            }
            let Ok(session) = self.sampler.get().await else { continue };
            let Ok(rows) = session.query(sql, &[&self.role]).await else { continue };
            let mut waits = self.waits.lock().await;
            for row in rows {
                let (kind, event, n): (String, String, i64) = (row.get(0), row.get(1), row.get(2));
                *waits.entry(kind.clone()).or_default() += n as u64;
                *waits.entry(format!("{kind}:{event}")).or_default() += n as u64;
            }
            *self.samples.lock().await += 1;
        }
    }

    async fn snapshot(&self) -> Result<Snapshot, Error> {
        let session = self.reader.get().await?;
        let rows = session
            .query(
                "select s.queryid, s.calls, s.total_exec_time, s.rows, left(s.query, 80)
                   from pg_stat_statements s join pg_roles r on r.oid = s.userid where r.rolname = $1",
                &[&self.role],
            )
            .await?;
        let statements = rows
            .into_iter()
            .map(|r| (r.get::<_, i64>(0), (r.get::<_, i64>(1), r.get::<_, f64>(2), r.get::<_, i64>(3), r.get::<_, String>(4))))
            .collect();
        let wal: Value = session.query_one("select to_jsonb(w) from pg_stat_wal w", &[]).await?.get(0);
        Ok(Snapshot { statements, wal, cpu: Cpu::now(), at: now() })
    }

    pub async fn begin(&self) -> Result<Snapshot, Error> {
        self.waits.lock().await.clear();
        *self.samples.lock().await = 0;
        let first = self.snapshot().await?;
        self.sampling.store(true, Ordering::Release);
        Ok(first)
    }

    pub async fn end(&self, first: Snapshot) -> Result<Value, Error> {
        self.sampling.store(false, Ordering::Release);
        let last = self.snapshot().await?;
        let (mut calls, mut exec_ms, mut rows) = (0i64, 0f64, 0i64);
        let mut by_statement = Vec::new();
        for (id, (c, t, r, text)) in &last.statements {
            let (c0, t0, r0) = first.statements.get(id).map(|s| (s.0, s.1, s.2)).unwrap_or((0, 0.0, 0));
            let (dc, dt, dr) = (c - c0, t - t0, r - r0);
            if dc > 0 {
                calls += dc;
                exec_ms += dt;
                rows += dr;
                by_statement.push(json!({"queryid": id, "calls": dc, "exec_ms": dt, "rows": dr, "query": text}));
            }
        }
        by_statement.sort_by(|a, b| b["exec_ms"].as_f64().partial_cmp(&a["exec_ms"].as_f64()).unwrap());
        by_statement.truncate(12);
        let delta = |key: &str| match (last.wal.get(key).and_then(Value::as_f64), first.wal.get(key).and_then(Value::as_f64)) {
            (Some(b), Some(a)) => json!(b - a),
            _ => Value::Null,
        };
        let cpu = match (&first.cpu, &last.cpu) {
            (Some(a), Some(b)) => b.since(a),
            _ => json!(null),
        };
        Ok(json!({
            "window": {"start": first.at, "end": last.at},
            "waits": *self.waits.lock().await, "wait_samples": *self.samples.lock().await,
            "pg": {"calls": calls, "exec_ms": exec_ms, "rows": rows, "statements": by_statement,
                   "wal_bytes": delta("wal_bytes"), "wal_records": delta("wal_records"), "wal_sync": delta("wal_sync"),
                   "wal_write": delta("wal_write")},
            "cpu": cpu,
        }))
    }

    pub async fn connections(&self) -> Result<i64, Error> {
        let session = self.reader.get().await?;
        let sql = "select count(*) from pg_stat_activity where usename = $1 and backend_type = 'client backend'";
        Ok(session.query_one(sql, &[&self.role]).await?.get(0))
    }

    pub async fn lake_rows(&self) -> Result<i64, Error> {
        let session = self.reader.get().await?;
        let s = format!("\"{}\"", self.schema.replace('"', "\"\""));
        Ok(session.query_one(&format!("select count(*) from {s}.data_file"), &[]).await?.get(0))
    }
}

pub fn now() -> String {
    time::OffsetDateTime::now_utc().format(&time::format_description::well_known::Rfc3339).unwrap_or_default()
}

struct Cpu {
    process: u64,
    host_busy: u64,
    host_total: u64,
    at: std::time::Instant,
}

impl Cpu {
    fn now() -> Option<Self> {
        let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
        let after = stat.rsplit_once(')')?.1;
        let f: Vec<&str> = after.split_whitespace().collect();
        let process = f.get(11)?.parse::<u64>().ok()? + f.get(12)?.parse::<u64>().ok()?;
        let host = std::fs::read_to_string("/proc/stat").ok()?;
        let cpu: Vec<u64> = host.lines().next()?.split_whitespace().skip(1).filter_map(|v| v.parse().ok()).collect();
        let total: u64 = cpu.iter().take(8).sum();
        let idle = cpu.get(3).copied().unwrap_or(0) + cpu.get(4).copied().unwrap_or(0);
        Some(Self { process, host_busy: total - idle, host_total: total, at: std::time::Instant::now() })
    }

    fn since(&self, first: &Cpu) -> Value {
        let cores = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1) as f64;
        let ticks = ticks_per_second();
        let seconds = self.at.duration_since(first.at).as_secs_f64();
        let process = (self.process - first.process) as f64 / ticks / (seconds * cores);
        let host = (self.host_busy - first.host_busy) as f64 / ((self.host_total - first.host_total).max(1)) as f64;
        json!({"client": process, "host": host, "cores": cores})
    }
}

#[cfg(unix)]
fn ticks_per_second() -> f64 {
    (unsafe { libc::sysconf(libc::_SC_CLK_TCK) }) as f64
}

#[cfg(not(unix))]
fn ticks_per_second() -> f64 {
    100.0
}
