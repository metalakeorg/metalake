//! q5-commit-m: experiment Q5's case M.
//!
//!     q5-commit-m seed  --catalog postgresql://user@host/db --schema S --k K
//!     q5-commit-m run   --catalog ... --schema S --k K --warmup W --commits N --out commits.jsonl
//!                       [--probe postgresql://probe@host/db --role metalake] [--count-network]
//!     q5-commit-m check --catalog ... --schema S --k K --expected N
//!
//! `seed` creates k empty tables in a fresh catalog schema. `run` commits W warm-up and N measured times, one commit in
//! flight, each commit file i of every table in one transaction, and appends one JSON line per commit to --out.
//! `check` reads every table back through plan(). Each prints one JSON answer as its last line. The catalog's password
//! comes from PGPASSWORD, the probe's from Q5_PROBE_PASSWORD.

mod lake;

use std::env;
use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use std::time::Instant;

use metalake::Catalog;
use serde_json::{Value, json};

type Error = Box<dyn std::error::Error + Send + Sync>;

const PROBE_PASSWORD: &str = "Q5_PROBE_PASSWORD";

struct Args {
    all: Vec<String>,
}

impl Args {
    fn get(&self, name: &str) -> Option<String> {
        self.all.iter().position(|a| a == name).and_then(|at| self.all.get(at + 1).cloned())
    }

    fn need(&self, name: &str) -> Result<String, Error> {
        self.get(name).ok_or_else(|| format!("{name} is required").into())
    }

    fn number<T: std::str::FromStr>(&self, name: &str) -> Result<T, Error> {
        let v = self.need(name)?;
        v.parse().map_err(|_| format!("{name}: {v:?} is not a number").into())
    }
}

/// The role's statements and their execution time inside PostgreSQL, read by the probe's own role so its reads
/// are not counted.
struct Probe {
    pool: metalake_pg::Pool,
    role: String,
}

impl Probe {
    fn connect(url: &str, role: String) -> Result<Self, Error> {
        let password = env::var(PROBE_PASSWORD).ok();
        let url = metalake::environment::with_password(url, password.as_deref());
        Ok(Self { pool: metalake_pg::Pool::new(&url, 1)?, role })
    }

    async fn read(&self) -> Result<(i64, f64), Error> {
        let session = self.pool.get().await?;
        let row = session
            .query_one(
                "select coalesce(sum(calls), 0)::bigint, coalesce(sum(total_exec_time), 0)::float8 from pg_stat_statements
                  where userid = (select oid from pg_roles where rolname = $1)",
                &[&self.role],
            )
            .await?;
        Ok((row.get(0), row.get(1)))
    }
}

/// The byte counters of this process's network namespace (commit-entry.sh), read with nft: the namespace holds this
/// client alone, so the catalog port's counter holds its commits' traffic, read between the probe's reads.
fn counters() -> Result<Value, Error> {
    let out = std::process::Command::new("nft").args(["-j", "list", "counters", "table", "inet", "q5"]).output()?;
    if !out.status.success() {
        return Err(format!("nft: {}", String::from_utf8_lossy(&out.stderr).trim()).into());
    }
    let listed: Value = serde_json::from_slice(&out.stdout)?;
    let mut bytes = serde_json::Map::new();
    for item in listed["nftables"].as_array().into_iter().flatten() {
        if let Some(c) = item.get("counter") {
            bytes.insert(c["name"].as_str().unwrap_or_default().to_string(), c["bytes"].clone());
        }
    }
    Ok(Value::Object(bytes))
}

fn delta(before: &Value, after: &Value) -> Value {
    let mut d = serde_json::Map::new();
    for (name, a) in after.as_object().into_iter().flatten() {
        d.insert(name.clone(), json!(a.as_i64().unwrap_or(0) - before[name].as_i64().unwrap_or(0)));
    }
    Value::Object(d)
}

async fn seed(args: &Args) -> Result<Value, Error> {
    let (url, schema, k) = (args.need("--catalog")?, args.need("--schema")?, args.number::<usize>("--k")?);
    let catalog = Catalog::connect(lake::config(&url, &schema)).await?;
    let started = Instant::now();
    let seeded = lake::seed(&catalog, &schema, k).await?;
    let seconds = started.elapsed().as_secs_f64();
    let main = catalog.branch("main").await?;
    let checked = lake::check(&catalog, &main, k, 0).await?;
    catalog.close();
    let ok = checked["same"] == json!(true);
    Ok(json!({"k": k, "schema": schema, "seeded": seeded, "seconds": seconds, "check": checked, "ok": ok}))
}

async fn run(args: &Args) -> Result<Value, Error> {
    let (url, schema, k) = (args.need("--catalog")?, args.need("--schema")?, args.number::<usize>("--k")?);
    let (warmup, commits) = (args.number::<u64>("--warmup")?, args.number::<u64>("--commits")?);
    let out = args.need("--out")?;
    let count = args.all.iter().any(|a| a == "--count-network");
    let probe = match args.get("--probe") {
        Some(p) => Some(Probe::connect(&p, args.get("--role").unwrap_or_else(|| "metalake".into()))?),
        None => None,
    };
    let catalog = Catalog::connect(lake::config(&url, &schema)).await?;
    let main = catalog.branch("main").await?;
    // The tables are held before the clock, as an engine holds the tables it writes.
    let targets = lake::targets(&main, &schema, k).await?;
    let mut lines = BufWriter::new(OpenOptions::new().create(true).append(true).open(&out)?);
    let mut failed = 0u64;
    for i in 0..warmup + commits {
        let before = match &probe {
            Some(p) => Some(p.read().await?),
            None => None,
        };
        let net_before = if count { Some(counters()?) } else { None };
        let started = Instant::now();
        let result = lake::commit(&main, &targets, i).await;
        let t_commit_ms = started.elapsed().as_secs_f64() * 1e3;
        let client_net = match &net_before {
            Some(b) => delta(b, &counters()?),
            None => Value::Null,
        };
        let after = match &probe {
            Some(p) => Some(p.read().await?),
            None => None,
        };
        let (pg_calls, pg_exec_ms) = match (before, after) {
            (Some(b), Some(a)) => (json!(a.0 - b.0), json!(a.1 - b.1)),
            _ => (Value::Null, Value::Null),
        };
        let warm = i < warmup;
        if result.is_err() && !warm {
            failed += 1;
        }
        let line = json!({
            "event": "commit", "system": "M", "k": k, "schema": schema, "index": i, "warmup": warm,
            "ok": result.is_ok(), "error": result.as_ref().err(), "t_commit_ms": t_commit_ms,
            "t_stage_ms": Value::Null, "t_request_ms": Value::Null, "seq": result.as_ref().ok(),
            "pg_calls": pg_calls, "pg_exec_ms": pg_exec_ms, "s3": Value::Null, "client_net": client_net,
            "server_net": Value::Null,
        });
        writeln!(lines, "{line}")?;
        lines.flush()?;
    }
    writeln!(lines, "{}", json!({"event": "end", "system": "M", "k": k, "commits": commits, "failed": failed}))?;
    lines.flush()?;
    catalog.close();
    Ok(json!({"k": k, "commits": commits, "failed": failed, "out": out, "ok": failed == 0}))
}

async fn check(args: &Args) -> Result<Value, Error> {
    let (url, schema, k) = (args.need("--catalog")?, args.need("--schema")?, args.number::<usize>("--k")?);
    let expected = args.number::<u64>("--expected")?;
    let catalog = Catalog::connect(lake::config(&url, &schema)).await?;
    let main = catalog.branch("main").await?;
    let mut checked = lake::check(&catalog, &main, k, expected).await?;
    catalog.close();
    checked["ok"] = checked["same"].clone();
    Ok(checked)
}

#[tokio::main]
async fn main() {
    let args = Args { all: env::args().collect() };
    let result = match args.all.get(1).map(String::as_str) {
        Some("seed") => seed(&args).await,
        Some("run") => run(&args).await,
        Some("check") => check(&args).await,
        other => Err(format!("no command {other:?}: seed, run or check").into()),
    };
    match result {
        Ok(v) => {
            let ok = v.get("ok").map(|o| o == &json!(true)).unwrap_or(true);
            println!("{v}");
            std::process::exit(if ok { 0 } else { 1 });
        }
        Err(e) => {
            // The whole chain: a driver's "db error" says what only through its source.
            let mut chain = vec![e.to_string()];
            let mut source = e.source();
            while let Some(s) = source {
                chain.push(s.to_string());
                source = s.source();
            }
            println!("{}", json!({"error": chain.join(": ")}));
            std::process::exit(2);
        }
    }
}
