//! q6-tool: experiment Q6's objects, orphans and audit for every system, and its MetaLake side.
//!
//!     q6-tool objects --system M|D|I <cell>            the table's live objects in place, and nothing else
//!     q6-tool table   --system M|D --batch B <cell>    the table's metadata over them: M's catalog, D's log
//!     q6-tool orphans --system M|D|I --run R <cell>    the run's 1,000 orphans uploaded, M's intents registered first
//!     q6-tool audit   --system M|D|I --run R <cell>    what the run's cleanup left in S3
//!     q6-tool serve   --system M [--probe URL] <cell>  MetaLake's cleanup, once per line of stdin
//!     q6-tool register-cost --system M --registers N --commits N <cell>
//!
//! where <cell> is --layout flat|partitioned --files N --seed S --out s3://bucket/q6, and for M also
//! --catalog postgresql://user@host/db. Each command prints one JSON answer. `serve` prints a ready line, then for each
//! line it reads, {"run": R}, cleans and prints one: the time from the call to its return, the part before the first
//! delete, and the requests to S3. The catalog's password comes from PGPASSWORD, the probe's from Q6_PROBE_PASSWORD.

mod counted;
mod delta;
mod lake;
mod names;
mod objects;

use std::env;
use std::io::Write;
use std::sync::Arc;
use std::time::Instant;

use metalake::Storage;
use object_store::ObjectStore;
use serde_json::{Value, json};

use counted::{Counted, Counts};
use names::{Cell, ORPHANS};

pub type Error = Box<dyn std::error::Error + Send + Sync>;

struct Args(Vec<String>);

impl Args {
    fn get(&self, name: &str) -> Option<String> {
        self.0.iter().position(|a| a == name).and_then(|at| self.0.get(at + 1).cloned())
    }

    fn need(&self, name: &str) -> Result<String, Error> {
        self.get(name).ok_or_else(|| format!("{name} is required").into())
    }

    fn number(&self, name: &str) -> Result<u64, Error> {
        let v = self.need(name)?;
        v.parse().map_err(|_| format!("{name}: {v:?} is not a number").into())
    }

    fn cell(&self) -> Result<Cell, Error> {
        let (out, system, layout) = (self.need("--out")?, self.need("--system")?, self.need("--layout")?);
        Ok(Cell::new(&out, &system, &layout, self.number("--files")?, self.number("--seed")?)?)
    }
}

/// The bucket's store, as MetaLake opens it from the environment, and the bucket's URL.
fn store(out: &str) -> Result<(Arc<dyn ObjectStore>, String), Error> {
    let base = out
        .split_once("://")
        .map(|(scheme, rest)| format!("{scheme}://{}", rest.split('/').next().unwrap_or(rest)))
        .ok_or("--out is a URL")?;
    let storage = Storage::new(&base, metalake::environment::storage_options(env::vars_os()))?;
    Ok((storage.store().clone(), base))
}

/// The role's statements and their execution time inside PostgreSQL, read by the probe's own role, which is not counted.
struct Probe {
    pool: metalake_pg::Pool,
    role: String,
}

impl Probe {
    fn new(url: &str, role: String) -> Result<Self, Error> {
        let password = env::var("Q6_PROBE_PASSWORD").ok();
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

fn say(line: &Value) -> Result<(), Error> {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{line}")?;
    Ok(out.flush()?)
}

async fn serve(args: &Args, cell: &Cell) -> Result<Value, Error> {
    let (inner, base) = store(&args.need("--out")?)?;
    let counts = Arc::new(Counts::default());
    let counted = Storage::from_store(&base, Arc::new(Counted { inner, counts: counts.clone() }))?;
    let cleaner = lake::Cleaner::open(&args.need("--catalog")?, cell, counted).await?;
    let probe = match args.get("--probe") {
        Some(url) => Some(Probe::new(&url, args.get("--role").unwrap_or_else(|| "metalake".into()))?),
        None => None,
    };
    say(&json!({"event": "ready", "system": "M"}))?;
    let mut served = 0;
    for line in std::io::stdin().lines() {
        let run = serde_json::from_str::<Value>(&line?)?["run"].as_u64().ok_or("a line is {\"run\": R}")?;
        let before = match &probe {
            Some(p) => Some(p.read().await?),
            None => None,
        };
        counts.reset();
        let started = Instant::now();
        let cleaned = cleaner.clean().await;
        let t_clean_ms = started.elapsed().as_secs_f64() * 1e3;
        let (t_find_ms, find) = match counts.first_delete() {
            Some((at, find)) => (json!(at.duration_since(started).as_secs_f64() * 1e3), find),
            None => (Value::Null, Value::Null),
        };
        let pg = match (&probe, before) {
            (Some(p), Some(b)) => {
                let a = p.read().await?;
                json!({"calls": a.0 - b.0, "exec_ms": a.1 - b.1})
            }
            _ => Value::Null,
        };
        say(&json!({"event": "clean", "system": "M", "run": run, "ok": cleaned.is_ok(),
                    "error": cleaned.as_ref().err().map(|e| e.to_string()), "deleted": cleaned.as_ref().ok(),
                    "t_clean_ms": t_clean_ms, "t_find_ms": t_find_ms, "s3_find": find, "s3": counts.all(), "pg": pg}))?;
        served += 1;
    }
    Ok(json!({"event": "end", "runs": served}))
}

async fn command(args: &Args) -> Result<Value, Error> {
    let (cell, out) = (args.cell()?, args.need("--out")?);
    match args.0.get(1).map(String::as_str) {
        Some("objects") => objects::place(&store(&out)?.0, &cell).await,
        Some("table") => {
            let batch = args.number("--batch")?;
            match cell.system.as_str() {
                "M" => lake::seed(&args.need("--catalog")?, &out, &cell, batch).await,
                "D" => delta::seed(&store(&out)?.0, &cell, batch).await,
                _ => Err("Iceberg's table is the Java client's to make".into()),
            }
        }
        Some("orphans") => {
            let run = args.number("--run")?;
            if cell.system == "M" {
                lake::intents(&args.need("--catalog")?, &cell, run).await?;
            }
            let names = (0..ORPHANS).map(|i| cell.orphan(run, i));
            let uploaded = objects::upload(&store(&out)?.0, &cell, names).await?;
            Ok(json!({"uploaded": uploaded, "ok": uploaded == ORPHANS}))
        }
        Some("audit") => objects::audit(&store(&out)?.0, &cell, args.number("--run")?).await,
        Some("serve") => serve(args, &cell).await,
        Some("register-cost") => {
            let (registers, commits) = (args.number("--registers")?, args.number("--commits")?);
            lake::register_cost(&args.need("--catalog")?, &cell, registers, commits).await
        }
        other => Err(format!("no command {other:?}").into()),
    }
}

#[tokio::main]
async fn main() {
    let args = Args(env::args().collect());
    let (line, code) = match command(&args).await {
        Ok(v) => {
            let code = i32::from(v.get("ok") == Some(&json!(false)));
            (v, code)
        }
        Err(e) => {
            // The whole chain: a driver's "db error" says what only through its source.
            let mut chain = vec![e.to_string()];
            let mut source = e.source();
            while let Some(s) = source {
                chain.push(s.to_string());
                source = s.source();
            }
            (json!({"error": chain.join(": "), "ok": false}), 2)
        }
    };
    println!("{line}");
    std::process::exit(code);
}
