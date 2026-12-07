//! q3-load: experiment Q3's seeding and sweeps.
//!
//!     q3-load seed  --curve A|BC --catalog postgresql://user@host/db --schema S
//!     q3-load sweep --curve A|B|C --sweep I --catalog ... --schema S --probe postgresql://probe@host/db --out steps.jsonl
//!
//! `seed` creates a curve's tables in a fresh catalog schema, `bench.plan` with 10^6 files for A, or `bench.t_0000` to
//! `bench.t_0999` and `bench.hot` with 10 files each for B and C, then reads every file back against the design and
//! plans the pruned query once. It prints one JSON report, ok only when both hold.
//!
//! `sweep` runs one sweep of the pre-registration: a warm-up, then steps of 25 x 1.5^k operations per second, each
//! 30 s settling and 120 s measured, arrivals open-loop and Poisson from the design seed, on a pool of 64
//! connections, until two steps in a row fail the ceiling's rule. It appends one JSON line per step to --out.
//! The catalog's password comes from PGPASSWORD, the probe's from Q3_PROBE_PASSWORD.

mod arrivals;
mod lake;
mod picker;
mod probe;
mod rule;
mod sweep;

use std::env;
use std::fs::OpenOptions;
use std::io::BufWriter;
use std::time::Duration;

use metalake::Catalog;
use serde_json::{Value, json};

type Error = Box<dyn std::error::Error + Send + Sync>;

const SEED: u64 = 20261207;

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

    fn or<T: std::str::FromStr>(&self, name: &str, default: T) -> Result<T, Error> {
        match self.get(name) {
            Some(v) => v.parse().map_err(|_| format!("{name}: {v:?} is not a number").into()),
            None => Ok(default),
        }
    }
}

async fn seed(args: &Args) -> Result<Value, Error> {
    let (url, schema, curve) = (args.need("--catalog")?, args.need("--schema")?, args.need("--curve")?);
    let catalog = Catalog::connect(lake::config(&url, &schema, 2)).await?;
    let started = std::time::Instant::now();
    let (seeded, tables) = match curve.as_str() {
        "A" => {
            let seeded = lake::seed_plan(&catalog).await?;
            let main = catalog.branch("main").await?;
            (seeded, vec![(main.table(&lake::NAMESPACE, lake::PLAN_TABLE).await?, lake::PLAN_FILES)])
        }
        "BC" => {
            let seeded = lake::seed_commit_tables(&catalog).await?;
            let main = catalog.branch("main").await?;
            let mut tables: Vec<_> = lake::targets(&main, 0).await?.into_iter().map(|t| (t.table, lake::SEEDED)).collect();
            tables.push((lake::targets_hot(&main, 0).await?.table, lake::SEEDED));
            (seeded, tables)
        }
        other => return Err(format!("no curve {other:?} to seed: A or BC").into()),
    };
    let seconds = started.elapsed().as_secs_f64();
    let checked = lake::check(&url, &schema, &tables).await?;
    let planned = if curve == "A" {
        let main = catalog.branch("main").await?;
        let (lo, hi, expected) = lake::selected();
        lake::plan(&catalog, &main, lo, hi, &expected).await.err()
    } else {
        None
    };
    catalog.close();
    let ok = checked["same"] == json!(true) && planned.is_none();
    Ok(json!({"curve": curve, "schema": schema, "seeded": seeded, "seconds": seconds, "check": checked,
              "plan_error": planned, "ok": ok}))
}

async fn sweep(args: &Args) -> Result<Value, Error> {
    let (url, schema, curve) = (args.need("--catalog")?, args.need("--schema")?, args.need("--curve")?);
    let connections = args.or("--connections", 64usize)?;
    let catalog = Catalog::connect(lake::config(&url, &schema, connections)).await?;
    let main = catalog.branch("main").await?;
    let curve = match curve.as_str() {
        "A" | "B" | "C" => curve.chars().next().unwrap(),
        other => return Err(format!("no curve {other:?}: A, B or C").into()),
    };
    let load = match curve {
        'A' => {
            let (lo, hi, expected) = lake::selected();
            sweep::Load::Plan { lo, hi, expected }
        }
        'B' => {
            let targets = lake::targets(&main, lake::SEEDED).await?;
            sweep::Load::Distinct { picker: picker::Picker::new(targets.len()), targets }
        }
        _ => sweep::Load::Hot { target: lake::targets_hot(&main, lake::SEEDED).await? },
    };
    let probe = probe::Probe::connect(&args.need("--probe")?, &args.get("--role").unwrap_or("metalake".into()), &schema)
        .await?;
    // B and C continue each table from its seeded files: a schema swept before would make their paths collide.
    let seeded = (lake::TABLES as i64 + 1) * lake::SEEDED as i64;
    if curve != 'A' && probe.lake_rows().await? != seeded {
        return Err(format!("{schema} does not hold the {seeded} seeded files alone: sweep a freshly seeded schema").into());
    }
    let secs = |name: &str, default: f64| -> Result<Duration, Error> { Ok(Duration::from_secs_f64(args.or(name, default)?)) };
    let cfg = sweep::Config {
        curve,
        sweep: args.or("--sweep", 0u32)?,
        seed: args.or("--seed", SEED)?,
        start_rate: args.or("--start-rate", 25.0)?,
        factor: args.or("--factor", 1.5)?,
        cap: args.or("--cap", 50_000.0)?,
        warmup: secs("--warmup-s", 30.0)?,
        settle: secs("--settle-s", 30.0)?,
        measure: secs("--measure-s", 120.0)?,
        drain: secs("--drain-s", 10.0)?,
        slo_ms: args.or("--slo-ms", 100u64)?,
        max_pending: args.or("--max-pending", 4096usize)?,
        connections,
    };
    let file = OpenOptions::new().create(true).append(true).open(args.need("--out")?)?;
    let mut out = BufWriter::new(file);
    let end = sweep::sweep(cfg, catalog.clone(), main, load, probe, &mut out).await?;
    catalog.close();
    Ok(end)
}

#[tokio::main]
async fn main() {
    let args = Args { all: env::args().collect() };
    let result = match args.all.get(1).map(String::as_str) {
        Some("seed") => seed(&args).await,
        Some("sweep") => sweep(&args).await,
        other => Err(format!("no command {other:?}: seed or sweep").into()),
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
