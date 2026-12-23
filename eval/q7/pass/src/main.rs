//! q7-pass: one pass of TPC-DS's queries in one system, in a process of its own.
//!
//! - **A, DataFusion on Parquet**: an external table per prefix of S3. DataFusion lists it and reads its footers.
//! - **B, DataFusion on MetaLake**: `Session::run`, the call `lake.sql` makes; the files and their footers come from
//!   PostgreSQL through plan().
//!
//! Both take the same settings, in SQL, and read S3 through the store MetaLake opens from the same environment.
//!
//!     q7-pass run --case A --data s3://bucket/q7/data --tables item,store,... --queries /queries --order 96,7,... \
//!             --set datafusion.runtime.memory_limit=48G --results /work/pass-1
//!     q7-pass run --case B --catalog postgresql://user@host/db --queries ...
//!     q7-pass plans --case A ... --results /work/plans-A
//!
//! `run` prints a JSON line when the session is open, one per query and one for the pass, and writes each statement's
//! rows, as Arrow IPC, once the clock has stopped. `plans` writes each statement's physical plan and runs none. The
//! password comes from PGPASSWORD, as for every face of MetaLake.

use std::env;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;

use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::ipc::writer::FileWriter;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_plan::execute_stream;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use metalake::Storage;
use metalake_client::{Lake, Session};
use serde_json::{Value, json};

type Error = Box<dyn std::error::Error + Send + Sync>;

enum Case {
    Parquet(SessionContext),
    MetaLake(Session),
}

/// What a statement answered, held until the pass ends.
struct Answer {
    name: String,
    schema: SchemaRef,
    rows: Vec<RecordBatch>,
}

impl Case {
    async fn open(args: &Args) -> Result<Self, Error> {
        let case = match args.need("--case")?.as_str() {
            "A" => {
                let data = args.need("--data")?;
                let storage = Storage::new(&data, metalake::environment::storage_options(env::vars_os()))?;
                let context = SessionContext::new();
                let url = ObjectStoreUrl::parse(bucket(&data)?)?;
                context.register_object_store(url.as_ref(), storage.store().clone());
                Self::Parquet(context)
            }
            "B" => {
                let lake = Lake::connect(Some(&args.need("--catalog")?), None).await?;
                Self::MetaLake(Session::new(&lake).await?)
            }
            other => return Err(format!("no case {other}: A or B").into()),
        };
        // Before any table: a runtime setting makes the session's runtime anew.
        for setting in args.all("--set") {
            let (key, value) = setting.split_once('=').ok_or("--set takes key=value")?;
            case.answer(&format!("SET {key} = '{value}'")).await?;
        }
        if let Self::Parquet(_) = case {
            let data = args.need("--data")?;
            for table in args.need("--tables")?.split(',') {
                let location = format!("{}/{table}/", data.trim_end_matches('/'));
                case.answer(&format!(
                    "CREATE EXTERNAL TABLE {table} STORED AS PARQUET LOCATION '{location}'"
                ))
                .await?;
            }
        }
        Ok(case)
    }

    /// The statement's rows, and the instant its physical plan was built.
    async fn answer(&self, statement: &str) -> Result<(SchemaRef, Vec<RecordBatch>, Instant), Error> {
        let (schema, planned, stream) = match self {
            Self::Parquet(context) => {
                let frame = context.sql(statement).await?;
                let task = frame.task_ctx();
                let plan = frame.create_physical_plan().await?;
                let planned = Instant::now();
                (plan.schema(), planned, execute_stream(plan, task.into())?)
            }
            Self::MetaLake(session) => {
                let prepared = session.run(statement).await?;
                let planned = Instant::now();
                (prepared.schema(), planned, prepared.read()?)
            }
        };
        Ok((schema, stream.try_collect().await?, planned))
    }

    async fn physical_plan(&self, statement: &str) -> Result<String, Error> {
        let (_, rows, _) = self.answer(&format!("EXPLAIN FORMAT INDENT {statement}")).await?;
        for batch in &rows {
            let (kinds, plans) = (batch.column(0), batch.column(1));
            let text = |column: &dyn Array, at: usize| -> Option<String> {
                column
                    .as_string_opt::<i32>()
                    .map(|c| c.value(at).to_string())
                    .or_else(|| column.as_string_view_opt().map(|c| c.value(at).to_string()))
            };
            for at in 0..batch.num_rows() {
                if text(kinds, at).as_deref() == Some("physical_plan") {
                    return text(plans, at).ok_or_else(|| "a plan that is no text".into());
                }
            }
        }
        Err("EXPLAIN answered no physical plan".into())
    }
}

struct Args(Vec<String>);

impl Args {
    fn all(&self, name: &str) -> Vec<String> {
        self.0
            .windows(2)
            .filter(|w| w[0] == name)
            .map(|w| w[1].clone())
            .collect()
    }

    fn need(&self, name: &str) -> Result<String, Error> {
        self.all(name).pop().ok_or_else(|| format!("{name} is required").into())
    }
}

/// `s3://bucket` of `s3://bucket/prefix`.
fn bucket(url: &str) -> Result<String, Error> {
    let (scheme, rest) = url.split_once("://").ok_or("--data is a URL, as s3://bucket/q7/data")?;
    Ok(format!("{scheme}://{}", rest.split('/').next().unwrap_or_default()))
}

/// The queries in their order, each with its statements: DataFusion's own benchmark splits its files so.
fn queries(directory: &Path, order: &str) -> Result<Vec<(u32, Vec<String>)>, Error> {
    order
        .split(',')
        .map(|number| {
            let number: u32 = number.trim().parse()?;
            let path = directory.join(format!("{number}.sql"));
            let text = fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
            let statements = text
                .split(';')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
                .collect();
            Ok((number, statements))
        })
        .collect()
}

fn statement_name(query: u32, at: usize, statements: usize) -> String {
    if statements == 1 {
        format!("q{query}")
    } else {
        format!("q{query}-{}", at + 1)
    }
}

/// Bytes this process has had written to disk: nothing but the engine's spill, while the pass runs.
fn disk_bytes() -> Option<u64> {
    let io = fs::read_to_string("/proc/self/io").ok()?;
    io.lines().find_map(|l| l.strip_prefix("write_bytes: "))?.parse().ok()
}

/// The largest the process's memory has been, in bytes.
fn peak_memory() -> Option<u64> {
    let status = fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find_map(|l| l.strip_prefix("VmHWM:"))?;
    line.trim()
        .strip_suffix(" kB")?
        .trim()
        .parse::<u64>()
        .ok()
        .map(|kb| kb * 1024)
}

/// The network namespace's counters (pass-entry.sh), by name; null where there are none.
fn network() -> Value {
    let read = || -> Option<Value> {
        let out = Command::new("nft")
            .args(["-j", "list", "counters"])
            .output()
            .ok()
            .filter(|o| o.status.success())?;
        let listed: Value = serde_json::from_slice(&out.stdout).ok()?;
        let counters = listed["nftables"].as_array()?.iter().filter_map(|entry| {
            let counter = entry.get("counter")?;
            Some((counter["name"].as_str()?.to_string(), counter["bytes"].clone()))
        });
        Some(Value::Object(counters.collect()))
    };
    read().unwrap_or(Value::Null)
}

fn ns(from: Instant, to: Instant) -> u64 {
    to.duration_since(from).as_nanos() as u64
}

/// The pass: the clock runs from the first query's text to the last row of the last.
async fn run(case: &Case, queries: &[(u32, Vec<String>)], results: &Path) -> Result<bool, Error> {
    let mut answers = Vec::new();
    let mut failed = Vec::new();
    let mut end = Instant::now();
    let start = end;
    for (query, statements) in queries {
        let submitted = Instant::now();
        let (mut planning, mut rows, mut error) = (0, 0, None);
        for (at, statement) in statements.iter().enumerate() {
            let begun = Instant::now();
            match case.answer(statement).await {
                Ok((schema, batches, planned)) => {
                    planning += ns(begun, planned);
                    rows += batches.iter().map(RecordBatch::num_rows).sum::<usize>();
                    answers.push(Answer {
                        name: statement_name(*query, at, statements.len()),
                        schema,
                        rows: batches,
                    });
                }
                Err(e) => {
                    error = Some(e.to_string());
                    failed.push(*query);
                    break;
                }
            }
        }
        end = Instant::now();
        let elapsed = ns(submitted, end);
        println!(
            "{}",
            json!({
                "event": "query", "query": query, "t_query_ns": elapsed, "t_plan_ns": planning,
                "t_exec_ns": elapsed - planning, "rows": rows, "error": error,
                "disk_bytes": disk_bytes(), "network": network(),
            })
        );
    }
    let total = ns(start, end);
    for answer in &answers {
        let mut file = FileWriter::try_new(
            File::create(results.join(format!("{}.arrow", answer.name)))?,
            &answer.schema,
        )?;
        for batch in &answer.rows {
            file.write(batch)?;
        }
        file.finish()?;
    }
    println!(
        "{}",
        json!({"event": "pass", "t_total_ns": total, "queries": queries.len(), "failed": failed, "peak_memory": peak_memory()})
    );
    Ok(failed.is_empty())
}

async fn plans(case: &Case, queries: &[(u32, Vec<String>)], results: &Path) -> Result<bool, Error> {
    let mut whole = true;
    for (query, statements) in queries {
        for (at, statement) in statements.iter().enumerate() {
            let name = statement_name(*query, at, statements.len());
            let error = match case.physical_plan(statement).await {
                Ok(plan) => {
                    fs::write(results.join(format!("{name}.txt")), plan)?;
                    None
                }
                Err(e) => Some(e.to_string()),
            };
            whole &= error.is_none();
            println!("{}", json!({"event": "plan", "statement": name, "error": error}));
        }
    }
    Ok(whole)
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let args = Args(env::args().collect());
    let queries = queries(Path::new(&args.need("--queries")?), &args.need("--order")?)?;
    let results = PathBuf::from(args.need("--results")?);
    fs::create_dir_all(&results)?;

    let opening = Instant::now();
    let case = Case::open(&args).await?;
    println!(
        "{}",
        json!({"event": "open", "t_open_ns": ns(opening, Instant::now()), "disk_bytes": disk_bytes(), "network": network()})
    );
    let whole = match args.0.get(1).map(String::as_str) {
        Some("run") => run(&case, &queries, &results).await?,
        Some("plans") => plans(&case, &queries, &results).await?,
        _ => return Err("q7-pass run or q7-pass plans".into()),
    };
    // A failed query is in its line; the exit says the pass is not whole.
    if !whole {
        std::process::exit(3);
    }
    Ok(())
}
