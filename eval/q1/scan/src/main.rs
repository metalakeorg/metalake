//! q1-scan: experiment Q1's two cases in one process, so that they share the runtime, the machine and the instants
//! that time them.
//!
//! - **A, the floor**: DataFusion reads the level's files from the generator's manifest. Its session is configured
//!   as MetaLake's (`MetaLakeOptions`, strings as the table has them), its store is the one MetaLake opens from the
//!   same environment, and its scan is built as MetaLake builds its own: the files dealt round-robin to the session's
//!   partitions, each with its size, so nothing is listed. Only the plan differs: the list, not PostgreSQL.
//! - **B, MetaLake**: `Session::run`, the call `lake.sql` makes, on a session opened once.
//!
//!     q1-scan --catalog postgresql://user@host/db --out s3://bucket/q1 --levels 1gb,10gb,100gb \
//!             --query "SELECT sum(id), sum(x), sum(y), sum(length(s)) FROM {table}"
//!
//! Then one JSON command per line on stdin, one JSON answer per line on stdout:
//! `{"op": "run", "run": "r1", "case": "A", "level": "1gb"}` answers the time from submitting the SQL to holding the
//! last batch, in nanoseconds, and the row the query returned; `{"op": "explain", "case": "B", "level": "1gb"}`
//! answers the physical plan. The password comes from PGPASSWORD, as for every face of MetaLake.

use std::collections::BTreeMap;
use std::env;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session as DataFusionSession;
use datafusion::common::{Result as DataFusionResult, ScalarValue};
use datafusion::datasource::TableProvider;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_plan::{ExecutionPlan, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::TryStreamExt;
use metalake::Storage;
use metalake_client::{Lake, Session};
use metalake_datafusion::MetaLakeOptions;
use object_store::ObjectStoreExt;
use object_store::path::Path;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

type Error = Box<dyn std::error::Error + Send + Sync>;

/// The floor's table: the manifest's files, scanned as MetaLake scans its own.
#[derive(Debug)]
struct Listed {
    schema: SchemaRef,
    base: String,
    files: Vec<(String, u64)>,
}

#[async_trait]
impl TableProvider for Listed {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn DataFusionSession,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        // Dealt as MetaLake deals them (metalake-datafusion, MetaTable::groups): round-robin over the partitions.
        let count = state.config().target_partitions().clamp(1, self.files.len().max(1));
        let mut groups = vec![Vec::new(); count];
        for (at, (path, size)) in self.files.iter().enumerate() {
            groups[at % count].push(PartitionedFile::new(path.clone(), *size));
        }
        let mut options = state.table_options().parquet.clone();
        // As MetaLake reads them: strings as the table has them.
        options.global.schema_force_view_types = false;
        let source = ParquetSource::new(TableSchema::builder(self.schema.clone()).build())
            .with_table_parquet_options(options);
        let config = FileScanConfigBuilder::new(ObjectStoreUrl::parse(&self.base)?, Arc::new(source))
            .with_file_groups(groups.into_iter().map(FileGroup::new).collect())
            .with_projection_indices(projection.cloned())?
            .with_limit(limit)
            .build();
        Ok(DataSourceExec::from_data_source(config))
    }
}

/// `s3://bucket/prefix` as the store's base and the prefix within it.
fn split(out: &str) -> Result<(String, String), Error> {
    let rest = out.split_once("://").ok_or("--out is a URL, as s3://bucket/q1")?;
    let (bucket, prefix) = rest.1.split_once('/').unwrap_or((rest.1, ""));
    Ok((format!("{}://{bucket}", rest.0), prefix.trim_end_matches('/').to_string()))
}

/// The level's files, from the generator's manifest: their paths in the store and their sizes.
async fn manifest(storage: &Storage, prefix: &str, level: &str) -> Result<Vec<(String, u64)>, Error> {
    let at = Path::from(format!("{prefix}/manifests/level={level}.json"));
    let bytes = storage.store().get(&at).await?.bytes().await?;
    let manifest: Value = serde_json::from_slice(&bytes)?;
    let base = format!("{}/", storage.base());
    manifest["files"]
        .as_array()
        .ok_or("a manifest without files")?
        .iter()
        .map(|f| {
            let path = f["path"].as_str().ok_or("a file without a path")?;
            let size = f["bytes"].as_u64().ok_or("a file without its bytes")?;
            Ok((path.strip_prefix(&base).ok_or("a file outside --out")?.to_string(), size))
        })
        .collect()
}

/// The floor's session, configured as MetaLake configures its own (metalake-datafusion, MetaLake::context).
fn floor_context(storage: &Storage) -> Result<SessionContext, Error> {
    let mut config = SessionConfig::new();
    config.options_mut().sql_parser.map_string_types_to_utf8view = false;
    let context = SessionContext::new_with_config(MetaLakeOptions::register(config));
    let url = ObjectStoreUrl::parse(storage.base())?;
    context.register_object_store(url.as_ref(), storage.store().clone());
    Ok(context)
}

/// The one row the query answers, each value as JSON: integers exactly, floats as they are.
fn row(batches: &[RecordBatch]) -> Result<Value, Error> {
    let batch = batches.iter().find(|b| b.num_rows() > 0).ok_or("the query answered no row")?;
    let mut values = Vec::new();
    for column in batch.columns() {
        values.push(match ScalarValue::try_from_array(column, 0)? {
            ScalarValue::Int64(Some(v)) => json!(v),
            ScalarValue::Int32(Some(v)) => json!(v),
            ScalarValue::UInt64(Some(v)) => json!(v),
            ScalarValue::Float64(Some(v)) => json!(v),
            other => json!(other.to_string()),
        });
    }
    Ok(Value::Array(values))
}

struct Cases {
    session: Session,
    floors: BTreeMap<String, SessionContext>,
    query: String,
}

impl Cases {
    fn sql(&self, case: &str, level: &str) -> Result<String, Error> {
        // A level's table, as seed.py names it: `1gb-test` is `t_1gb_test`.
        let name = format!("t_{}", level.replace('-', "_"));
        let table = match case {
            "A" => name,
            "B" => format!("bench.{name}"),
            _ => return Err(format!("no case {case}: A or B").into()),
        };
        Ok(self.query.replace("{table}", &table))
    }

    fn floor(&self, level: &str) -> Result<&SessionContext, Error> {
        self.floors.get(level).ok_or_else(|| format!("no level {level}").into())
    }

    /// One run: the instants around submitting the SQL and holding its last batch, in the same place for A and B.
    async fn run(&self, case: &str, level: &str) -> Result<Value, Error> {
        let sql = self.sql(case, level)?;
        let floor = if case == "A" { Some(self.floor(level)?) } else { None };
        let start = Instant::now();
        let batches: Vec<RecordBatch> = match floor {
            Some(context) => context.sql(&sql).await?.execute_stream().await?.try_collect().await?,
            None => self.session.run(&sql).await?.read()?.try_collect().await?,
        };
        let elapsed = start.elapsed();
        Ok(json!({"t_total_ns": elapsed.as_nanos() as u64, "row": row(&batches)?}))
    }

    async fn explain(&self, case: &str, level: &str) -> Result<Value, Error> {
        let sql = self.sql(case, level)?;
        let plan = match case {
            "A" => {
                let frame = self.floor(level)?.sql(&sql).await?;
                let plan = frame.create_physical_plan().await?;
                displayable(plan.as_ref()).indent(true).to_string()
            }
            _ => {
                let batches: Vec<RecordBatch> =
                    self.session.run(&format!("EXPLAIN {sql}")).await?.read()?.try_collect().await?;
                datafusion::arrow::util::pretty::pretty_format_batches(&batches)?.to_string()
            }
        };
        Ok(json!({"plan": plan}))
    }
}

fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter().position(|a| a == name).and_then(|at| args.get(at + 1).cloned())
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let args: Vec<String> = env::args().collect();
    let need = |name: &str| arg(&args, name).ok_or_else(|| format!("{name} is required"));
    let (catalog, out, levels, query) = (need("--catalog")?, need("--out")?, need("--levels")?, need("--query")?);
    let schema = arg(&args, "--schema");

    // B's session, opened once: what every measured run of B reuses.
    let lake = Lake::connect(Some(&catalog), schema.as_deref()).await?;
    let session = Session::new(&lake).await?;

    // A's store, opened as MetaLake opens the warehouse's, from the same environment.
    let (base, prefix) = split(&out)?;
    let storage = Storage::new(&base, metalake::environment::storage_options(env::vars_os()))?;
    let mut floors = BTreeMap::new();
    for level in levels.split(',') {
        // The floor reads the columns with the very types MetaLake's table gives them.
        let name = format!("t_{}", level.replace('-', "_"));
        let table_schema = session.run(&format!("SELECT * FROM bench.{name} LIMIT 0")).await?.schema();
        let files = manifest(&storage, &prefix, level).await?;
        let context = floor_context(&storage)?;
        context.register_table(
            name,
            Arc::new(Listed { schema: table_schema, base: base.clone(), files }),
        )?;
        floors.insert(level.to_string(), context);
    }
    let cases = Cases { session, floors, query };

    let mut stdout = tokio::io::stdout();
    stdout.write_all(json!({"ready": true}).to_string().as_bytes()).await?;
    stdout.write_all(b"\n").await?;
    stdout.flush().await?;

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = lines.next_line().await? {
        let command: Value = match serde_json::from_str(&line) {
            Ok(command) => command,
            Err(e) => json!({"op": "invalid", "error": e.to_string()}),
        };
        let field = |name: &str| command[name].as_str().unwrap_or_default().to_string();
        let (op, case, level) = (field("op"), field("case"), field("level"));
        let answer = match op.as_str() {
            "run" => cases.run(&case, &level).await,
            "explain" => cases.explain(&case, &level).await,
            "quit" => break,
            _ => Err(format!("no op {op:?}: run, explain or quit").into()),
        };
        let mut answer = answer.unwrap_or_else(|e| json!({"error": e.to_string()}));
        for key in ["run", "op", "case", "level"] {
            answer[key] = command[key].clone();
        }
        stdout.write_all(answer.to_string().as_bytes()).await?;
        stdout.write_all(b"\n").await?;
        stdout.flush().await?;
    }
    Ok(())
}
