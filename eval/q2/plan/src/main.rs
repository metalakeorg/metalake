//! q2-plan: experiment Q2's seeding and runs.
//!
//!     q2-plan seed --size N --out s3://bucket/q2 --catalog postgresql://user@host/db [--schema S]
//!     q2-plan run  --case D|M --query pruned|full --size N --out ... --catalog ... [--schema S]
//!     q2-plan verify --size N --out ... --catalog ... [--schema S]
//!
//! `seed` writes the same N synthetic files, metadata only, as a Delta table in `<out>/delta/files=N/` (commits of
//! 100,000 adds, checkpointed at its last version; kept when it is already there with the same files) and as
//! `bench.files_N` in MetaLake's catalog, through the protocol in the same batches. It prints one JSON report, which
//! holds `verify`'s and is ok only when both formats plan the pruned query into its files and hold the design's.
//!
//! `verify` reads every file back from each format, Delta's adds from its checkpoint and log and MetaLake's from the
//! catalog, and compares each with the design's: its object, rows, bytes, the bounds of every column and their null
//! counts. Both formats hold the same table when each holds the design's n files, each once and as designed.
//!
//! `run` is one cold run: a new process opens the table (D, from its checkpoint) or the lake's session (M), plans
//! the query into a physical plan, executes nothing, and prints one JSON line: the time from opening to holding the
//! plan, its opening part, the files the plan reads with a checksum of their paths, and the requests the run made
//! to S3 with the bytes they returned, counted by a layer around the client's object store. Both cases use the same
//! S3 client, the one MetaLake opens from the environment. The password comes from PGPASSWORD.

use std::collections::{BTreeSet, HashMap};
use std::env;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType as ArrowType, Field as ArrowField, Schema as ArrowSchema};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use deltalake_core::kernel::transaction::CommitBuilder;
use deltalake_core::kernel::{Action, Add, DataType as DeltaType, PrimitiveType, StructField};
use deltalake_core::protocol::{DeltaOperation, SaveMode};
use deltalake_core::{DeltaTable, DeltaTableBuilder, DeltaTableError, checkpoints};
use futures::stream::BoxStream;
use metalake::{Catalog, CatalogConfig, NewTable, Storage, bounds};
use metalake_datafusion::MetaLake;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions,
    PutOptions, PutPayload, PutResult,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use url::Url;

type Error = Box<dyn std::error::Error + Send + Sync>;

const ROWS: i64 = 1_000_000;
const BYTES: i64 = 100_000_000;
const BATCH: u64 = 100_000;
const SELECTED: u64 = 100;
const NAMESPACE: [&str; 2] = ["default", "bench"];
const S_MIN: &str = "0000000000000000";
const S_MAX: &str = "ffffffffffffffff";
const Y_MAX: i64 = (1 << 20) - 1;

// ---------------------------------------------------------------------------------------------------------------------
// The files: a pure function of the table's size.

/// N files, file i holding id in [i * ROWS, (i + 1) * ROWS - 1], under the Delta table's root.
struct Spec {
    n: u64,
    /// `s3://bucket/q2/delta/files=N`, no trailing slash.
    root: String,
    /// The root's path within the bucket, as object_store spells it.
    root_path: String,
}

impl Spec {
    fn new(out: &str, n: u64) -> Result<Self, Error> {
        if n < SELECTED {
            return Err(format!("a table of {n} files cannot hold the {SELECTED} the pruned query selects").into());
        }
        let root = format!("{}/delta/files={n}", out.trim_end_matches('/'));
        let root_path = root.split_once("://").and_then(|(_, rest)| rest.split_once('/')).map(|(_, p)| p.to_string())
            .ok_or("--out is s3://bucket/prefix")?;
        Ok(Self { n, root, root_path })
    }

    fn name(i: u64) -> String {
        format!("part-{i:08}.parquet")
    }

    /// A file's path within the bucket: how both plans name it.
    fn object(&self, i: u64) -> String {
        format!("{}/{}", self.root_path, Self::name(i))
    }

    fn ids(i: u64) -> (i64, i64) {
        let lo = i as i64 * ROWS;
        (lo, lo + ROWS - 1)
    }

    /// The pruned query's files: the 100 around the middle.
    fn selected(&self) -> Range<u64> {
        let first = self.n / 2 - SELECTED / 2;
        first..first + SELECTED
    }

    fn query(&self, query: &str, table: &str) -> Result<String, Error> {
        match query {
            "pruned" => {
                let s = self.selected();
                let (lo, hi) = (Self::ids(s.start).0, Self::ids(s.end - 1).1);
                Ok(format!("SELECT sum(x) FROM {table} WHERE id BETWEEN {lo} AND {hi}"))
            }
            "full" => Ok(format!("SELECT sum(x) FROM {table}")),
            _ => Err(format!("no query {query}: pruned or full").into()),
        }
    }

    fn expected(&self, query: &str) -> BTreeSet<String> {
        let range = if query == "pruned" { self.selected() } else { 0..self.n };
        range.map(|i| self.object(i)).collect()
    }

    /// File i as the seeding check compares it (`line`).
    fn line(&self, i: u64) -> String {
        line(&self.object(i), ROWS, BYTES, Self::ids(i), (0.0, 1.0), (0, Y_MAX), (S_MIN, S_MAX), &[0; 4])
    }

    /// The file of an object of this table, by its name: none for an object that is not one of its files.
    fn index(&self, object: &str) -> Option<u64> {
        let name = object.strip_prefix(&self.root_path)?.strip_prefix("/part-")?.strip_suffix(".parquet")?;
        let i = name.parse::<u64>().ok()?;
        (i < self.n && Self::name(i) == format!("part-{name}.parquet")).then_some(i)
    }

    /// The identity of these files: every file's line, in order.
    fn sha256(&self) -> String {
        let mut h = Sha256::new();
        for i in 0..self.n {
            h.update(self.line(i));
            h.update("\n");
        }
        format!("{:x}", h.finalize())
    }
}

/// A file as both formats describe it: its object within the bucket, rows, bytes, the bounds of each column and their
/// null counts. Two descriptions of a file are the same when their lines are.
#[allow(clippy::too_many_arguments)]
fn line(object: &str, rows: i64, bytes: i64, id: (i64, i64), x: (f64, f64), y: (i64, i64), s: (&str, &str),
        nulls: &[i64]) -> String {
    let nulls: Vec<String> = nulls.iter().map(i64::to_string).collect();
    format!("{object}|rows={rows}|bytes={bytes}|id={}..{}|x={}..{}|y={}..{}|s={}..{}|nulls={}", id.0, id.1, x.0, x.1,
            y.0, y.1, s.0, s.1, nulls.join(","))
}

fn checksum(paths: &BTreeSet<String>) -> String {
    let mut h = Sha256::new();
    for p in paths {
        h.update(p.as_bytes());
        h.update(b"\n");
    }
    format!("{:x}", h.finalize())
}

// ---------------------------------------------------------------------------------------------------------------------
// The object store both cases read through, counted.

#[derive(Debug, Default)]
struct Counts {
    get: AtomicU64,
    head: AtomicU64,
    list: AtomicU64,
    put: AtomicU64,
    bytes: AtomicU64,
}

#[derive(Debug)]
struct Counted {
    inner: Arc<dyn ObjectStore>,
    counts: Arc<Counts>,
}

impl fmt::Display for Counted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Counted({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for Counted {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> object_store::Result<PutResult> {
        self.counts.put.fetch_add(1, Ordering::Relaxed);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.counts.put.fetch_add(1, Ordering::Relaxed);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        let head = options.head;
        let result = self.inner.get_opts(location, options).await?;
        if head {
            self.counts.head.fetch_add(1, Ordering::Relaxed);
        } else {
            self.counts.get.fetch_add(1, Ordering::Relaxed);
            self.counts.bytes.fetch_add(result.range.end - result.range.start, Ordering::Relaxed);
        }
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.counts.list.fetch_add(1, Ordering::Relaxed);
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.counts.list.fetch_add(1, Ordering::Relaxed);
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

impl Counts {
    fn json(&self) -> Value {
        let (get, head, list) =
            (self.get.load(Ordering::Relaxed), self.head.load(Ordering::Relaxed), self.list.load(Ordering::Relaxed));
        json!({"store_requests": get + head + list, "store_get": get, "store_head": head, "store_list": list,
               "store_put": self.put.load(Ordering::Relaxed), "store_bytes": self.bytes.load(Ordering::Relaxed)})
    }
}

/// The bucket's store as MetaLake opens it from the environment, counted.
fn store(out: &str) -> Result<(Arc<dyn ObjectStore>, Arc<Counts>, String), Error> {
    let base = out.split_once("://").map(|(s, rest)| format!("{s}://{}", rest.split('/').next().unwrap_or(rest)))
        .ok_or("--out is a URL")?;
    let storage = Storage::new(&base, metalake::environment::storage_options(env::vars_os()))?;
    let counts = Arc::new(Counts::default());
    let counted: Arc<dyn ObjectStore> = Arc::new(Counted { inner: storage.store().clone(), counts: counts.clone() });
    Ok((counted, counts, base))
}

// ---------------------------------------------------------------------------------------------------------------------
// Delta Lake.

/// delta-rs's own default log store for `s3://`, over the store given to each table: deltalake-core registers it for
/// local and memory URLs only, and the store, MetaLake's S3 client, is the one both cases read through.
struct S3LogStores;

impl deltalake_core::logstore::LogStoreFactory for S3LogStores {
    fn with_options(
        &self,
        prefixed_store: deltalake_core::logstore::ObjectStoreRef,
        root_store: deltalake_core::logstore::ObjectStoreRef,
        location: &Url,
        options: &deltalake_core::logstore::StorageConfig,
    ) -> deltalake_core::DeltaResult<Arc<dyn deltalake_core::logstore::LogStore>> {
        Ok(deltalake_core::logstore::default_logstore(prefixed_store, root_store, location, options))
    }
}

fn register_s3() -> Result<(), Error> {
    deltalake_core::logstore::logstore_factories().insert(Url::parse("s3://")?, Arc::new(S3LogStores));
    Ok(())
}

fn delta_columns() -> Vec<StructField> {
    vec![
        StructField::new("id", DeltaType::Primitive(PrimitiveType::Long), false),
        StructField::new("x", DeltaType::Primitive(PrimitiveType::Double), false),
        StructField::new("y", DeltaType::Primitive(PrimitiveType::Long), false),
        StructField::new("s", DeltaType::Primitive(PrimitiveType::String), false),
    ]
}

fn delta_add(i: u64) -> Action {
    let (lo, hi) = Spec::ids(i);
    let stats = json!({
        "numRecords": ROWS,
        "minValues": {"id": lo, "x": 0.0, "y": 0, "s": S_MIN},
        "maxValues": {"id": hi, "x": 1.0, "y": Y_MAX, "s": S_MAX},
        "nullCount": {"id": 0, "x": 0, "y": 0, "s": 0},
    });
    Action::Add(Add {
        path: Spec::name(i),
        partition_values: HashMap::new(),
        size: BYTES,
        modification_time: 0,
        data_change: true,
        stats: Some(stats.to_string()),
        tags: None,
        deletion_vector: None,
        base_row_id: None,
        default_row_commit_version: None,
        clustering_provider: None,
    })
}

async fn delta_table(spec: &Spec, store: Arc<dyn ObjectStore>) -> Result<DeltaTable, Error> {
    let url = Url::parse(&format!("{}/", spec.root))?;
    Ok(DeltaTableBuilder::from_url(url.clone())?.with_storage_backend(store, url).build()?)
}

async fn seed_delta(spec: &Spec, store: Arc<dyn ObjectStore>) -> Result<Value, Error> {
    let mut table = delta_table(spec, store.clone()).await?;
    match table.load().await {
        Ok(()) => {
            let files = table.snapshot()?.log_data().num_files() as u64;
            if files == spec.n {
                return Ok(json!({"delta": "kept", "version": table.version(), "files": files}));
            }
            return Err(format!("{} holds {files} files, not {}: remove it to seed again", spec.root, spec.n).into());
        }
        Err(DeltaTableError::NotATable(_)) => {}
        Err(e) => return Err(e.into()),
    }
    let table = table.create().with_columns(delta_columns()).with_save_mode(SaveMode::ErrorIfExists).await?;
    let mut state = table.snapshot()?.clone();
    let mut version = 0;
    let mut start = 0;
    while start < spec.n {
        let end = (start + BATCH).min(spec.n);
        let actions = (start..end).map(delta_add).collect();
        let done = CommitBuilder::default()
            .with_actions(actions)
            .build(
                Some(&state),
                table.log_store(),
                DeltaOperation::Write { mode: SaveMode::Append, partition_by: None, predicate: None },
            )
            .await?;
        version = done.version();
        state = done.snapshot();
        start = end;
    }
    let mut table = delta_table(spec, store).await?;
    table.load().await?;
    checkpoints::create_checkpoint(&table, None).await?;
    Ok(json!({"delta": "written", "version": version, "files": table.snapshot()?.log_data().num_files()}))
}

async fn plan_delta(spec: &Spec, query: &str, store: Arc<dyn ObjectStore>) -> Result<(Arc<dyn ExecutionPlan>, u128), Error> {
    let start = Instant::now();
    let mut table = delta_table(spec, store).await?;
    table.load().await?;
    let opened = start.elapsed().as_nanos();
    let ctx = SessionContext::new();
    table.update_datafusion_session(&ctx.state())?;
    ctx.register_table("t", table.table_provider().await?)?;
    let plan = ctx.sql(&spec.query(query, "t")?).await?.create_physical_plan().await?;
    Ok((plan, opened))
}

// ---------------------------------------------------------------------------------------------------------------------
// MetaLake.

/// The catalog as MetaLake's client reaches it: the password from PGPASSWORD, never in the URL given.
fn config(args: &Args) -> CatalogConfig {
    let password = env::var(metalake::environment::PASSWORD).ok();
    let postgres = metalake::environment::with_password(&args.catalog, password.as_deref());
    CatalogConfig::new(postgres, args.schema.clone().unwrap_or_else(|| "metalake".into()))
}

fn table_name(n: u64) -> String {
    format!("files_{n}")
}

async fn seed_metalake(spec: &Spec, args: &Args) -> Result<Value, Error> {
    let catalog = Catalog::connect(config(args)).await?;
    let main = catalog.branch("main").await?;
    let name = table_name(spec.n);
    if let Ok(table) = main.table(&NAMESPACE, &name).await {
        return Err(format!("bench.{name} is already in the catalog ({}): seed a fresh one", table.id()).into());
    }
    let schema = ArrowSchema::new(vec![
        ArrowField::new("id", ArrowType::Int64, false),
        ArrowField::new("x", ArrowType::Float64, false),
        ArrowField::new("y", ArrowType::Int64, false),
        ArrowField::new("s", ArrowType::Utf8, false),
    ]);
    let known: BTreeSet<Vec<String>> = main.namespaces().await?.into_iter().map(|n| n.namespace).collect();
    let mut tx = main.transaction();
    for depth in 1..=NAMESPACE.len() {
        let level = &NAMESPACE[..depth];
        if !known.contains(&level.iter().map(|s| s.to_string()).collect::<Vec<_>>()) {
            tx = tx.create_namespace(level);
        }
    }
    // Clustered by id: the column MetaLake's catalog indexes for pruning (STA-3).
    let (tx, _) = tx.create_table(NewTable {
        namespace: &NAMESPACE,
        name: &name,
        schema: &schema,
        location: Some(spec.root.clone()),
        cluster_key: vec!["id"],
        partitioning: vec![],
        properties: vec![],
    })?;
    tx.message("q2 seed: table").commit().await?;
    let table = main.table(&NAMESPACE, &name).await?;
    let ids: HashMap<&str, i32> = table.fields().iter().map(|f| (f.name.as_str(), f.field_id)).collect();
    let field = |n: &str| ids.get(n).copied().ok_or_else(|| format!("no field {n}"));
    let fields = [field("id")?, field("x")?, field("y")?, field("s")?];
    let string = |v: &str| bounds::truncate_lower(bounds::Truncation::of("string"), &bounds::string(v));
    let string_upper = |v: &str| bounds::truncate_upper(bounds::Truncation::of("string"), &bounds::string(v));
    let mut commits = 0;
    let mut start = 0;
    while start < spec.n {
        let end = (start + BATCH).min(spec.n);
        let adds = (start..end).map(|i| {
            let (lo, hi) = Spec::ids(i);
            metalake::FileAdd {
                table_id: table.id(),
                file_id: None,
                path: Some(format!("{}/{}", spec.root, Spec::name(i))),
                spec_id: table.spec_id().unwrap_or(0),
                partition: json!([]),
                sort_order_id: None,
                record_count: ROWS,
                file_size: BYTES,
                footer_size: 0,
                first_row_id: None,
                stat_field_ids: fields.to_vec(),
                lower: vec![Some(bounds::long(lo)), bounds::double(0.0), Some(bounds::long(0)), Some(string(S_MIN))],
                upper: vec![Some(bounds::long(hi)), bounds::double(1.0), Some(bounds::long(Y_MAX)), string_upper(S_MAX)],
                null_count: vec![Some(0); 4],
                nan_count: vec![None, Some(0), None, None],
                value_count: Some(vec![Some(ROWS); 4]),
                content: None,
                footer: None,
            }
        });
        main.transaction().append(adds).message("q2 seed: files").commit().await?;
        commits += 1;
        start = end;
    }
    catalog.close();
    Ok(json!({"metalake": format!("bench.{name}"), "commits": commits, "files": spec.n}))
}

async fn plan_metalake(spec: &Spec, query: &str, args: &Args, store: Arc<dyn ObjectStore>, base: &str)
    -> Result<(Arc<dyn ExecutionPlan>, u128), Error> {
    let start = Instant::now();
    let catalog = Catalog::connect(config(args)).await?;
    let lake = MetaLake::new(catalog, Storage::from_store(base, store)?).await?;
    let ctx = lake.context()?;
    let opened = start.elapsed().as_nanos();
    let plan = ctx.sql(&spec.query(query, &format!("bench.{}", table_name(spec.n)))?).await?.create_physical_plan().await?;
    Ok((plan, opened))
}

// ---------------------------------------------------------------------------------------------------------------------
// The seeding check: each format's files read back, every one against the design's.

/// What a format holds against the design: each of its files seen once, and described as the design says.
struct Tally<'a> {
    spec: &'a Spec,
    seen: Vec<bool>,
    matched: u64,
    duplicates: u64,
    unexpected: u64,
    mismatched: u64,
    examples: Vec<String>,
}

impl<'a> Tally<'a> {
    fn new(spec: &'a Spec) -> Self {
        Self { spec, seen: vec![false; spec.n as usize], matched: 0, duplicates: 0, unexpected: 0, mismatched: 0,
               examples: Vec::new() }
    }

    fn add(&mut self, object: &str, got: String) {
        let Some(i) = self.spec.index(object) else {
            self.unexpected += 1;
            self.example(format!("not a file of the table: {got}"));
            return;
        };
        if std::mem::replace(&mut self.seen[i as usize], true) {
            self.duplicates += 1;
            self.example(format!("twice: {got}"));
        } else if got == self.spec.line(i) {
            self.matched += 1;
        } else {
            self.mismatched += 1;
            self.example(format!("held {got}, designed {}", self.spec.line(i)));
        }
    }

    fn example(&mut self, what: String) {
        if self.examples.len() < 3 {
            self.examples.push(what);
        }
    }

    fn report(&self) -> Value {
        let missing = self.seen.iter().filter(|s| !**s).count();
        let same = self.matched == self.spec.n && self.duplicates == 0 && self.unexpected == 0;
        json!({"same": same, "matched": self.matched, "missing": missing, "duplicates": self.duplicates,
               "unexpected": self.unexpected, "mismatched": self.mismatched, "examples": self.examples})
    }
}

/// An object's path within the bucket, from a URL or a path relative to the table's root.
fn object_of(spec: &Spec, path: &str) -> String {
    match path.split_once("://") {
        Some((_, rest)) => rest.split_once('/').map(|(_, p)| p.to_string()).unwrap_or_default(),
        None => format!("{}/{}", spec.root_path, path.trim_start_matches('/')),
    }
}

/// The Delta table's files, from its checkpoint and log, with the statistics of their adds.
async fn verify_delta(spec: &Spec, store: Arc<dyn ObjectStore>) -> Result<Value, Error> {
    let mut table = delta_table(spec, store).await?;
    table.load().await?;
    let snapshot = table.snapshot()?;
    let mut tally = Tally::new(spec);
    for view in snapshot.log_data().iter() {
        let object = object_of(spec, &view.path());
        let stats: Value = match view.stats() {
            Some(s) => serde_json::from_str(&s)?,
            None => Value::Null,
        };
        let (min, max, nulls) = (&stats["minValues"], &stats["maxValues"], &stats["nullCount"]);
        let long = |v: &Value| v.as_i64().unwrap_or(i64::MIN);
        let double = |v: &Value| v.as_f64().unwrap_or(f64::NAN);
        let text = |v: &'static str, at: &Value| at[v].as_str().map(str::to_string).unwrap_or_else(|| "?".into());
        let (s_lo, s_hi) = (text("s", min), text("s", max));
        let got = line(&object, long(&stats["numRecords"]), view.size(), (long(&min["id"]), long(&max["id"])),
                       (double(&min["x"]), double(&max["x"])), (long(&min["y"]), long(&max["y"])), (&s_lo, &s_hi),
                       &[long(&nulls["id"]), long(&nulls["x"]), long(&nulls["y"]), long(&nulls["s"])]);
        tally.add(&object, got);
    }
    Ok(tally.report())
}

/// MetaLake's table's files, as the catalog holds them for main's latest state (visible_files), read through
/// MetaLake's own connection (its TLS included). Bounds of longs are decoded by the catalog; those of the double and
/// the string are compared with the design's, encoded as MetaLake encodes them.
async fn verify_metalake(spec: &Spec, args: &Args) -> Result<Value, Error> {
    let catalog = Catalog::connect(config(args)).await?;
    let table = catalog.branch("main").await?.table(&NAMESPACE, &table_name(spec.n)).await?;
    let (ref_id, table_id) = (table.ref_id(), table.id().to_string());
    let ids: HashMap<&str, i32> = table.fields().iter().map(|f| (f.name.as_str(), f.field_id)).collect();
    let fields: Vec<i32> = ["id", "x", "y", "s"].iter().filter_map(|n| ids.get(n).copied()).collect();
    catalog.close();
    let password = env::var(metalake::environment::PASSWORD).ok();
    let pool = metalake_pg::Pool::new(&metalake::environment::with_password(&args.catalog, password.as_deref()), 1)?;
    let session = pool.get().await?;
    let s = format!("\"{}\"", args.schema.clone().unwrap_or_else(|| "metalake".into()).replace('"', "\"\""));
    let sql = format!(
        "select f.path, f.record_count, f.file_size, f.stat_field_ids, {s}.decode_long(f.lower[1]),
                {s}.decode_long(f.upper[1]), f.lower[2], f.upper[2], {s}.decode_long(f.lower[3]),
                {s}.decode_long(f.upper[3]), f.lower[4], f.upper[4], f.null_count
           from {s}.visible_files($1, $2::text::uuid, 9223372036854775806) f");
    // visible_files reads the catalog's other functions through the search path, as the protocol's callers set it.
    session.batch_execute(&format!("set search_path = {s}")).await?;
    let rows = session.query_raw(&sql, [&ref_id as &(dyn tokio_postgres::types::ToSql + Sync), &table_id]).await?;
    futures::pin_mut!(rows);
    let x = (bounds::double(0.0), bounds::double(1.0));
    let s_lo = bounds::truncate_lower(bounds::Truncation::of("string"), &bounds::string(S_MIN));
    let s_hi = bounds::truncate_upper(bounds::Truncation::of("string"), &bounds::string(S_MAX));
    let hex = |b: &Option<Vec<u8>>| b.as_ref().map(|b| b.iter().map(|v| format!("{v:02x}")).collect()).unwrap_or_default();
    let mut tally = Tally::new(spec);
    while let Some(row) = futures::StreamExt::next(&mut rows).await {
        let row = row?;
        let path: Option<String> = row.get(0);
        let object = object_of(spec, path.as_deref().unwrap_or(""));
        let (x_lo, x_hi): (Option<Vec<u8>>, Option<Vec<u8>>) = (row.get(6), row.get(7));
        let (sl, sh): (Option<Vec<u8>>, Option<Vec<u8>>) = (row.get(10), row.get(11));
        let x_got = if (x_lo.clone(), x_hi.clone()) == x { (0.0, 1.0) } else { (f64::NAN, f64::NAN) };
        let (s_got_lo, s_got_hi) = if Some(&s_lo) == sl.as_ref() && s_hi == sh {
            (S_MIN.to_string(), S_MAX.to_string())
        } else {
            (hex(&sl), hex(&sh))
        };
        let stat_ids: Vec<i32> = row.get(3);
        let nulls: Vec<Option<i64>> = row.get(12);
        let mut got = line(&object, row.get(1), row.get(2), (row.get(4), row.get(5)), x_got, (row.get(8), row.get(9)),
                           (&s_got_lo, &s_got_hi), &nulls.iter().map(|n| n.unwrap_or(-1)).collect::<Vec<_>>());
        if stat_ids != fields {
            got.push_str(&format!("|fields={stat_ids:?}"));
        }
        tally.add(&object, got);
    }
    Ok(tally.report())
}

/// Both formats against the design, file by file.
async fn verify(args: &Args) -> Result<Value, Error> {
    let spec = Spec::new(&args.out, args.size)?;
    let (store, _, _) = store(&args.out)?;
    let delta = verify_delta(&spec, store).await?;
    let metalake = verify_metalake(&spec, args).await?;
    let same = delta["same"] == json!(true) && metalake["same"] == json!(true);
    Ok(json!({"size": args.size, "spec_sha256": spec.sha256(), "same": same, "ok": same, "delta": delta,
              "metalake": metalake}))
}

// ---------------------------------------------------------------------------------------------------------------------
// What a plan reads.

/// The files of every Parquet scan in a plan, by their paths within the bucket.
fn planned(plan: &Arc<dyn ExecutionPlan>, into: &mut BTreeSet<String>) {
    if let Some(config) =
        plan.downcast_ref::<DataSourceExec>().and_then(|exec| exec.data_source().downcast_ref::<FileScanConfig>())
    {
        for group in &config.file_groups {
            for file in group.files() {
                into.insert(file.object_meta.location.to_string());
            }
        }
    }
    for child in plan.children() {
        planned(child, into);
    }
}

// ---------------------------------------------------------------------------------------------------------------------

struct Args {
    command: String,
    case: String,
    query: String,
    size: u64,
    out: String,
    catalog: String,
    schema: Option<String>,
}

fn args() -> Result<Args, Error> {
    let all: Vec<String> = env::args().collect();
    let arg = |name: &str| all.iter().position(|a| a == name).and_then(|at| all.get(at + 1).cloned());
    let need = |name: &str| arg(name).ok_or_else(|| format!("{name} is required"));
    Ok(Args {
        command: all.get(1).cloned().ok_or("seed or run")?,
        case: arg("--case").unwrap_or_default(),
        query: arg("--query").unwrap_or_else(|| "pruned".into()),
        size: need("--size")?.parse()?,
        out: need("--out")?,
        catalog: need("--catalog")?,
        schema: arg("--schema"),
    })
}

async fn run(args: &Args) -> Result<Value, Error> {
    let spec = Spec::new(&args.out, args.size)?;
    let (store, counts, base) = store(&args.out)?;
    let start = Instant::now();
    let (plan, opened) = match args.case.as_str() {
        "D" => plan_delta(&spec, &args.query, store).await?,
        "M" => plan_metalake(&spec, &args.query, args, store, &base).await?,
        other => return Err(format!("no case {other:?}: D or M").into()),
    };
    let elapsed = start.elapsed().as_nanos();
    let mut files = BTreeSet::new();
    planned(&plan, &mut files);
    let expected = spec.expected(&args.query);
    let mut answer = json!({
        "case": args.case, "query": args.query, "size": args.size,
        "t_plan_ns": elapsed as u64, "t_open_ns": opened as u64,
        "planned_files": files.len(), "planned_checksum": checksum(&files),
        "expected_files": expected.len(), "planned_as_expected": files == expected,
    });
    if let (Value::Object(a), Value::Object(c)) = (&mut answer, counts.json()) {
        a.extend(c);
    }
    Ok(answer)
}

async fn seed(args: &Args) -> Result<Value, Error> {
    let spec = Spec::new(&args.out, args.size)?;
    let (store, _, _) = store(&args.out)?;
    let started = Instant::now();
    let delta = seed_delta(&spec, store).await?;
    let delta_s = started.elapsed().as_secs_f64();
    let metalake = seed_metalake(&spec, args).await?;
    // Both formats plan the pruned query into the same files, those the design selects.
    let mut check = Vec::new();
    for case in ["D", "M"] {
        let one = Args { command: "run".into(), case: case.into(), query: "pruned".into(), size: args.size,
                         out: args.out.clone(), catalog: args.catalog.clone(), schema: args.schema.clone() };
        check.push(run(&one).await?);
    }
    let verified = verify(args).await?;
    let ok = check.iter().all(|c| c["planned_as_expected"] == json!(true))
        && check[0]["planned_checksum"] == check[1]["planned_checksum"]
        && verified["same"] == json!(true);
    Ok(json!({"size": args.size, "spec_sha256": spec.sha256(), "delta": delta, "delta_seconds": delta_s,
              "metalake": metalake, "seconds": started.elapsed().as_secs_f64(), "check": check,
              "verify": verified, "ok": ok}))
}

#[tokio::main]
async fn main() {
    let result = async {
        register_s3()?;
        let args = args()?;
        match args.command.as_str() {
            "seed" => seed(&args).await,
            "run" => run(&args).await,
            "verify" => verify(&args).await,
            other => Err(format!("no command {other:?}: seed, verify or run").into()),
        }
    }
    .await;
    match result {
        Ok(value) => {
            let ok = value.get("ok").and_then(Value::as_bool).unwrap_or(true);
            println!("{value}");
            std::process::exit(if ok { 0 } else { 1 });
        }
        Err(e) => {
            println!("{}", json!({"error": e.to_string()}));
            std::process::exit(1);
        }
    }
}
