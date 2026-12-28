use std::path::PathBuf;
use std::time::Duration;

use clap::{Args, Parser, Subcommand, ValueEnum};

use crate::out::Format;

/// MetaLake, an open lakehouse table format with its metadata in PostgreSQL.
#[derive(Debug, Parser)]
#[command(name = "metalake", version)]
pub struct Cli {
    /// Directory of `metalake.toml`. By default, MetaLake uses the connection string in `METALAKE_POSTGRES`, or
    /// searches the current directory and its parent directories.
    #[arg(long, global = true, value_name = "DIR")]
    pub lake: Option<PathBuf>,

    /// Output format. `json` prints one object per line. The default is `table` in a terminal and `csv` otherwise. The
    /// default of `follow` is `json` outside a terminal.
    #[arg(long, global = true, value_enum)]
    pub format: Option<Format>,

    #[command(subcommand)]
    pub verb: Verb,
}

#[derive(Debug, Subcommand)]
pub enum Verb {
    /// Creates a lake and its configuration file, `metalake.toml`.
    Init(Init),
    /// Prints the status of the lake: catalog, versions, warehouse, branches and tags.
    Status,
    /// Runs SQL statements.
    ///
    /// The statements use the DataFusion SQL dialect. The default schema of a table name is `workspace.default`. The
    /// session starts on `main`, and `USE BRANCH` switches it to another branch.
    Sql(Sql),
    /// Lists the branches and tags.
    Refs,
    /// Manages branches. A branch is a writable fork of the lake.
    Branch {
        #[command(subcommand)]
        verb: RefVerb,
    },
    /// Manages tags. A tag is a read-only snapshot of the lake, and maintenance retains its files.
    Tag {
        #[command(subcommand)]
        verb: RefVerb,
    },
    /// Merges a branch into its parent, in one transaction.
    Merge(Merge),
    /// Migrates the catalog to the installed version of MetaLake.
    ///
    /// Run it once after each upgrade of MetaLake. The migration locks all the branches and tags.
    Migrate,
    /// Sets the retention policy of a branch, or the grace period of the lake.
    ///
    /// Without a retention policy, a branch retains all its history. A commit is retained if at least one of the limits
    /// retains it. Each run replaces the whole policy of the branch.
    Retain(Retain),
    /// Runs maintenance: all the tasks in order, or a single task.
    ///
    /// Maintenance is not automatic. Run it from a scheduler, such as cron.
    Maintain(Maintain),
    /// Registers a directory of Parquet files as a table, without copying them.
    ///
    /// The directory must be in the storage of the lake, such as the directory of a Hive table. If the table is already
    /// registered, the command adds the new files of the directory.
    Register(Register),
    /// Registers each subdirectory of a directory as a table of a schema.
    ///
    /// The directory must be in the storage of the lake, such as the directory of a Hive database. Each table has the
    /// name of its subdirectory. If a table is already registered, the command adds its new files.
    RegisterSchema(RegisterSchema),
    /// Stops the PostgreSQL server of a local lake.
    ///
    /// Stop the server before you move or delete the lake. The next command starts it again.
    Stop,
    /// Starts MetaLake UI on the local machine, and opens it in the browser.
    ///
    /// The server accepts connections only from the local machine, and runs until Ctrl-C.
    Ui(Ui),
    /// Lists the commits of a branch, in reverse chronological order, without the commits of its parent.
    ///
    /// To query an earlier commit, use its sequence number, as in `USE BRANCH main AS OF 1234`.
    Log(Log),
    /// Manages the Iceberg REST server and the Iceberg metadata of the tables.
    Iceberg {
        #[command(subcommand)]
        verb: IcebergVerb,
    },
    /// Prints the rows inserted and deleted in a range of commits.
    ///
    /// The output includes the metadata columns `_change_type`, `_commit_seq` and `_commit_timestamp`. The start of the
    /// range is exclusive, and the end is inclusive. Consecutive ranges return each commit once, if the end of each
    /// range is at least one second old.
    Changes(Changes),
    /// Prints the changes of a table continuously, in commit order.
    ///
    /// The command runs until Ctrl-C, and then prints its last position. With a position file, it resumes from the
    /// saved position.
    Follow(Follow),
    /// Writes rows from stdin to a table, with a commit at each interval.
    ///
    /// With an idempotency key, a new run with the same input resumes from the last committed version, without
    /// duplicate rows.
    Ingest(Ingest),
    /// Manages pipelines.
    ///
    /// A pipeline runs a streaming query in Arroyo, `INSERT INTO t SELECT … FROM s`, over each commit of its source
    /// tables. The equivalent SQL statements are `CREATE PIPELINE`, `SHOW PIPELINES` and `ALTER PIPELINE … SUSPEND`.
    Pipeline {
        #[command(subcommand)]
        verb: PipelineVerb,
    },
    /// Manages the external engines of the lake, such as a Trino cluster.
    ///
    /// An external engine reads the lake through its Iceberg REST server. `metalake.toml` stores the URL and the user
    /// of the engine. It stores the name of the environment variable that contains the secret, but not the secret.
    /// These commands do not connect to the engine, except `check`.
    Engine {
        #[command(subcommand)]
        verb: EngineVerb,
    },
    /// Manages the credentials of remote paths.
    ///
    /// `CREATE REMOTE PATH … CREDENTIAL <name>` uses a credential. `metalake.toml` stores the options of the
    /// credential. For a secret, it stores the name of an environment variable. These commands do not connect to the
    /// storage.
    Credential {
        #[command(subcommand)]
        verb: CredentialVerb,
    },
}

#[derive(Debug, Subcommand)]
pub enum CredentialVerb {
    /// Adds a credential, or replaces all its options.
    Add(CredentialAdd),
    /// Lists the credentials. Environment variables are shown as `$NAME`.
    List,
    /// Removes a credential.
    ///
    /// The files of a remote path cannot be read without its credential.
    Remove(CredentialName),
}

#[derive(Debug, Args)]
pub struct CredentialName {
    #[arg(value_name = "NAME")]
    pub name: String,
}

#[derive(Debug, Args)]
pub struct CredentialAdd {
    /// Name of the credential.
    #[arg(value_name = "NAME")]
    pub name: String,
    /// Storage option, such as `aws_region=eu-west-1`. It is stored as plain text.
    #[arg(long = "option", value_name = "KEY=VALUE")]
    pub options: Vec<String>,
    /// Storage option from an environment variable, such as `aws_secret_access_key=ACME_SECRET`. MetaLake reads the
    /// variable when it accesses the remote path, and does not store its value.
    #[arg(long = "option-env", value_name = "KEY=VARIABLE")]
    pub options_env: Vec<String>,
}

#[derive(Debug, Subcommand)]
pub enum EngineVerb {
    /// Registers an external engine. The command does not require a running engine or Iceberg REST server.
    Add(EngineAdd),
    /// Lists the external engines.
    List,
    /// Removes the configuration of an external engine from the lake, without changing the cluster.
    Remove(EngineRef),
    /// Tests the connections of an external engine.
    ///
    /// The first connection is from MetaLake to the engine. The second is from the engine to the lake, through the
    /// Iceberg REST server. The command fails if either connection fails. For Spark and Flink, the second connection
    /// requires the URL of the Iceberg REST server in the configuration of the engine.
    Check(EngineRef),
}

#[derive(Debug, Args)]
pub struct EngineRef {
    #[arg(value_name = "NAME")]
    pub name: String,
}

#[derive(Debug, Args)]
pub struct EngineAdd {
    /// Name of the external engine, with only lowercase letters, digits and `_`.
    #[arg(value_name = "NAME")]
    pub name: String,
    /// Type of the external engine: `trino`, `spark` (Spark Connect) or `flink` (SQL Gateway).
    #[arg(long = "type", value_name = "TYPE", default_value = "trino")]
    pub kind: String,
    /// URL of the Trino coordinator, such as `https://trino.example:8443`, of the Spark Connect server, such as
    /// `sc://spark.example:15002`, or of the Flink SQL Gateway, such as `https://flink.example:8083`.
    #[arg(long, value_name = "URL")]
    pub url: String,
    /// User in Trino or Spark. It is required for Trino.
    #[arg(long, value_name = "USER")]
    pub user: Option<String>,
    /// Name of the environment variable that contains the bearer token. The token is not stored.
    #[arg(long, value_name = "VARIABLE", conflicts_with = "password_env")]
    pub token_env: Option<String>,
    /// Name of the environment variable that contains the password, for Trino.
    #[arg(long, value_name = "VARIABLE")]
    pub password_env: Option<String>,
    /// Name of the catalog in Trino. The default is `lake`. Spark and Flink use the names of the catalogs of the lake.
    #[arg(long, value_name = "NAME")]
    pub catalog: Option<String>,
    /// URL of the Iceberg REST server of the lake, for Spark and Flink. The default is the server on the local machine.
    #[arg(long, value_name = "URL")]
    pub lake_url: Option<String>,
    /// Execution mode of Flink: `streaming`, the default of Flink, or `batch`.
    #[arg(long, value_name = "MODE")]
    pub mode: Option<String>,
    /// Replaces the external engine with the same name.
    #[arg(long)]
    pub replace: bool,
}

#[derive(Debug, Subcommand)]
pub enum PipelineVerb {
    /// Creates and starts a pipeline.
    ///
    /// The command validates the tables and the name. The pipeline runs until it is suspended or dropped.
    Create(PipelineCreate),
    /// Lists the pipelines and their states.
    List,
    /// Describes a pipeline: its query, its state and, after an error, the last lines of its log.
    Describe(PipelineName),
    /// Suspends a pipeline and stores a checkpoint.
    Suspend(PipelineName),
    /// Resumes a pipeline from its last checkpoint. It then processes the commits made in the meantime.
    Resume(PipelineName),
    /// Stops and drops a pipeline. The rows of the target table are not deleted.
    Drop(PipelineName),
}

#[derive(Debug, Args)]
pub struct PipelineName {
    #[arg(value_name = "NAME")]
    pub name: String,
}

#[derive(Debug, Args)]
pub struct PipelineCreate {
    #[arg(value_name = "NAME")]
    pub name: String,
    /// Query of the pipeline: `INSERT INTO t SELECT … FROM s`.
    #[arg(long, value_name = "SQL", conflicts_with = "file", required_unless_present = "file")]
    pub query: Option<String>,
    /// File that contains the query of the pipeline.
    #[arg(long, value_name = "FILE")]
    pub file: Option<PathBuf>,
    /// Number of parallel subtasks of the pipeline.
    #[arg(long, value_name = "N", default_value_t = 1)]
    pub parallelism: u32,
    /// Truncates the target table before the pipeline starts. By default, the command fails if the target table has
    /// rows.
    #[arg(long)]
    pub empty_target: bool,
    /// Branch of the source and target tables. Only `main` has a change data feed for the source.
    #[arg(long = "ref", value_name = "REF", default_value = "main")]
    pub on: String,
}

#[derive(Debug, Args)]
pub struct Changes {
    /// Table name: `table`, `schema.table` or `catalog.schema.table`.
    #[arg(value_name = "TABLE")]
    pub table: String,

    /// Branch of the table. Only `main` has a change data feed.
    #[arg(long = "ref", value_name = "REF", default_value = "main")]
    pub on: String,

    /// Start of the range, as a sequence number (exclusive). A position of `follow` is also valid.
    #[arg(long, value_name = "SEQ")]
    pub after: i64,

    /// End of the range, as a sequence number (inclusive). The default is the latest commit in the change data feed,
    /// which has a latency of about one second.
    #[arg(long, value_name = "SEQ")]
    pub until: Option<i64>,
}

#[derive(Debug, Args)]
pub struct Follow {
    /// Table name: `table`, `schema.table` or `catalog.schema.table`.
    #[arg(value_name = "TABLE")]
    pub table: String,

    /// Branch of the table. Only `main` has a change data feed.
    #[arg(long = "ref", value_name = "REF", default_value = "main")]
    pub on: String,

    /// Start position, as a sequence number (exclusive). By default, the command first prints an initial snapshot of
    /// the table.
    #[arg(long, value_name = "SEQ", conflicts_with_all = ["latest", "since"])]
    pub after: Option<i64>,

    /// Starts after the latest commit, without an initial snapshot.
    #[arg(long, conflicts_with = "since")]
    pub latest: bool,

    /// Starts after a timestamp, in RFC 3339 format.
    #[arg(long, value_name = "TIME")]
    pub since: Option<String>,

    /// File of the position. The command reads the position at startup, if the file exists, and saves it after it
    /// prints each step.
    #[arg(long, value_name = "FILE")]
    pub position_file: Option<PathBuf>,

    /// Polling interval for new commits.
    #[arg(long, value_name = "DURATION", value_parser = interval, default_value = "1s")]
    pub interval: Duration,
}

#[derive(Debug, Args)]
pub struct Ingest {
    /// Table name: `table`, `schema.table` or `catalog.schema.table`.
    #[arg(value_name = "TABLE")]
    pub table: String,

    /// Branch of the table.
    #[arg(long = "ref", value_name = "REF", default_value = "main")]
    pub on: String,

    /// Input format: `json`, with one object per line, or `csv`, with a header. Columns are matched by name.
    #[arg(long, value_enum, default_value = "json")]
    pub input: Input,

    /// Name of the idempotency key of the producer. Each version is applied once, and a new run resumes from the last
    /// committed version.
    #[arg(long, value_name = "ID")]
    pub app_id: Option<String>,

    /// Column with the version of each row, which cannot decrease. The default version is the line number.
    #[arg(long, value_name = "COLUMN", requires = "app_id")]
    pub version_column: Option<String>,

    /// Key columns, for an upsert. The rows with a matching key are replaced, and the others are inserted.
    #[arg(long, value_name = "COLUMNS", value_delimiter = ',')]
    pub upsert_on: Vec<String>,

    /// Commit interval, which is the maximum time that a row stays in the buffer. With a version column, the rows of
    /// the latest version wait for the next version.
    #[arg(long, value_name = "DURATION", value_parser = interval, default_value = "1s")]
    pub commit_every: Duration,

    /// Flush threshold of the buffer, in bytes.
    #[arg(long, value_name = "BYTES", default_value_t = 64 << 20)]
    pub max_bytes: usize,

    /// Number of lines in each batch.
    #[arg(long, value_name = "LINES", default_value_t = 1024)]
    pub batch_lines: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Input {
    Json,
    Csv,
}

fn interval(text: &str) -> metalake_client::Result<Duration> {
    match text.strip_suffix("ms") {
        Some(millis) => millis
            .parse()
            .map(Duration::from_millis)
            .map_err(|_| metalake_client::Error::new(metalake_errors::MalformedDuration::new(text))),
        None => duration(text),
    }
}

#[derive(Debug, Subcommand)]
pub enum IcebergVerb {
    /// Sets the on-commit mode of the tables, in one commit. The Iceberg REST server then generates the metadata after
    /// each commit.
    OnCommit(IcebergTables),
    /// Restores the default on-load mode. The Iceberg REST server then generates the metadata when a client loads the
    /// table.
    OnLoad(IcebergTables),
    /// Lists the tables in on-commit mode, with the number of commits without Iceberg metadata.
    Status {
        /// Branch or tag.
        #[arg(long = "ref", value_name = "REF", default_value = "main")]
        on: String,
    },
    /// Runs the Iceberg REST server in the foreground, until Ctrl-C.
    ///
    /// Use this server for external engines on other machines: Spark, Trino, Flink, DuckDB or PyIceberg. For a local
    /// engine, MetaLake starts a local server.
    Serve(IcebergServe),
    /// Stops the local Iceberg REST server. `metalake stop` also stops it.
    Stop,
    /// Prints the configuration of an external engine, in its native format.
    ///
    /// The format is YAML for PyIceberg, SQL statements for DuckDB and Flink, `spark-defaults.conf` properties for
    /// Spark, and a catalog file for Trino. The command starts a local Iceberg REST server if none is running. The
    /// server uses the same port after a restart, unless the port is in use.
    Connect(IcebergConnect),
}

#[derive(Debug, Args)]
pub struct IcebergConnect {
    /// Type of the external engine.
    #[arg(value_enum)]
    pub engine: EngineName,
    /// Name of the lake in the engine, as in `lake.db.t`.
    #[arg(long, default_value = "lake")]
    pub name: String,
    /// URL of a remote Iceberg REST server, such as `https://iceberg.example:8181`. The command then does not start a
    /// local server. `METALAKE_ICEBERG_TOKEN` contains the token of the remote server. The server provides storage
    /// credentials only to clients with the token.
    #[arg(long, value_name = "URI")]
    pub uri: Option<String>,
    /// Branch or tag of the connection. A connection to a tag is read-only.
    #[arg(long = "ref", value_name = "REF", default_value = "main")]
    pub on: String,
    /// Catalog of the lake for the connection. Its schemas are the namespaces of the engine, as in `lake.demo.t`.
    #[arg(long, value_name = "CATALOG", default_value = "workspace")]
    pub catalog: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum EngineName {
    Pyiceberg,
    Duckdb,
    Spark,
    Flink,
    Trino,
}

impl From<EngineName> for metalake_client::Engine {
    fn from(name: EngineName) -> Self {
        match name {
            EngineName::Pyiceberg => Self::PyIceberg,
            EngineName::Duckdb => Self::DuckDb,
            EngineName::Spark => Self::Spark,
            EngineName::Flink => Self::Flink,
            EngineName::Trino => Self::Trino,
        }
    }
}

#[derive(Debug, Args)]
pub struct IcebergServe {
    /// Listen address of the server. With port 0, the server selects a free port and prints it in the first line.
    #[arg(long, value_name = "ADDRESS", default_value = "127.0.0.1:8181")]
    pub listen: String,
    /// Generates the Iceberg metadata of the tables in on-commit mode. If the lake has several servers, only the leader
    /// generates it.
    #[arg(long, value_enum, default_value_t = Switch::On)]
    pub materialize: Switch,
    /// Runtime file of the server, for client discovery. The server creates the file at startup and deletes it at
    /// shutdown. The shutdown token is the value of `METALAKE_ICEBERG_TOKEN`.
    #[arg(long, value_name = "FILE", hide = true)]
    pub runtime_file: Option<PathBuf>,
    /// Uses a free port if the port of the listen address is in use. Clients use this option to start the local server
    /// of the lake.
    #[arg(long, hide = true)]
    pub or_any_port: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Switch {
    On,
    Off,
}

#[derive(Debug, Args)]
pub struct IcebergTables {
    /// Table names, such as `schema.table`.
    #[arg(required = true, value_name = "TABLE")]
    pub tables: Vec<String>,
    /// Branch of the tables.
    #[arg(long = "ref", value_name = "REF", default_value = "main")]
    pub on: String,
}

#[derive(Debug, Args)]
pub struct Retain {
    /// Branch of the retention policy.
    #[arg(value_name = "REF")]
    pub on: Option<String>,

    /// Age limit of the retained commits, such as `30d`, `12h`, `15m` or `45s`.
    #[arg(long, value_name = "AGE", value_parser = duration)]
    pub max_age: Option<Duration>,

    /// Minimum number of snapshots of the branch to retain, over all its tables.
    #[arg(long, value_name = "N")]
    pub min_snapshots: Option<i32>,

    /// Sequence number of the oldest commit to retain.
    #[arg(long, value_name = "SEQ")]
    pub min_seq: Option<i64>,

    /// Grace period of the lake, which is the time between the expiration of a file and its deletion from storage. It
    /// must be longer than the longest query.
    #[arg(long, value_name = "AGE", value_parser = duration)]
    pub grace: Option<Duration>,
}

fn duration(text: &str) -> metalake_client::Result<Duration> {
    metalake_client::duration(text)
}

#[derive(Debug, Args)]
pub struct Maintain {
    /// Maintenance task. By default, all the tasks run in this order, except `strays`.
    #[arg(value_enum)]
    pub task: Option<Task>,

    /// Branch, for `flush`, `compact`, `footers` and `strays`.
    #[arg(long = "ref", value_name = "BRANCH")]
    pub on: Option<String>,

    /// Table, for `flush`, `compact` and `footers`. It is required for `strays`.
    #[arg(long, value_name = "TABLE")]
    pub table: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Task {
    /// Stores the commit timestamps permanently, before PostgreSQL discards them.
    Times,
    /// Writes the inline files of a table to storage, if they exceed its size or age limit.
    Flush,
    /// Rewrites the small files and the files with deleted rows.
    Compact,
    /// Caches the footers of the files written by other engines, for query planning.
    Footers,
    /// Removes the expired snapshots, and adds their files to the deletion queue.
    Expire,
    /// Deletes the expired files after the grace period.
    Sweep,
    /// Deletes the orphan files of failed writes.
    Orphans,
    /// Marks the old orphan files in the directory of one table, and `orphans` then deletes them. This task is not part
    /// of the default run.
    Strays,
}

#[derive(Debug, Args)]
pub struct Log {
    /// Branch or tag.
    #[arg(default_value = "main", value_name = "REF")]
    pub on: String,

    /// Maximum number of commits or snapshots.
    #[arg(long, default_value_t = 20)]
    pub limit: u32,

    /// Table name, to list its snapshots instead of the commits.
    #[arg(long, value_name = "TABLE")]
    pub table: Option<String>,
}

#[derive(Debug, Args)]
pub struct Register {
    /// Path or URL of the directory in the storage of the lake, such as `/user/hive/warehouse/sales`. For a registered
    /// table, the default is the original directory.
    pub source: Option<String>,

    /// Table name: `table`, `schema.table` or `catalog.schema.table`. The first run creates the table.
    #[arg(long = "as", value_name = "TABLE")]
    pub table: String,

    /// Partition column and its type, such as `dt:date`. Repeat the option for each column, in the order of the
    /// partition directories. The types are `string`, `int`, `long`, `date` and `boolean`. For a new table, the default
    /// is partition discovery from the `k=v` directories. For a registered table, the default is its partition columns.
    #[arg(long, value_name = "COLUMN:TYPE")]
    pub partition: Vec<String>,

    /// Transfers the ownership of the directory to the table. Maintenance then deletes the expired files. Do not adopt
    /// a directory that other systems read.
    #[arg(long)]
    pub adopt: bool,

    /// Table location, for the new files. The default is the warehouse.
    #[arg(long, value_name = "URL")]
    pub location: Option<String>,

    /// Performs a dry run, which reports the valid and the rejected files without a commit.
    #[arg(long)]
    pub check: bool,

    /// Branch of the table.
    #[arg(long = "ref", value_name = "BRANCH")]
    pub on: Option<String>,
}

#[derive(Debug, Args)]
pub struct RegisterSchema {
    /// Path or URL of the parent directory in the storage of the lake, such as `/user/hive/warehouse/sales.db`.
    pub source: String,

    /// Schema name: `schema` or `catalog.schema`. If the schema does not exist, the command creates it with its tables.
    #[arg(long = "as", value_name = "SCHEMA")]
    pub schema: String,

    /// Transfers the ownership of each subdirectory to its table. Maintenance then deletes the expired files.
    #[arg(long)]
    pub adopt: bool,

    /// Performs a dry run, which reports the valid and the rejected files without a commit.
    #[arg(long)]
    pub check: bool,

    /// Branch of the tables.
    #[arg(long = "ref", value_name = "BRANCH")]
    pub on: Option<String>,
}

#[derive(Debug, Args)]
pub struct Merge {
    pub branch: String,

    /// Performs a dry run, which returns the result of the merge, or the conflict, without applying it.
    #[arg(long)]
    pub check: bool,

    /// Table to merge, such as `schema.table`. Repeat the option for each table. The other tables of the branch are
    /// rebased onto the merge commit.
    #[arg(long = "table", value_name = "TABLE")]
    pub tables: Vec<String>,

    /// Allows the partial merge of commits that also changed other tables.
    #[arg(long)]
    pub split: bool,

    /// Commit message of the merge.
    #[arg(short, long)]
    pub message: Option<String>,

    /// Commit author of the merge. The default is the `METALAKE_AUTHOR` environment variable, or the operating system
    /// user.
    #[arg(long)]
    pub author: Option<String>,
}

#[derive(Debug, Subcommand)]
pub enum RefVerb {
    /// Lists the branches or the tags.
    List,
    /// Creates a branch or a tag. The default starting point is `main`.
    Create {
        name: String,
        /// Starting point: a branch, a tag, or a commit such as `main@1234`.
        #[arg(long, value_name = "REF")]
        from: Option<String>,
    },
    /// Deletes a branch or a tag. The name of a deleted branch or tag cannot be reused.
    Delete {
        name: String,
        /// Confirms the deletion.
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Debug, Args)]
pub struct Sql {
    /// SQL statements, separated by `;`. By default, the command reads the statements from stdin.
    pub sql: Option<String>,

    /// File that contains the SQL statements.
    #[arg(short, long, value_name = "FILE", conflicts_with = "sql")]
    pub file: Option<PathBuf>,
}

#[derive(Debug, Args)]
pub struct Init {
    /// Directory of a new local lake, or connection string of an existing PostgreSQL server, such as
    /// `postgresql://user@host/db`. A local lake has its own PostgreSQL server. The connection string cannot contain
    /// the password. MetaLake reads it from the `PGPASSWORD` environment variable.
    pub catalog: String,

    /// Location of the data files: a URL, such as `s3://bucket/prefix`, or a local directory. It is required with an
    /// existing PostgreSQL server. For a local lake, the default is its `data` directory.
    pub warehouse: Option<String>,

    /// PostgreSQL schema of the catalog. Lakes in the same database must have different schemas.
    #[arg(long)]
    pub schema: Option<String>,

    /// Authentication method of an existing PostgreSQL server. `aws-iam`, `gcp-iam` and `azure-entra` use a token of
    /// the cloud identity of the client. `metalake.toml` stores the method. The default is the password in
    /// `PGPASSWORD`. MetaLake sends a token only to a server with a verified certificate. For a token, the default is
    /// `sslmode=verify-full`, and the connection string can select `verify-ca`.
    #[arg(long, value_name = "AUTH", value_parser = ["password", "aws-iam", "gcp-iam", "azure-entra"])]
    pub auth: Option<String>,
}

#[derive(Debug, Args)]
pub struct Ui {
    /// Port of MetaLake UI. The default is the same port in each run, or a free port if it is in use. The command fails
    /// if the specified port is in use.
    #[arg(long)]
    pub port: Option<u16>,
    /// Prints the URL without opening the browser.
    #[arg(long)]
    pub no_browser: bool,
}
