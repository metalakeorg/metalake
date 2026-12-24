# Changelog

What each version published on PyPI as `metalake` brings to whoever installs it. The work behind each line is in its
pull request; the decisions, in the ADRs.

## 0.15.0

Not released yet.

### Catalog

- **Retry the connection to PostgreSQL for up to 3 minutes.** Queries and commits sent during a restart or a failover wait for it. Was: `POSTGRES_CONNECT_FAILED` at once
- **Rerun a catalog read whose connection drops.** Was: `POSTGRES_CONNECTION_LOST`
- **Resend a commit with `idempotent=` whose connection drops, for up to 3 minutes.** It applies once. Was: 3 tries with no pause
- **Close a connection to PostgreSQL that stops responding after 25 s.** Was 2 hours
- **Time out a new connection to PostgreSQL.** 5 s for TCP, 30 s for login. Was: no limit
- **Keep the files of an unfinished write for 24 hours.** `maintain orphans` deletes them after that. Was 1 hour

### Iceberg

- **The REST service retries the connection to PostgreSQL for up to 30 s.** Was: an error at once

### Rust API

- **`CatalogConfig::recovery` sets the wait.** 3 minutes by default; a struct literal needs the new field
- **`metalake_pg::Pool::get_within` waits for a connection**

### Fixes

- **A commit sent and never answered stays `POSTGRES_CONNECTION_LOST`.** Could end as `POSTGRES_CONNECT_FAILED`, as if never sent
- **A long write is refused if `maintain orphans` deleted one of its files.** Was: committed, and reads of the table failed
- **`lake.sql` skips the files and row groups a join rules out.** Was: read them all

## 0.14.0

Released on 2026-12-15.

### Upgrading from 0.13.1

- **Run `metalake migrate`.** Protocol 3 → 4. Clients of 0.13 refuse a migrated catalog; upgrade them together
- **Run `metalake maintain footers`.** For tables registered before 0.14.0

### Engines

- **Skip files by any column.** Was the first cluster key only
- **Skip files by several columns at once.** `WHERE day = '2026-12-01' AND country = 'ES'`
- **Skip files by every type with bounds.** Adds boolean, date, time, timestamp, decimal, binary, UUID, `float` and `double`; the last two only by `=` or a range closed at both ends
- **`DELETE` and `UPDATE` skip files the same way**

### SQL

- **`REGISTER TABLE` keeps Parquet footers in the catalog.** Up to 64 KB per file; filtered reads no longer open each file for its footer

### Rust API

- **`Scan::filter` adds a range.** Was: replaced the previous one
- **`metalake_pg::Protocol::plan` takes `&[Prune]`.** Was `Option<&Prune>`

### Fixes

- **`metalake maintain footers` fills registered files.** Were skipped

## 0.13.1

Released on 2026-12-14.

### Rust API

- **Resolve a lake's remote paths with the host's own credentials.** `Lake::resolving(resolver)` gives a lake a `CredentialResolver` of its host, for its storages, its sessions' and its servers', instead of its file's or the environment's ([#118](https://github.com/metalakeorg/metalake/pull/118))

### Fixes

- **Fix `metalake migrate` of a catalog from before 0.13.** Its functions went in before the `remote_path` table they name, and the migration failed with `type "remote_path" does not exist` ([#119](https://github.com/metalakeorg/metalake/pull/119))

## 0.13.0

Released on 2026-12-14.

Remote paths: tables registered in place from stores outside the warehouse, read and never written there.

### Upgrading from 0.12.2

- **Run `metalake migrate`.** The catalog moves to protocol 3 and `writer_version` 5, and gains `remote_path`. A client of 0.12 refuses a migrated catalog ([#113](https://github.com/metalakeorg/metalake/pull/113))

### SQL

- **Create a remote path.** `CREATE REMOTE PATH acme URL 's3://acme/datos/' CREDENTIAL acme`: a prefix of another store and the name of its credential, never the secret ([#113](https://github.com/metalakeorg/metalake/pull/113))
- **List and drop remote paths.** `SHOW REMOTE PATHS`; `DROP REMOTE PATH acme`, refused while a table holds a file under it ([#113](https://github.com/metalakeorg/metalake/pull/113))
- **Register in place from a remote path.** `REGISTER TABLE ventas FROM 's3://acme/datos/ventas'`: no byte copied; what the table writes goes to the warehouse ([#113](https://github.com/metalakeorg/metalake/pull/113))

### CLI

- **Name a remote path's credential.** `metalake credential add acme --option aws_region=eu-west-1 --option-env aws_secret_access_key=ACME_SECRET` writes `[credentials.acme]` in `metalake.toml`; `list`, `remove` ([#113](https://github.com/metalakeorg/metalake/pull/113))
- **Give a credential through the environment.** `METALAKE_CREDENTIAL_ACME__AWS_REGION`, for a host with no `metalake.toml` ([#113](https://github.com/metalakeorg/metalake/pull/113))

### Engines

- **Read remote paths from pipelines and distributed queries.** Arroyo and Ballista resolve their credentials from the environment ([#113](https://github.com/metalakeorg/metalake/pull/113))
- **Renew a remote path's credential before it expires.** A store opened with a credential that expires is opened again with a fresh one 5 minutes before: a long session, a pipeline or the Iceberg service keeps reading ([#117](https://github.com/metalakeorg/metalake/pull/117))

### Iceberg

- **Vend a read-only credential for a table's remote source.** Narrowed to its prefix for every caller; S3 needs a role (`metalake_s3_role_arn`), else the load that asks is refused ([#113](https://github.com/metalakeorg/metalake/pull/113))

## 0.12.2

Released on 2026-12-13.

### Fixes

- **`register`: files that carry Parquet field ids keep them.** Were renumbered, and columns could read each other's values. Ids that disagree with the table or between files: `INVALID_REGISTER_FIELD_ID`

## 0.12.1

Released on 2026-12-13.

### Fixes

- **A table or schema created where no namespace is: `CATALOG_NOT_FOUND`, `SCHEMA_NOT_FOUND` or `NAMESPACE_STATE_MISMATCH.DROPPED`.** Was `MERGE_NAMESPACE_VIOLATION`. Names the first missing level. SQLSTATE unchanged
- **`MERGE_NAMESPACE_VIOLATION`: merges and rebases only.** Schema and table by name; no table id, no `seq`
- **`NAMESPACE_NOT_EMPTY`: schema by name**, not as an array
- **Python: exception notes without source paths.** `SQLSTATE 22023`, not `SQLSTATE 22023 (crates/…/postgres.rs:46)`

## 0.12.0

Released on 2026-12-13.

### Upgrading from 0.11.1

- **Default catalog: `workspace`, not `default`.** `t` is `workspace.default.t`; `demo.t` is `workspace.demo.t`. New lakes get `workspace` and `workspace.default`. Existing lakes keep `default`: name their tables in full (`default.demo.t`). The Iceberg warehouse without a catalog, `--catalog` and `catalog=` default to `workspace`
- **DataFusion errors map to conditions.** `TABLE_NOT_FOUND`, `COLUMN_NOT_FOUND`, `FUNCTION_NOT_FOUND`, `INVALID_QUERY`… instead of `DATAFUSION_ERROR`. Wrong use exits 2, not 1; Python raises `UsageError`. `DATAFUSION_ERROR` remains for unrecognized errors
- **Postgres errors map to conditions** by SQLSTATE and constraint, instead of `POSTGRES_ERROR`
- **Ref names are never reused (BR-3).** `create_ref` returns `REF_ALREADY_EXISTS` (`.DELETED` for a deleted ref): SQLSTATE 22023, exit 2. Was Postgres 23505, exit 1

### New conditions

- `UNSUPPORTED_SQL_FEATURE`, `INVALID_QUERY`, `INVALID_ARGUMENT_VALUE`, `INVALID_FUNCTION_ARGUMENTS`, `FUNCTION_NOT_FOUND`, `PREPARED_STATEMENT_NOT_FOUND`, `INVALID_STATEMENT_PARAMETER`, `INVALID_CONFIGURATION`, `FILE_FORMAT_INVALID`, `NUMERIC_OVERFLOW`, `AMBIGUOUS_REFERENCE`, `RESOURCES_EXHAUSTED`, `PERMISSION_DENIED`, `REF_ALREADY_EXISTS`

### UI

- Errors show their condition: `metalake (usage): [TABLE_NOT_FOUND] …`
- Collapsible details: SQLSTATE, retry, instance, `params`

### Catalog installation

- `metalake_pg::seed`: adds `workspace.default` to a catalog installed with `metalake_pg::init`. Idempotent

## 0.11.1

Released on 2026-12-12.

Pipelines run in an Arroyo cluster deployed on its own, for clients with no machine of their own to run them on.

### Pipelines

- **Run pipelines in an Arroyo cluster with `METALAKE_ARROYO_URL`.** `CREATE`, `ALTER … SUSPEND|RESUME`, `DESCRIBE` and `DROP PIPELINE` drive the cluster through its REST API; the cluster's own environment is the lake's catalog and storage ([#108](https://github.com/metalakeorg/metalake/pull/108))
- **Sign in to a cluster behind Google's identity with `METALAKE_ARROYO_AUTH=gcp-iam`.** An ID token of the client's own identity for the cluster's URL, as Cloud Run takes it; sent only over https ([#108](https://github.com/metalakeorg/metalake/pull/108))

### Fixes

- **Fix a catalog connection that does not open saying only that it failed.** It is `POSTGRES_CONNECT_FAILED`, with why

## 0.11.0

Released on 2026-12-11.

### Upgrading from 0.10.3

- **Error messages changed.** Read `e.condition` and `e.params` (Python) or `condition` and `params` (`--format json`), not the text
- **Python: one exception class per condition** (`except TableNotFound`). `UsageError`, `ConflictError`, `UnknownOutcomeError`, `rule`, `code`, `retryable` and `done` are kept
- **CLI: refused arguments are `INVALID_CLI_ARGUMENTS`.** Exit 2; a problem object with `--format json`
- **CLI: the exit code follows the condition's kind.** A wrong use, such as a ref not found, exits 2, not 1
- **`engine check`: new column `condition`; `said` is dry.** Exit code unchanged
- **psql: a protocol refusal's MESSAGE is its condition's template**, after `metalake conflict:` / `metalake invalid:`
- **Warnings: one shape**, `<source>: <event>[, <name> <value>]…[: <cause>]`

### Fixes

- **`CREATE DATABASE` no longer crashes the session:** `UNSUPPORTED_CREATE_CATALOG`
- **`REGISTER`, `engine check`, the Notebook and the UI's events keep the condition** instead of its text

## 0.10.3

Released on 2026-12-08.

### Upgrading from 0.10.2

- **Under `USING duckdb`, write `"default".demo.t` where you wrote `lake.demo.t`.** DuckDB attaches each catalog by its own name, as Spark and Flink do; `demo.t` and `t` are unchanged ([#102](https://github.com/metalakeorg/metalake/pull/102))

### Fixes

- **Fix `USING duckdb` seeing only the catalog `default`.** `test.default.events` is read on DuckDB as on the lake's own engine, and a lake whose `default` was dropped still reads its other catalogs ([#102](https://github.com/metalakeorg/metalake/pull/102))

## 0.10.2

Released on 2026-12-07.

### Upgrading from 0.10.1

- **Run `metalake migrate`.** Catalogs not migrated keep serializing their commits ([#101](https://github.com/metalakeorg/metalake/pull/101))

### UI

- **Refresh the live catalog every 2 s.** It no longer listens for notifications ([#101](https://github.com/metalakeorg/metalake/pull/101))

### Fixes

- **Fix commits to distinct tables serializing on one database-wide lock.** Commits no longer send `NOTIFY` (specification revision 0.8) ([#101](https://github.com/metalakeorg/metalake/pull/101))

## 0.10.1

Released on 2026-12-03.

Planning no longer grows with the size of a table, and a session opens in tens of milliseconds.

### Upgrading from 0.10.0

- **Run `metalake migrate` to get the new planning index.** Catalogs created by 0.10.0 work without it, and plan as slowly as before until migrated ([#98](https://github.com/metalakeorg/metalake/pull/98))

### Fixes

- **Fix performance issue where planning a pruned query read every file of the catalog.** A query selecting 100 files of a table of 100,000 spent 217 ms in PostgreSQL, and now spends under 1 ms ([#98](https://github.com/metalakeorg/metalake/pull/98))
- **Fix slow session start caused by PostgreSQL JIT compilation of catalog queries.** MetaLake's connections now turn JIT off: opening a session took about 800 ms, and now takes about 60 ms ([#99](https://github.com/metalakeorg/metalake/pull/99))

## 0.10.0

Released on 2026-12-03.

Register existing tables and schemas from SQL, and evolve a table's partitioning and schema from SQL and the Iceberg service.

### Upgrading from 0.9.0

- **This release requires running catalog migration.** MetaLake will not open a lake if its catalog's protocol version isn't compatible with the client. Before running the new version you will be required to run `metalake migrate`, with the new version. The older version of MetaLake will not work with the new catalog version ([#94](https://github.com/metalakeorg/metalake/pull/94))
- **No longer allow `@` in branch and tag names** ([#94](https://github.com/metalakeorg/metalake/pull/94))

### Migration

- **Add support for the `REGISTER TABLE` statement to register existing Parquet files as a table.** `REGISTER TABLE tienda.ventas FROM '/user/hive/warehouse/tienda.db/ventas'` does what `metalake register` does, on the session's branch ([#86](https://github.com/metalakeorg/metalake/pull/86))
- **Add support for the `REGISTER SCHEMA` statement to register every table under a prefix.** Also `metalake register-schema` and `lake.register_schema` ([#90](https://github.com/metalakeorg/metalake/pull/90))
- **Add support for paths relative to the lake's store.** `/user/hive/warehouse/sales` resolves against the store's scheme and authority; a full URL still works ([#86](https://github.com/metalakeorg/metalake/pull/86))
- **Add support for inferring partition columns from `k=v` directories.** Partition types are inferred as `date`, `int`, `long` or `string`; a declared partition overrides them ([#86](https://github.com/metalakeorg/metalake/pull/86))
- **Add support for incremental registration.** Running `REGISTER TABLE tienda.ventas` again with no source adds only the new files from the table's recorded source ([#86](https://github.com/metalakeorg/metalake/pull/86), [#88](https://github.com/metalakeorg/metalake/pull/88))
- **Add `read_orc` table function for reading ORC files written by Hive.** Hive transactional (ACID) tables and partitioned directories are not supported ([#89](https://github.com/metalakeorg/metalake/pull/89))

### SQL

- **Add support for `ALTER TABLE ... ADD PARTITION FIELD`, `DROP PARTITION FIELD` and `REPLACE PARTITION FIELD`** ([#91](https://github.com/metalakeorg/metalake/pull/91))

### Iceberg

- **Add support for the `add-spec` and `set-default-spec` table updates** ([#91](https://github.com/metalakeorg/metalake/pull/91))
- **Add support for the `add-schema` and `set-current-schema` table updates.** Clients can add, drop and rename top-level columns, widen a type and drop a not-null constraint; other changes are rejected with `400 Bad Request` ([#92](https://github.com/metalakeorg/metalake/pull/92))

### Python API

- **Add support for `ref@point` in `lake.on`.** `lake.on("main@1234")` reads every table as of commit 1234, as `USE BRANCH main AS OF 1234` does; writes are rejected ([#93](https://github.com/metalakeorg/metalake/pull/93))

### UI

- **Add syntax highlighting for `REGISTER TABLE` and `CREATE CATALOG` to the Query editor** ([#87](https://github.com/metalakeorg/metalake/pull/87))

### Fixes

- **Fix incorrect results when listing schemas and tables in `information_schema` at a point.** Schemas with no tables were missing, and tables committed after the first listing were not shown ([#94](https://github.com/metalakeorg/metalake/pull/94))
- **Fix performance issue due to redundant processing in commits to large tables.** A commit checked each added file against every file of its table: adding 1,000 files to a table of 20,000 took 17 s, and now takes 0.2 s ([#96](https://github.com/metalakeorg/metalake/pull/96))

## 0.9.0

Released on 2026-11-18.

Take over a Hadoop warehouse where it is: keep a lake on HDFS and register its existing Parquet tables in place, and send statements to Spark and Flink.

### Upgrading from 0.8.0

- **Migrate each lake once.** The catalog's format moves to 0.5, which knows the prefixes a table owns besides its location: a lake made with 0.8.0 is refused until `metalake migrate` (or `metalake.migrate()`) runs on it, once. After that, a client of 0.8.0 is refused by it, so upgrade every client of the lake together ([#82](https://github.com/metalakeorg/metalake/pull/82))

### Migration

- **Register existing Parquet files as a table, in place.** `metalake register hdfs://nn/warehouse/sales --as db.sales --partition dt:date`, or `lake.register(source, "db.sales", partition={"dt": "date"})`, makes the files under a prefix of the lake's store a table's with no byte copied: a Hive table's directory, say, its partition values read from its `k=v` directories and its columns matched by name in files with no field ids. Hidden files (`_SUCCESS`, `.staging`) are skipped; any other file that is not Parquet, or does not fit the table, refuses the run, which commits nothing and says which file and why. `--check` says what a run would do. A run again adds only the files that are new, so a table its old writer still appends to can follow it ([#82](https://github.com/metalakeorg/metalake/pull/82))
- **Adopt the files a table was registered from.** By default the source stays its old writer's: upkeep never deletes there. With `--adopt` the table owns the source too, so `maintain` may delete what it no longer reads there, and `maintain strays` lists the source as well as the table's location. Adopt once the old writer has stopped ([#82](https://github.com/metalakeorg/metalake/pull/82))

### Storage

- **Keep a lake's files on HDFS.** `metalake init <postgres> hdfs://nameservice1/lake`, or `viewfs://`: tables are written, read, branched, merged and maintained there as on an object store. The cluster's configuration comes from `HADOOP_CONF_DIR` and the identity from the process's Kerberos ticket; neither enters the catalog ([#81](https://github.com/metalakeorg/metalake/pull/81))
- **Ask for `strays` from the command line.** `metalake maintain strays --table db.t` lists a table's location for objects nothing knows, as Python's `lake.maintain("strays", table=...)` does ([#81](https://github.com/metalakeorg/metalake/pull/81))

### Iceberg

- **Connect Spark, Trino, Flink or PyIceberg to a lake on HDFS.** `metalake iceberg connect <engine>` and `lake.iceberg` read it through Hadoop's file system with no credentials vended; Trino's file names the cluster's `core-site.xml` and `hdfs-site.xml` in `hive.config.resources`. DuckDB, which reads no HDFS, is refused saying which engines do ([#81](https://github.com/metalakeorg/metalake/pull/81))

### Engines

- **Run statements on Spark with `USING`.** Name a Spark Connect server once, `metalake engine add spark_prod --type spark --url "sc://spark.example:15002/;use_ssl=true" --lake-url http://lake.example:8181` or `lake.add_engine("spark_prod", type="spark", url=..., lake_url=...)`, then `USING spark_prod SELECT … FROM demo.sales.orders`: Spark is given the lake's catalogs under their own names, on the session's branch, so it reads and writes `dev` when the session is on `dev` ([#78](https://github.com/metalakeorg/metalake/pull/78))
- **Run statements on Flink with `USING`.** Name a Flink SQL Gateway once, `metalake engine add flink_prod --type flink --url https://flink.example:8083 --mode batch --lake-url http://lake.example:8181` or `lake.add_engine("flink_prod", type="flink", url=..., mode="batch", lake_url=...)`, then `` USING flink_prod SELECT … FROM `default`.sales.orders ``: Flink is given the lake's catalogs under their own names, on the session's branch. A query in streaming does not end and is refused, saying to run it in batch ([#79](https://github.com/metalakeorg/metalake/pull/79))
- **Check that Spark or Flink reaches the lake.** `metalake engine check spark_prod` says apart whether MetaLake reaches the engine and whether the engine reaches the lake's Iceberg server at its `lake_url` ([#78](https://github.com/metalakeorg/metalake/pull/78), [#79](https://github.com/metalakeorg/metalake/pull/79))

### Fixes

- **Fix Spark's and Flink's writes to GCS where `GOOGLE_APPLICATION_CREDENTIALS` names a file with a quota project.** Google refused them (`serviceusage.services.use`): `lake.iceberg.spark()`, `lake.iceberg.flink()` and their profiles start the JVM billing no project for the token MetaLake vends ([#77](https://github.com/metalakeorg/metalake/pull/77))
- **Fix slow sessions and schema changes on a lake with several branches.** Opening a session, and every `CREATE` or `ALTER`, re-read the namespaces of the whole lake once per branch. In the Query editor, a run started while one was still on its `CREATE TABLE` cancelled that one, so the `INSERT` after it was lost ([#80](https://github.com/metalakeorg/metalake/pull/80))

## 0.8.0

Released on 2026-11-17.

Group a lake's schemas in catalogs under one branch, and choose the branch or tag in the session, never in a table's name.

### Upgrading from 0.7.0

- **Name tables without their ref.** `main.demo.t` now means the catalog `main`, not the branch: choose the ref with the selector, `USE BRANCH dev`, `lake.on("dev")` or `--ref`, and read the past with `USE BRANCH main AS OF 1234`. A lake made before 0.8.0 is not read by these rules: make a new one ([#73](https://github.com/metalakeorg/metalake/pull/73))
- **Ask for `catalog@ref` as an Iceberg warehouse.** An engine connected to a ref asks for `default@dev`, not `dev`; `metalake iceberg connect` and `lake.iceberg` write it for you ([#73](https://github.com/metalakeorg/metalake/pull/73))

### SQL

- **Group schemas in catalogs.** A table is `catalog.schema.table`, `demo.t` is `default.demo.t`, and a branch covers every catalog. `CREATE SCHEMA ventas.eu` makes the catalog `ventas`; `CREATE CATALOG`, `DROP CATALOG` and `SHOW CATALOGS` manage them ([#73](https://github.com/metalakeorg/metalake/pull/73))

### Iceberg

- **Connect an engine to one catalog of the lake.** `metalake iceberg connect <engine> --catalog ventas --ref dev`, or `catalog="ventas"` in `lake.iceberg`: the engine sees that catalog's schemas on that ref as its own, `lake.eu.orders` ([#73](https://github.com/metalakeorg/metalake/pull/73))

### Query

- **See MetaLake's verbs coloured in the editor.** `BRANCH`, `TAG`, `MERGE`, `SHOW`, `USE`, `LOG`, `RETAIN`, `GRACE`, `PIPELINE`, `SUSPEND`, `RESUME`, `USING` and the rest of a ref's, a pipeline's and an engine's words are keywords, as `SELECT` is ([#72](https://github.com/metalakeorg/metalake/pull/72))

## 0.7.0

Released on 2026-11-16.

Manage branches and tags in SQL, connect any Iceberg engine to a branch that follows the notebook's selector, and run DuckDB apart from MetaLake's process.

### SQL

- **Manage branches and tags in SQL.** `CREATE BRANCH dev [FROM main@1234]`, `MERGE BRANCH dev [DRY RUN]`, `USE BRANCH dev`, `SHOW BRANCHES`, `SHOW LOG`, `ALTER BRANCH dev RETAIN 30 DAYS` and `DROP BRANCH dev FORCE`, tags alike, in Query, `metalake sql` and `lake.sql`. In Query, `USE BRANCH` and `USE TAG` move the branch selector, and the next run starts there ([#69](https://github.com/metalakeorg/metalake/pull/69))

### Iceberg

- **Connect any Iceberg engine to a branch or tag of the lake.** The engine reads and writes that ref's namespaces and tables with no ref named in a statement; a tag is read only. Use `metalake iceberg connect <engine> --ref <ref>` ([#67](https://github.com/metalakeorg/metalake/pull/67))
- **Follow the notebook's Ref selector from one connection.** An engine from `lake.iceberg.duckdb()`, `pyiceberg()`, `spark()` or `flink()` moves with the selector and `lake.on(…)`, from its next statement, with no new connection; a write from a table loaded before a move goes to the new ref, never the old one. `ref=` pins one to a ref ([#68](https://github.com/metalakeorg/metalake/pull/68))

### Engines

- **Run `USING duckdb` on the ref the session is on.** With Query's branch selector on `dev`, `USING duckdb` reads and writes `dev`, tables only there included. Engines named in `metalake.toml` still read the ref their own catalog is connected to ([#67](https://github.com/metalakeorg/metalake/pull/67))
- **Run DuckDB in a process of its own.** `USING duckdb` sends each statement to a worker process; if DuckDB crashes there (a CPU it was not built for, a bad extension), only that statement fails, saying how DuckDB ended, and the UI, `metalake sql` or your Python keep running. The next `USING duckdb` starts it again ([#66](https://github.com/metalakeorg/metalake/pull/66))

## 0.6.0

Released on 2026-11-15.

Run SQL on more than one engine from the same query: DuckDB in-process, or engines named once for the lake.

### Query

- **Run several statements in one go.** Each statement gets its own result, browsed with `‹ Result 2 of 5 ›`; a failure stops the run and marks the rest as not run ([#62](https://github.com/metalakeorg/metalake/pull/62))

### Engines

- **Run statements on another engine with `USING`.** `USING duckdb SELECT …` runs one statement on DuckDB; `USING duckdb` alone switches until `USING metalake`. Each result names its engine. Works in Query, `metalake sql` and `lake.sql`; DuckDB runs in-process with `pip install "metalake[duckdb]"` ([#63](https://github.com/metalakeorg/metalake/pull/63))
- **Name remote engines once in `metalake.toml`.** Manage them with `metalake engine add|list|remove|check` or `lake.engine(name)`, and reach them with `USING <name>`. Secrets are never written to the file, only the variable that holds them ([#61](https://github.com/metalakeorg/metalake/pull/61), [#63](https://github.com/metalakeorg/metalake/pull/63))
- **Point an engine at an Iceberg server elsewhere** with `metalake iceberg connect <engine> --uri`, or `lake.iceberg.properties(…, uri=)` in Python ([#61](https://github.com/metalakeorg/metalake/pull/61))

## 0.5.0

### Upgrading from 0.4.0

- **A catalog's Postgres must keep each commit's time** (`track_commit_timestamp = on`, rule TT-1 of the spec):
  `metalake init` refuses one that does not, and a lake on such a server is read but no longer written until it is
  turned on. On Cloud SQL, RDS or Azure it is a database flag; on your own Postgres, `ALTER SYSTEM` and a restart
  (#55).

### SQL

- **`CREATE TABLE … AS SELECT`**, the table created and filled in one commit (#56).
- **`ALTER TABLE`:** add, drop and rename a column, widen its type, drop its `NOT NULL`, and rename the table (#56).

### Pipelines

- **A pipeline on a lake whose catalog is in the cloud:** the catalog's identity (`auth = "gcp-iam"`, `"aws-iam"`,
  `"azure-entra"`) and its verified TLS reach the pipeline, a pipeline that fails retries, and its state says
  `failing`, with the log of why (#54).

### UI

- **Catalog and Query:** a tag is picked from the branch's own tags; tables open to their columns, with an icon for
  each type, and a column's name or a table's path goes into the editor with one click; empty schemas are listed; a
  light and dark theme, switched from the sidebar (#57).

## 0.4.0

- **Catalog:** a new page to browse the lake by branch or tag: each catalog with its schemas and commits, each schema
  with its tables and properties, and each table with its columns, a sample of rows, its details and snapshots
  (#50, #51, #52).
- **Query:** the lake's tags listed below the branches; a tag picked is browsed and queried read only (#49).

## 0.3.1

- **UI:** Query's results copy to the clipboard as JSON, and show in pages of 100 (#46, #47).

## 0.3.0

- **UI:** `metalake ui` on your lake, with a live catalog and a SQL editor that reads and writes by branch (#33, #34).
- **Notebook:** JupyterLab in the UI, `pip install "metalake[notebook]"`, with `lake` ready and a branch selector
  (#35–#39, #42, #43).

## 0.2.0

### Upgrading from 0.1.0

- **A lake made by 0.1.0 is refused until it is migrated:** run `metalake migrate` (or `metalake.migrate()`) once.
  The protocol's sources changed, and revision 0.3 of the format raises the writer version to 3: a client of 0.1.0
  still reads a migrated catalog, and no longer writes it.

### Iceberg engines

- **A lake's Iceberg REST server**, ensured by the client on this machine and run by `metalake iceberg serve` (#11).
- **Engines connected in one line:** `lake.iceberg.spark()`, `duckdb()`, `pyiceberg()`, `flink()`, and
  `metalake iceberg connect <engine>` for Trino and the rest; their jars pinned and fetched once (#19).
- **Credentials vended for a table's files** on S3, Azure and GCS, narrowed to the table and to reading or writing,
  refreshed through the catalog (#19, spec 0.4 in #13).
- **A commit's requirements on a table's definition are checked** (REST-12, #14).
- Iceberg's REST Compatibility Kit gates every change; time travel by snapshot log (#1); first loads that arrive
  together generate the metadata once (#2).

### The catalog's Postgres in the cloud

- **TLS in libpq's modes**, `sslmode` up to `verify-full` and `sslrootcert`, so a managed Postgres's own connection
  string works as given (#23).
- **A cloud's token for the client's own identity**, no password: `auth = "aws-iam"` (RDS, Aurora), `"gcp-iam"`
  (Cloud SQL), `"azure-entra"` (Azure Database for PostgreSQL), in `metalake.toml`, `METALAKE_POSTGRES_AUTH`,
  `metalake init --auth` and `metalake.init(auth=)`. A token goes only to a server whose certificate is checked (#23).

### Streaming and pipelines

- **`table_changes`** in SQL: a range of a table's commits as a table (#7).
- **Changes, follow and a writer** in Python (#8) and on the command line, with `ingest` (#9); following a table from
  the client (#4).
- **Continuous pipelines**, their lifecycle and their verbs in every face (#10); a pipeline's MetaLake tables found by
  name (#6).

### DataFusion across processes

- **MetaLake's plans across processes:** the scan node and its codecs (#20), a scan as a `DataSourceExec` (#27).
- **Ballista** reads (#21), writes and `table_changes` (#22).
- **The router:** each statement runs locally or on the lake's cluster, by `metalake.engine` or by its measure (#24).

### The UI

- **`metalake ui`:** the web UI as a process (#28), served by the crate that embeds its frontend (#26, #25), to whom
  may use it (#29). Every wheel ships it, with its licenses (#30).

### Packaging

- The command line's image takes this system's certificates (#16).
