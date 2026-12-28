# MetaLake table format · v0.1

**Status:** semi-stable. Later versions can change this specification. `metalake migrate` upgrades existing catalogs.

## 1. Conventions

- The key words MUST, MUST NOT, SHOULD, SHOULD NOT and MAY are to be interpreted as described in RFC 2119.
- **Rule:** a normative requirement with an identifier, such as **VIS-3**. `ENG` rules are requirements for engines.
- **Reference implementation:** the DDL in `v0/schema/` and the SQL functions in `v0/reference/`, loaded in file-name
  order. In case of conflict, the reference implementation is authoritative, and this text is corrected.
- **Ref:** a branch or a tag.
- **Sequence number:** a `commit_seq` value (ID-1).
- **Validity interval:** the half-open interval `[begin_seq, end_seq)` of a row. A row is **valid** at `s` if
  `begin_seq <= s < end_seq`.
- **`OPEN`:** the maximum `bigint` value, `9223372036854775807`. A row with `end_seq = OPEN` is **open**.
- **`LATEST`:** `OPEN - 1`, the sequence number for a read of the current state.

## 2. Catalog layout

- **LAY-1.** A catalog is a PostgreSQL schema that contains exactly the tables of §4 and `meta` (LAY-2). The tables have
  no tenant column. A database MAY contain multiple catalogs.
- **LAY-2.** The table `meta(key text primary key, value text not null)` stores the settings and versions of the catalog
  as key/value pairs. It MUST contain these keys, except the optional `warehouse`, and MAY contain others:

  | Key | Value |
  |---|---|
  | `format_version` | The version of the table format: `0`, or `1` after the first commit that sets a name mapping (ENG-4). |
  | `catalog_uuid` | The UUID of the catalog, generated at creation. |
  | `created_at` | The creation time of the catalog, in ISO 8601 with a time zone. |
  | `writer_version` | The required writer version (LAY-5). |
  | `collect_grace` | The grace period of the deletion queue (RET-9), as an interval. The default is `1 day`. |
  | `warehouse` | The root URL of tables created without a location. Readers do not require it. |

- **LAY-3.** A reader MUST refuse a catalog with a missing or unsupported `format_version`. The reference implementation
  raises SQLSTATE `0A000` with the message prefix `metalake unsupported:`.
- **LAY-4.** Sequence numbers are of type `bigint`. `end_seq` is `NOT NULL`, and `begin_seq < end_seq`.
- **LAY-5.** A writer MUST refuse to commit to a catalog with an unsupported `writer_version`. This specification
  supports one `writer_version` (§18). The reference implementation raises SQLSTATE `0A000`.

  A missing `writer_version` is `0`. A catalog with an earlier `writer_version` requires a migration. Readers ignore
  `writer_version`.

## 3. Identity

- **ID-1.** The PostgreSQL sequence `commit_seq_gen` (`START 1 NO CYCLE`) issues the `commit_seq` of commits, unique in
  the catalog.
- **ID-2.** The sequence `ref_id_gen` (`START 2 NO CYCLE`) issues the `ref_id` of refs. The branch `main`, with
  `ref_id = 1` and `created_seq = 0`, is created with the catalog.
- **ID-3.** `table_id` is a UUID, generated at table creation and never reused.
- **ID-4.** The sequence `file_id_gen` issues the `file_id` of data files, unique in the catalog. A writer MAY draw the
  `file_id` of an added file before the commit. Otherwise, the commit draws the id. A commit that deletes rows of an
  added file MUST include its `file_id` (DV-4).
- **ID-5.** The ids of fields, partition specs, partition fields and sort orders are unique per table, across all refs.
  The `table_counter` row of the table issues them under a row lock, in increasing order from the first value:

  | Id | First value |
  |---|---|
  | Field | 1 |
  | Partition spec | 0 |
  | Partition field | 1000 |
  | Sort order | 1 |

  At table creation, the commit specifies the field ids and partition field ids, and each counter is set to the highest
  assigned id. Sort order id 0 is reserved for the unsorted order and has no row.

## 4. Tables

Column types are PostgreSQL types, and `null` marks a nullable column. Primary keys (pk), unique constraints and indexes,
and check constraints are normative. The other indexes of the DDL are recommendations. **Versioned** tables, marked (V),
also have the columns `ref_id int`, `begin_seq bigint` and `end_seq bigint`, and follow §5.4.

### 4.1 Refs and commits

| Table | Columns | Contents |
|---|---|---|
| `ref` | `ref_id int` pk, `name text` unique, `kind text` (`branch` or `tag`), `created_seq bigint`, `protected bool`, `deleted bool` | Branches and tags. |
| `ref_base` | `ref_id int`, `begin_seq bigint`, `end_seq bigint`, `parent_ref_id int`, `fork_seq bigint`; pk `(ref_id, begin_seq)` | Parent and fork point of a ref (VIS-1). `main` has no row. |
| `commit` | `commit_seq bigint` pk, `ref_id int`, `xid xid8`, `committed_at timestamptz` null, `author text`, `actor text`, `operation text`, `app_id text` null, `app_version bigint` null, `definition text` null, `message text` null | Commit history. |

### 4.2 Tables

| Table | Columns | Contents |
|---|---|---|
| `tbl` | `table_id uuid` pk, `location text`, `created_seq bigint` | Immutable. Id of a table and base location of its new files. |
| `owned_prefix` | `table_id uuid`, `prefix text`, `adopted_seq bigint`; pk `(table_id, prefix)` | Owned prefixes of a table, on all refs (OWN-1). |
| `remote_path` | `id uuid` pk, `name text` unique, `url text`, `credential text`, `created_seq bigint` | Read-only storage prefixes outside the warehouse, on all refs (§13.5). |
| `table_counter` | `table_id uuid` pk, `last_field_id int`, `last_spec_id int`, `last_partition_field_id int`, `last_sort_order_id int` | Id counters of a table (ID-5). |
| `table_name` (V) | `table_id uuid`, `namespace text[]`, `name text`, `dropped bool` | Name and namespace of a table (TBL-1). |
| `table_property` (V) | `table_id uuid`, `key text`, `value text` null, `dropped bool` | Table properties (TBL-2). |
| `namespace` (V) | `namespace text[]`, `dropped bool` | Namespaces (NS-1). |
| `namespace_property` (V) | `namespace text[]`, `key text`, `value text` null, `dropped bool` | Namespace properties (NS-4). |

### 4.3 Schema, partitioning and ordering

| Table | Columns | Contents |
|---|---|---|
| `field` (V) | `table_id uuid`, `field_id int`, `parent_field_id int` null, `position int`, `name text`, `type text`, `required bool`, `initial_default jsonb` null, `write_default jsonb` null, `doc text` null, `dropped bool` | Columns and nested fields (§7). |
| `partition_spec` (V) | `table_id uuid`, `spec_id int`, `fields jsonb` | Default partition spec (TBL-3). |
| `sort_order` (V) | `table_id uuid`, `sort_order_id int`, `fields jsonb` | Default sort order (TBL-4). |
| `cluster_key` (V) | `table_id uuid`, `field_ids int[]` | Cluster key (TBL-5). |

### 4.4 Snapshots and writes

| Table | Columns | Contents |
|---|---|---|
| `snapshot` | `table_id uuid`, `snapshot_id bigint`, `ref_id int`, `parent_snapshot_id bigint` null, `schema_seq bigint`, `spec_id int`, `sort_order_id int`, `summary jsonb`; pk `(table_id, snapshot_id)` | Version history of a table (CMT-1). |
| `head` | `ref_id int`, `table_id uuid`, `snapshot_id bigint`; pk `(ref_id, table_id)` | Current snapshot and lock row per ref and table (CMT-2, CMT-4). |
| `idempotency` | `ref_id int`, `app_id text`, `version bigint`, `commit_seq bigint`; pk `(ref_id, app_id)` | Last version committed per ref and `app_id` (CMT-5). |
| `intent` | `path text` pk, `table_id uuid`, `ref_id int`, `expires_at timestamptz` | Uncommitted files, with their expiry time (CMT-10). |
| `retention` | `ref_id int` pk, `min_seq bigint` null, `max_age interval` null, `min_snapshots int` null | Retention policy of a ref (§13.1). |
| `deletion_queue` | `path text` pk, `kind text` (`data` or `puffin`), `expired_at timestamptz` | Expired objects pending deletion from storage (RET-4, RET-9). |

### 4.5 Data

| Table | Columns | Contents |
|---|---|---|
| `data_file` | `table_id uuid`, `file_id bigint`, `ref_id int`, `begin_seq bigint`, `end_seq bigint`, `path text` null, `format text`, `spec_id int`, `partition jsonb`, `sort_order_id int` null, `record_count bigint`, `file_size bigint`, `footer_size int`, `first_row_id bigint` null, `stat_field_ids int[]`, `lower bytea[]`, `upper bytea[]`, `null_count bigint[]`, `nan_count bigint[]`, `value_count bigint[]` null; pk `(table_id, file_id, begin_seq)` | Data files and their statistics (§8), with one row per current or past owner (VIS-7). Immutable, except for `end_seq`. |
| `tombstone` | `table_id uuid`, `file_id bigint`, `ref_id int`, `begin_seq bigint`, `end_seq bigint`; pk `(table_id, file_id, ref_id, begin_seq)` | Inherited files removed on a ref (VIS-7). |
| `deletion_vector` (V) | `table_id uuid`, `file_id bigint`, `path text` null, `content_offset bigint` null, `content_size bigint`, `cardinality bigint`, `inline bytea` null | Deletion vectors of data files (§10). |
| `inline_file` | `table_id uuid`, `file_id bigint`, `content bytea`; pk `(table_id, file_id)` | Content of inline files (§11). |
| `file_footer` | `table_id uuid`, `file_id bigint`, `footer bytea`; pk `(table_id, file_id)` | Optional. Parquet footers of data files (§11). |

## 5. Visibility

This section defines the rows visible to a read at `(r, s)`, with `r` a ref and `s` a sequence number. A ref **owns** the
rows with its `ref_id`.

### 5.1 Ref bases

- **VIS-1.** A `ref_base` row records the parent (`parent_ref_id`) and the fork point (`fork_seq`) of a ref. The ref
  inherits the state of its parent at the fork point. A ref has at most one open `ref_base` row. Every row satisfies
  `fork_seq <= begin_seq` and `parent_ref_id <> ref_id`.
- **VIS-2.** A merge closes the open `ref_base` row of the branch and inserts a new one (MRG-4).

### 5.2 The chain

- **VIS-3.** The **chain** of a read of `r` at `s` is a list of levels `(ref_i, s_i)`:
  1. Level 0 is `(r, s)`.
  2. Level i+1 is the `(parent_ref_id, fork_seq)` of the `ref_base` row of `ref_i` valid at `s_i`.
  3. At the last level, `ref_i` has no `ref_base` row valid at `s_i`.

  The chain is acyclic. A cycle is a corruption error: the reference implementation raises SQLSTATE `XX000` with the
  message prefix `metalake corrupt:`.

### 5.3 Data files

- **VIS-4.** A row owned by `ref_i` and valid at `s_i` is **valid at level i**.
- **VIS-5.** A `tombstone` row valid at level j **hides** its file at every level `i > j`.
- **VIS-6.** A data file is **visible** at `(r, s)` if its `data_file` row is valid at level i and no tombstone hides it
  at that level. A file has at most one visible row.
- **VIS-7.** A file has at most one open `data_file` row. The ref of that row is the **owner** of the file.

  A commit removes an owned file by closing its row, and an inherited file by inserting a `tombstone` row. Open
  tombstones apply only to inherited files. A merge transfers the owned files of a branch to its parent (MRG-4).
- **VIS-8.** Commit `n` inserts rows with `begin_seq = n` and closes rows with `end_seq = n`. A read at `s < n` returns
  the same rows before and after commit `n`.

### 5.4 Versioned objects

- **VIS-9.** The rows of a versioned table are versions of objects. The **key** identifies the object:

  | Table | Key |
  |---|---|
  | `table_name` | `table_id` |
  | `table_property` | `(table_id, key)` |
  | `field` | `(table_id, field_id)` |
  | `deletion_vector` | `(table_id, file_id)` |
  | `partition_spec`, `sort_order`, `cluster_key` | `table_id` |
  | `namespace` | `namespace` |
  | `namespace_property` | `(namespace, key)` |

  The **visible version** of a key at `(r, s)` is its valid row at the lowest level. The key is visible unless that
  version is `dropped`. A commit changes an object by inserting a new row and closing its owned open row, if any. Except
  for a merge (MRG-4) and a migration (§18.1), a commit inserts and closes only owned rows.
- **VIS-10.** A versioned table has at most one open row per key and ref.

### 5.5 Stable sequence numbers

- **VIS-11.** A sequence number `s` is **stable** if no transaction with `commit_seq <= s` can still commit. A
  repeatable read across transactions or readers requires a stable sequence number, except for a read of the current
  snapshot of a table. A read at `LATEST` is a repeatable read only within a transaction at the isolation level
  `REPEATABLE READ` or higher.

  To obtain a stable sequence number:
  1. Read `L`, the last value drawn from `commit_seq_gen`, or `0` before the first commit.
  2. In a later statement, obtain a new transaction ID, `X = pg_current_xact_id()`.
  3. In later transactions, wait until `pg_snapshot_xmin(pg_current_snapshot()) >= X`. `L` is then stable.

  A commit obtains its transaction ID before its `commit_seq` (CMT-4), so every commit at or below `L` has a transaction
  ID below `X`. `pg_snapshot_xmax` cannot replace `X`, because the transaction ID of an in-progress commit can be `xmax`
  or higher. The procedure consumes one transaction ID and waits for every in-progress transaction with a lower ID.

  A read of the current snapshot of a table (CMT-2) is repeatable without this procedure, because commits are serialized
  per table on each ref (CMT-4). The current snapshots of several tables are consistent within a single statement,
  because commits are atomic. On a branch, the sequence number of the read is the greater of the current snapshot and the
  `begin_seq` of the open `ref_base` row (VIS-3).

## 6. Tables

Sections 6 and 7 follow the [Iceberg table
specification](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/format/spec.md), format version 3, as
published with Apache Iceberg 1.10.0.

- **TBL-1.** A table exists at `(r, s)` if its `table_name` key is visible (VIS-9). The name of the table is the pair
  `(namespace, name)` of the visible version. A rename inserts a version with the new name and the same `table_id`. A
  drop inserts a version with `dropped = true`.
- **TBL-2.** The properties of a table at `(r, s)` are the `(key, value)` pairs of its visible `table_property`
  versions. The removal of a property inserts a version with `dropped = true`.
- **TBL-3.** The visible `partition_spec` version is the default spec of the table. A `spec_id` identifies one immutable
  list of `fields` in a table. A file is read with the partition spec of its `spec_id`. `fields` is a JSON array of
  `{"source_ids": [int], "field_id": int, "name": text, "transform": text}`.
  - A `field_id` is unique within a spec. Two fields are equivalent if they have the same sources and transform. A field
    of a new spec MUST reuse the `field_id` of an equivalent field in an existing spec of the table. A field without an
    equivalent has a new id from the counter of the table (ID-5).
  - The transforms are `identity`, `bucket[N]`, `truncate[W]`, `year`, `month`, `day`, `hour` and `void`, with positive
    `N` and `W`. Source types follow the Iceberg specification. A commit MUST NOT contain a partition spec or sort order
    with an unknown transform.
  - A source field is primitive and not contained in a map or list.
- **TBL-4.** The visible `sort_order` version is the default sort order of the table. Without one, the default is the
  unsorted order, id 0. A `sort_order_id` identifies one immutable list of `fields` in a table. `fields` is a JSON array
  of
  `{"source_ids": [int], "transform": text, "direction": "asc" | "desc", "null_order": "nulls-first" | "nulls-last"}`,
  with the transforms, source types and source fields of TBL-3.
- **TBL-5.** The visible `cluster_key` version is the cluster key of the table. A cluster key is a list of one to four
  distinct fields. These fields MUST be visible, primitive and not contained in a map or list.

Rules for namespaces:

- **NS-1.** A namespace is a non-empty array of levels. The levels are non-empty strings, compared bytewise. A namespace
  exists at `(r, s)` if its `namespace` key is visible (VIS-9). The parent namespace of a multilevel namespace is the
  array without its last level. A commit names a namespace at most once.
- **NS-2.** The namespace of every created or renamed table MUST exist on the ref after the commit. The parent of every
  created namespace MUST also exist. The commit is invalid (`22023`) if a required namespace never existed on the ref,
  and a conflict (`40001`) if its visible version is `dropped`.
- **NS-3.** A dropped namespace MUST be empty after the commit, without tables or nested namespaces. Otherwise, the
  commit is a conflict. The drop inserts a version with `dropped = true`. A dropped namespace MAY be created again. A
  namespace cannot be renamed.
- **NS-4.** The properties of a namespace at `(r, s)` are the `(key, value)` pairs of its visible `namespace_property`
  versions. The removal of a property inserts a version with `dropped = true`. Three keys are reserved and informative:
  - `location` is the default storage prefix of new tables in the namespace.
  - `comment` describes the namespace.
  - `kind` is `foreign` for a namespace with tables in another system.
- **NS-5.** Commits and merges enforce NS-2 and NS-3. History from before a migration (§18) MAY violate them, and
  readers do not enforce them.

Rules for the execution engines and their readers and writers:

- **ENG-1.** The `sort_order_id` of a file declares the sort order of its rows. The rows MUST follow the declared sort
  order. An engine MAY rely on the declared sort order.
- **ENG-2.** A file with a `bucket[N]` partition field contains rows of one bucket, its partition value (PAR-2). An
  engine MUST NOT treat two tables as co-partitioned unless both have the same `bucket[N]` transform and source type.
- **ENG-3.** A reader resolves each field of the table in a data file by column projection, with the first applicable
  step:
  1. The column with the Parquet field id of the field.
  2. The partition value of the file (`data_file.partition`), if its partition spec has an `identity` field with this
     field as its source.
  3. The column without a field id, mapped by name to the field id in the name mapping (ENG-4).
  4. The `initial_default` of the field.
  5. Null.

  Steps 2 to 5 are the Iceberg rules for field ids not present in a data file. With these steps, files without field
  ids, such as Hive files, are read in place.
- **ENG-4.** The name mapping is the table property `schema.name-mapping.default`, in the Iceberg format: a JSON array
  of `{"field-id": int, "names": [text], "fields": [...]}`. Several names MAY map to one field id. A writer adds a file
  without field ids only if the name mapping covers every field in the file. The same commit MAY set the name mapping.
  The writer computes the statistics of the file (§8) through column projection (ENG-3).

  A field id in a file from another writer MUST identify the table field with the column name, in the schema or the name
  mapping. A table created from such files has the field ids of the files.

## 7. Types and schemas

- **TYP-1.** `field.type` is an Iceberg type string in canonical form: `unknown`, `boolean`, `int`, `long`, `float`,
  `double`, `decimal(P,S)`, `date`, `time`, `timestamp`, `timestamptz`, `timestamp_ns`, `timestamptz_ns`, `string`,
  `uuid`, `fixed[L]`, `binary`, `variant`, `geometry(C)` or `geography(C,A)`, or `struct`, `list` or `map` for nested
  types.
  - `decimal(P,S)` has `1 <= P <= 38` and no spaces, and `fixed[L]` has `L >= 1`.
  - The parameters of a geospatial type are omitted if all have default values: `geometry` for `geometry(OGC:CRS84)`,
    and `geography` for `geography(OGC:CRS84,spherical)`.
  - `A` is an edge-interpolation algorithm: `spherical`, `vincenty`, `thomas`, `andoyer` or `karney`.
- **TYP-2.** The visible fields of a table form a tree:
  - The root fields of the tree are the columns of the table. Any other field of the tree has a visible `struct`, `list`
    or `map` field as its parent.
  - A `list` has one child, `element`. A `map` has two children, `key` and `value`, and `key` is required. A primitive
    field has no children.
  - `name` and `position` are unique among siblings, and `position` orders them.
  - Field ids are between 1 and 2147483447.
- **TYP-3.** The valid type changes are the type promotions of Iceberg v3: `unknown` to any type, `int` to `long`,
  `float` to `double`, `date` to `timestamp` or `timestamp_ns`, and `decimal(P,S)` to `decimal(P',S)` with `P' > P`. Any
  other change requires a new field with a new id.
- **TYP-4.** A `date` field cannot be promoted if any spec of the table has an `identity` or `bucket[N]` partition field
  with this source, because the transform would produce a different value.
- **TYP-5.** Defaults follow Iceberg:
  - Only the fields of a struct, including the columns of the table, have defaults.
  - `initial_default` cannot change.
  - A required field of a struct, added after the creation of the table, has a non-null `initial_default` and
    `write_default`.
  - Fields of type `unknown`, `variant`, `geometry` and `geography` MUST default to null. `unknown` fields are optional.
  - The default of a `struct` field is null or an empty struct, `{}`.
  - Defaults use the Iceberg JSON single-value serialization:

    | Type | JSON value |
    |---|---|
    | `boolean` | Boolean |
    | `int`, `long` | Integer |
    | `float`, `double` | Number |
    | Other primitive types | String |
    | `list` | Array |
    | `map` | Object with the arrays `keys` and `values` |
- **TYP-6.** The schema of a table at `(r, s)` is the Iceberg JSON `struct` type of its visible fields, ordered by
  `position` at every level. A field of a struct type has `id`, `name`, `required` and `type`, and the non-null values
  of `doc`, `initial-default` and `write-default`. A `list` has `element-id`, `element-required` and `element`. A `map`
  has `key-id`, `key`, `value-id`, `value-required` and `value`.

## 8. Statistics

Counts, NaN values and geospatial bounds follow the Iceberg table specification, format version 3 (Apache Iceberg
1.10.0). The order-preserving encoding of bounds (§8.2) is specific to MetaLake.

### 8.1 File statistics

- **STA-1.** The `record_count`, `file_size` and `footer_size` of a `data_file` row are exact and non-negative.
  `footer_size` is the size in bytes of the Parquet footer (`FileMetaData`). With `footer_size`, a reader fetches the
  Parquet footer in one request.

  `footer_size` is 0 if unknown. The `footer_size` of an inline file is the length of its footer.
- **STA-2.** Column statistics are parallel arrays: `stat_field_ids`, `lower`, `upper`, `null_count`, `nan_count` and
  the optional `value_count`. `stat_field_ids` contains distinct ids. A `NULL` statistic is unknown. `nan_count` is
  `NULL` for types other than `float` and `double`. `value_count` is the number of values, including null and NaN
  values.
- **STA-3.** The position of a field in `stat_field_ids` is the index of its statistics in the parallel arrays. Writers
  MUST provide statistics for every field of the cluster key at commit time. Writers SHOULD place the fields of the
  cluster key first, in key order. The reference DDL indexes the bounds at the first position for data skipping. Writers
  SHOULD provide bounds for every primitive field.
- **STA-4.** `partition` is a JSON array with one element per field of the partition spec of the file, in order, in the
  Iceberg JSON single-value serialization. `spec_id` identifies a spec of the table. A non-null `sort_order_id` is 0 or
  identifies a sort order of the table.

### 8.2 Bound encoding

Bounds are `bytea` values in an **order-preserving encoding**: for any values `a` and `b` of a field, `encode(a) <
encode(b)` if and only if `a < b`. PostgreSQL compares `bytea` values as unsigned bytes, and a prefix precedes its
extensions. Pruning is therefore a SQL predicate over the catalog.

- **STA-5.** Encoding of each type:

  | Type | Encoding |
  |---|---|
  | `boolean` | 1 byte: `0x00` false, `0x01` true |
  | `int`, `long` | 64-bit two's complement integer, big-endian, sign bit flipped (8 bytes) |
  | `date` | Days from 1970-01-01 as a 32-bit two's complement integer, big-endian, sign bit flipped (4 bytes) |
  | `time` | Microseconds from midnight, as `long` (8 bytes) |
  | `timestamp`, `timestamptz` | Microseconds from 1970-01-01 00:00:00 UTC, as `long` (8 bytes) |
  | `timestamp_ns`, `timestamptz_ns` | Nanoseconds from 1970-01-01 00:00:00 UTC, as `long` (8 bytes) |
  | `float`, `double` | IEEE 754 double, big-endian, with the sign bit flipped if it is 0 and all bits flipped if it is 1 (8 bytes) |
  | `decimal(P,S)` | Unscaled value as a 128-bit two's complement integer, big-endian, sign bit flipped (16 bytes) |
  | `string` | UTF-8 bytes |
  | `uuid` | 16 bytes, big-endian |
  | `fixed[L]`, `binary` | The bytes |

  `string` bounds follow the order of Unicode code points. `float` and `double` bounds follow the IEEE 754 `totalOrder`
  predicate: `-0.0` precedes `+0.0`.
- **STA-6.** The bounds of a field are the least and the greatest of its non-null, non-NaN values in the file. Both
  bounds are `NULL` if the field has no non-null, non-NaN values.
- **STA-7.** The encoding of a value is invariant under type promotion (TYP-3), except from `date` to `timestamp` or
  `timestamp_ns`: `int` and `long` share one encoding, `float` is encoded as `double`, and the scale of a `decimal` is
  fixed. Existing bounds are not rewritten. Readers convert 4-byte `date` bounds from days to the unit of the field.
- **STA-8.** `string` bounds MAY be truncated to 16 code points, and `binary` bounds to 16 bytes. A truncated `lower` is
  the prefix. A truncated `upper` is the prefix without its trailing U+10FFFF code points (or `0xFF` bytes), with the
  last code point (or byte) incremented. The increment skips the surrogate code points U+D800 to U+DFFF. `upper` is
  `NULL` if no code point (or byte) remains.
- **STA-9.** `variant` bounds are `NULL`. `geometry` and `geography` bounds are the corners of the bounding box, as in
  Iceberg: `lower` contains the minimum of each coordinate, and `upper` the maximum. A corner of the bounding box is the
  concatenation `x:y`, `x:y:z` or `x:y:z:m` of coordinates encoded as `double`. If only `m` is set, `z` is NaN. For
  `geography`, the `x` of `lower` MAY be greater than the `x` of `upper` if the bounding box crosses the antimeridian.

### 8.3 Pruning

- **STA-10.** A visible file is a **candidate** for the predicate `lo <= field <= hi` unless `upper < lo` or `lower >
  hi`, with the bounds converted as in STA-7. The range MAY be unbounded on either side. A file without bounds for the
  field is a candidate. Every file is a candidate for a predicate on a `geometry`, `geography` or `variant` field:
  `geometry` and `geography` bounds are not ordered, and `variant` bounds are `NULL` (STA-9). The reference function
  `prune(r, t, s, field_id, lo, hi)` returns exactly the candidates. A file is a candidate for a conjunction of these
  predicates if it is a candidate for each one.

## 9. Commits

A commit changes tables and namespaces of one ref. The changes to a table are its creation, rename or drop, added and
removed files, deletion vectors, and alterations: fields, properties, partition spec, sort order and cluster key. The
changes to a namespace are its creation or drop, and its properties.

### 9.1 Snapshots

- **CMT-1.** A commit contains one **table entry** per **touched** table. A table entry contains changes to the table,
  `expected_snapshot` (CMT-6) or summary keys (CMT-12). The commit inserts one `snapshot` row per touched table:

  | Column | Value |
  |---|---|
  | `snapshot_id` | The `commit_seq`. |
  | `ref_id` | The ref. |
  | `parent_snapshot_id` | The `snapshot_id` of the parent snapshot: the current snapshot of the table on the ref before the commit, or `NULL` for a new table. |
  | `schema_seq` | The id of the current schema: the `commit_seq` of the last schema change of the table at this snapshot. |
  | `spec_id`, `sort_order_id` | The ids of the default spec and the default sort order after the commit. `sort_order_id` is 0 for an unsorted table. |
  | `summary` | A JSON object: `operation`, a string; `added-data-files`, `deleted-data-files`, `added-records`, `deleted-records` and `changed-vectors` (vectors set), numbers; and the keys of CMT-12, strings. |

- **CMT-2.** The snapshot of table `t` at `(r, s)` is the greatest `snapshot_id` of `t` on `ref_i` in the interval
  `[b_i, s_i]`, for the lowest level i with a snapshot in the interval. `b_i` is the `begin_seq` of the `ref_base` row
  of `ref_i` valid at `s_i`, or 0 without one. The **current snapshot** is the snapshot at `LATEST`. The `head` row of
  the `(ref, table)` stores the current snapshot from the first commit of the ref to the table.

### 9.2 Protocol

- **CMT-3.** A commit is one atomic transaction. The `commit` row records the ref, the author, the actor, the operation,
  `xid = pg_current_xact_id()` and the optional `app_id`, `app_version`, `definition` and `message`. Aborted commits can
  leave gaps in `commit_seq`.
- **CMT-4.** Before its `commit_seq`, a commit obtains its transaction ID and these locks. The order of the locks is:
  1. **Ref.** Commits to a ref are serialized against merges into the ref, `create_ref` from the ref and `delete_ref` of
     the ref, but not necessarily against each other. In the reference implementation, a commit takes a shared lock on
     the `ref` row, `FOR KEY SHARE`, or an exclusive lock, `FOR UPDATE`, to create, rename or drop a table or to change
     a namespace. An implementation MAY use an equivalent mechanism with FIFO lock grants. The mechanism is the same for
     all writers of a catalog.
  2. **Table name.** The creation and the renaming of tables are serialized per table name on the ref. For a rename, the
     lock is on the new name.
  3. **Table.** The commit inserts any missing `head` row, with the current snapshot of the table, and locks the `head`
     rows of the existing touched tables `FOR UPDATE`, in `table_id` order.

  Commits are thus serialized per table on each ref, with strictly increasing snapshot ids and without lost updates.
  Tags are read-only. A commit to a tag or to a deleted ref is invalid (`22023`).
- **CMT-5.** A commit with an `app_id` is idempotent, and has a positive `app_version`. The commit inserts
  `(ref, app_id, 0, 0)` into `idempotency` if absent, and locks the row. If `app_version` is less than or equal to the
  stored `version`, the commit has no effect and returns the stored `commit_seq`. Otherwise, the commit stores its
  `app_version` and `commit_seq` in the row.

  The `app_id` prefix `iceberg:` is reserved for Iceberg commits (ICE-6, RET-3).
- **CMT-6.** A table entry MAY contain `expected_snapshot`, the equivalent of the Iceberg requirement
  `assert-ref-snapshot-id`. If the current snapshot of the table is not the expected snapshot, the commit fails with a
  conflict.
- **CMT-7.** A commit is validated under its locks, against the current state. These cases are conflicts:

  | Operation | Conflict |
  |---|---|
  | Remove a file | The file is not visible on the ref. |
  | Set the deletion vector of a file | The file is not visible, or its visible vector is not the base vector (DV-4). |
  | Add a field `n` under a parent | A visible sibling has the name `n`. |
  | Change or drop a field | The field is not visible, or the type change is not valid (TYP-3, TYP-4). |
  | Create a table as `(namespace, name)`, or rename a table to `(namespace, name)` | The name belongs to another visible table. |
  | Create a table in a namespace, or rename a table into the namespace | The visible version of the namespace is dropped (NS-2). |
  | Create a namespace | The namespace exists on the ref. |
  | Drop a namespace, or set its properties | The visible version of the namespace is dropped. |
  | Drop a namespace | The namespace is not empty after the commit (NS-3). |
  | Any table entry, except for the creation of the table | The table is not visible on the ref. |
  | Add files to a visible table | None. |

  A conflict raises SQLSTATE `40001` with the message prefix `metalake conflict:`. The writer MAY retry the commit on
  the new state.
- **CMT-8.** A commit inserts rows with `begin_seq = commit_seq` and closes rows with `end_seq = commit_seq`:

  | Change | Rows |
  |---|---|
  | Added file | Inserts an owned `data_file` row. |
  | Removed file | Closes the row of an owned file, or inserts a tombstone of an inherited file. |
  | Changed versioned object | Inserts a new row, and closes the owned open row of the key, if any. |
  | Touched table | Inserts a `snapshot` row (CMT-1) and sets `head.snapshot_id = commit_seq`. |

- **CMT-9.** An invalid commit is refused with SQLSTATE `22023` and the message prefix `metalake invalid:`. A commit is
  invalid in these cases:
  - The new state of a touched table violates a rule of §6, §7 or §8.
  - An added file has no statistics for a field of the cluster key (STA-3).
  - A new field id or partition field id of an existing table was not drawn from the counter of the table, or identifies
    another field (ID-5, TBL-3).
  - The intent of an added file or Puffin file has expired (RET-7).
  - A required namespace (NS-2), or a dropped or altered namespace, never existed on the ref, or a namespace is invalid
    (NS-1).
  - The `path` of an added file or Puffin file is in `deletion_queue` (RET-8).
  - An added file and a visible file of the same table on the ref have the same `path` (VIS-6). Different tables MAY
    share a path: expiration waits for the last row with the path (RET-4).

  The commit specifies the field ids of a new table (ID-5). The default spec of a new table is spec 0, unpartitioned by
  default. A commit does not validate the files of earlier commits. The cost of a commit is independent of the number of
  files in the table.
- **CMT-10.** Writers SHOULD register an `intent` row (path, table, ref, expiry) for each file or Puffin file before the
  upload, in a separate transaction. The commit or merge that adds the file or Puffin file deletes its `intent` row.

  To recover prepared files after a failure, a writer renews the intents and then verifies the existence of the objects.
  The commit does not detect a collected object, because collection also deletes the `intent` row (RET-7).

  A commit sends no notification, because PostgreSQL serializes the commits of notifying transactions with a server-wide
  lock, held until the WAL flush. Followers poll the catalog.
- **CMT-11.** A commit with the `operation` `replace`, a compaction or a flush, only removes and adds files, without
  changing table data. The added files have no deletion vectors, and their rows equal the live rows of the removed files
  (DV-5).
- **CMT-12.** A table entry MAY contain custom keys for the snapshot `summary`, as a string map of at most 65536 bytes
  in JSON. Any other value is refused with SQLSTATE `22023`. Custom keys are opaque to the protocol. The keys of CMT-1
  take precedence over custom keys.

## 10. Deletion vectors

Deletion vectors follow the [Puffin
specification](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/format/puffin-spec.md), as published with
Apache Iceberg 1.10.0, blob type `deletion-vector-v1`.

- **DV-1.** A `deletion_vector` row stores the positions of the deleted rows of a data file, starting at 0. The row is a
  versioned object with the key `(table_id, file_id)` (§5.4). A data file visible at `(r, s)` has at most one deletion
  vector, the visible version of its key. Deletion vectors apply only to visible files. The removal of a file also
  closes its owned open deletion vector.
- **DV-2.** A deletion vector is a `deletion-vector-v1` blob with these fields, in order:

  | Field | Encoding |
  |---|---|
  | Combined length of the next two fields | 4 bytes, big-endian |
  | Magic sequence | The bytes `D1 D3 39 64` |
  | Vector | A 64-bit Roaring bitmap in the portable format |
  | CRC-32 checksum of the magic sequence and the vector | 4 bytes, big-endian |

  The portable format is the number of 32-bit Roaring bitmaps, as 8 bytes, little-endian, followed by the bitmaps in
  ascending order of their keys. Each bitmap is its key, as 4 bytes, little-endian, and a 32-bit Roaring bitmap in the
  standard format. The 64-bit positions are below 2⁶³ and below the `record_count` of the file. `cardinality` is the
  number of deleted rows.
- **DV-3.** A deletion vector is stored in a Puffin file or inline in the catalog:

  | Column | In a Puffin file | Inline |
  |---|---|---|
  | `path` | The path of the Puffin file | `NULL` |
  | `content_offset` | The offset of the blob | `NULL` |
  | `content_size` | The length of the blob | `length(inline)` |
  | `inline` | `NULL` | The bytes of the blob |

  `content_offset` and `content_size` exactly match the offset and the length of the blob in the footer of the Puffin
  file.
- **DV-4.** The **base vector** is the deletion vector of the file in the read snapshot of the writer. A commit with a
  new deletion vector includes `base_seq`, the `begin_seq` of the base vector. Without a base vector, `base_seq` is
  absent. The commit fails with a conflict if the visible vector is not the base vector (CMT-7).

  A writer MUST merge new deletes with the base vector, so `cardinality` never decreases. The reference implementation
  verifies the positions only for inline vectors. A commit MAY include the deletion vector of an added file, without a
  base vector.
- **DV-5.** The number of live rows of a file at `(r, s)` is its `record_count` minus the `cardinality` of its deletion
  vector.

## 11. Inline files and footers

- **INL-1.** An **inline file** is a data file stored in the catalog. The `content` of its `inline_file` row is the
  complete Parquet file, and `file_size = length(content)`. The `path` of a `data_file` row is `NULL` if and only if the
  file has an `inline_file` row. The other rules for data files also apply to inline files. The table property
  `inline.max-bytes` is the maximum size of an inline file, 65536 bytes by default.
- **INL-2.** A **flush** is a `replace` commit (CMT-11) from inline files to files in storage. Implementations MUST
  flush a table on a ref in either of these cases:
  - The total size of the visible inline files exceeds the table property `inline.flush-bytes`, 1048576 bytes by
    default.
  - The age of the oldest visible inline file, from its commit time, exceeds `inline.flush-age-seconds`, 3600 seconds by
    default.

  The reference function `inline_flush_due(r, t)` evaluates these conditions.
- **FTR-1.** A `file_footer` row is OPTIONAL. `footer` is an exact copy of the Parquet footer of the file
  (`FileMetaData`), with length `footer_size`, unless `footer_size` is `0`.

  A Parquet file ends with its footer, the 4-byte length of the footer, little-endian, and the magic number `PAR1`. With
  `footer_size`, a reader fetches the footer in one request, for the last `footer_size + 8` bytes of the file. With the
  `file_footer` row, a reader needs no request.

  `footer_size` is a hint. A reader uses the length stored in the Parquet file, and fetches the missing bytes of a
  longer footer. If `footer_size` is `0`, the reader chooses the size of the first request.

  A writer MAY add the `file_footer` row after the commit of the file, while the file is visible on a ref. The writer
  copies the footer from the Parquet file. The row is immutable. The insertion of the row is not a commit and does not
  change the table.

## 12. Branches and merges

### 12.1 Branch operations

- **BR-1.** A branch `b` is a zero-copy fork of its parent `p`, created in one transaction:
  1. Lock the `ref` row of `p` `FOR UPDATE`, after the commits in progress on `p` (CMT-4).
  2. Read `fork_seq`, the last value drawn from `commit_seq_gen`. The caller MAY instead specify an earlier retained
     snapshot of `p` (RET-6).
  3. Draw a `commit_seq`, `c`.
  4. Insert the `ref` row, with `created_seq = c`, the `ref_base` row `(b, begin_seq = c, parent_ref_id = p, fork_seq)`,
     and a `commit` row of `b` with operation `branch`.

  The branch inherits the state of `p` at `fork_seq` (VIS-1). No other rows are inserted.
- **BR-2.** A tag is created as in BR-1, with `kind = tag` and operation `tag`. A tag is read-only (CMT-4) and cannot be
  merged.
- **BR-3.** The deletion of a ref sets `deleted = true`. `main` and protected refs cannot be deleted. The name of a ref
  cannot be reused, even after its deletion.
- **BR-4.** The name of a ref cannot contain `@`, the separator between the ref and the sequence number or time of a
  read (TT-3), as in `r@s` and `r@T`. The creation of a ref with `@` in its name is refused with SQLSTATE `22023`.

  Refs created before `protocol_version` 2 MAY contain `@`. Clients therefore resolve a string first as the complete
  name of a ref.
- **BR-5.** The creation and the deletion of a ref send no notification (CMT-10). Followers poll the catalog for new and
  deleted refs.

### 12.2 Merge

- **MRG-1.** A branch `b` can only be merged into its parent `p`, the `parent_ref_id` of its open `ref_base` row. A
  merge is one transaction:
  1. Lock the `ref` row of `p` and then the `ref` row of `b`, `FOR UPDATE`.
  2. Lock the `head` rows of `p` for the tables changed on `b`, in `table_id` order.
  3. Draw the `commit_seq` of the merge, `m`.
  4. Insert a `commit` row of `p` with operation `merge`.

  The merge of a branch without changes has no effect, even with a selection (MRG-6).
- **MRG-2.** A merge compares `b` and `p` with their **merge base**, the state of `p` at `fork_seq`:
  - The open rows of `b` are the complete set of changes on `b`: files, tombstones, deletion vectors and versions of
    objects. The rows of earlier merges are closed (MRG-4).
  - The changes on `p` are the differences between the merge base and the state of `p` at `LATEST`, for the files and
    keys changed on `b`: file visibility, deletion vectors and visible versions. The result is independent of the
    individual commits and merges on `p`.
- **MRG-3.** If `p` dropped a table changed on `b`, the merge is a conflict. In any other case, the result of the merge
  for each file and key is:

  | Change on `b` | Change on `p` since the fork point | Result on `p` |
  |---|---|---|
  | Adds files | Any | The files of `b` are added. |
  | Removes file `f` | None to `f` or its vector | `f` is removed. |
  | Removes `f` | Removes `f`, or changes its vector | Conflict |
  | Sets the vector of `f` | None to `f` or its vector | The vector of `b` |
  | Sets the vector of `f` | Changes the vector of `f` | The union of the vectors of both sides (MRG-5) |
  | Sets the vector of `f` | Removes `f` | Conflict |
  | Changes or drops key `k` | None to `k` | The version of `b` |
  | Changes or drops `k` | Makes the same change to `k` | The version of both sides |
  | Changes or drops `k` | Makes a different change to `k` | Conflict |

  A key identifies a field, a table name, a property, a partition spec, a sort order, a cluster key, a namespace or a
  namespace property (VIS-9). A conflict fails the merge without changing either ref, with SQLSTATE `40001`.

  The merged state of `p` MUST satisfy §6–§8 for every merged table, with unique table names on `p`. Every merged table
  and namespace MUST satisfy NS-2 and NS-3. Otherwise, the merge is a conflict. Examples are a name given to a different
  field on each side, and a table created on `b` in a namespace dropped on `p`.
- **MRG-4.** A merge closes the open rows of `b` at `m` and transfers the ownership of its changes to `p`:

  | Open row of `b` | Change on `p` |
  |---|---|
  | `data_file` and versioned tables | Inserts a copy owned by `p`, and closes the owned open row of the same key, if any. |
  | `tombstone` | Removes the file (VIS-7). |

  For each merged table, the merge inserts a `snapshot` row of `p` (CMT-1), with operation `merge`, and updates the
  `head` row. `changed-vectors` is the number of deletion vectors inserted on `p`.

  The merge also closes the open `ref_base` row of `b` and inserts `(b, m, p, fork_seq = m)`. The merge commit is the
  new fork point of `b`, and `b` has no changes. The `head` rows of `b` reference its current snapshots. A read of `b`
  below `m` returns the same rows as before the merge (VIS-8).
- **MRG-5.** If both sides changed the deletion vector of a file, the merged vector contains the union of both. The
  union of two inline vectors is computed by the merge and stored inline. In any other case, the caller MUST supply the
  merged vector, in either form of DV-3. Without the merged vector, the merge is a conflict.

  The merge verifies these requirements of a supplied vector, and a violation is a conflict:
  - The `cardinality` is at least the `cardinality` of each side.
  - If inline, the vector contains the positions of the inline vectors of both sides.
- **MRG-6.** A merge MAY have a **selection**: tables, by `table_id`, and namespaces. Without a selection, the merge
  includes all changes of the branch.
  - The selection of a namespace is recursive: the namespace, all nested namespaces, and their properties and tables.
    The tables are determined by their names on the branch at `LATEST`.
  - The selection of a table includes the changes to its namespace and parent namespaces, except for namespace
    properties.

  A merge is invalid if the branch has changes but the selection has none. MRG-2 to MRG-5 apply to the selection. The
  **remaining changes** are the changes of the branch outside the selection.
- **MRG-7.** A commit on the branch, after `begin_seq` of its open `ref_base` row, can touch both a table with selected
  open rows and a table with remaining changes. Such a commit makes the merge a conflict, unless the caller allows the
  partial merge of commits. A partial merge applies only the selected changes of the commit.
- **MRG-8.** In a merge with a selection, the remaining changes are **rebased** onto the merged state of the parent:
  - The remaining changes are compared with the changes on the parent since the fork point, as in MRG-3. A conflict
    fails the whole merge. If both sides changed the deletion vector of a file, the merge inserts the union on the
    branch at `m` (MRG-5).
  - The rows of the remaining changes stay open on the branch. The selected rows and the `ref_base` row change as in
    MRG-4.
  - The merge inserts a `snapshot` row on the branch at `m` (CMT-1) for each table with remaining changes, and updates
    the `head` row of the table:

    | Column | Value |
    |---|---|
    | `parent_snapshot_id` | The snapshot of the table on the parent at `m`. If the table does not exist on the parent, the previous snapshot on the branch. |
    | `schema_seq` | `m` if the remaining changes contain fields of the table. Otherwise, the `schema_seq` of the parent snapshot. |
    | `summary` | Only `operation`, with the value `rebase`. |
  - The rebased tables MUST satisfy §6–§8 on the branch. Table names MUST be unique on the branch, and its rebased
    tables and namespaces MUST satisfy NS-2 and NS-3. Otherwise, the merge is a conflict.

  After the merge, the state of the branch at `LATEST` is the state of the parent at `m` with the remaining changes
  applied. A read below `m` returns the same rows as before the merge (VIS-8). Without a selection, there are no
  remaining changes, and MRG-8 has no effect.

## 13. Retention and collection

A **retention policy** defines the retained history of a ref. *Collection* deletes collectable rows (RET-3), and the
owned objects (OWN-1) without remaining rows in the catalog.

### 13.1 Retention

- **RET-1.** The `retention` row of a ref is its retention policy. The **retention floor** of the ref is the minimum of
  the limits in the row:
  - `min_seq`, the lowest sequence number to retain.
  - `max_age`, the maximum age of the retained snapshots. The limit is the smallest `snapshot_id` of the ref with a
    commit time (TT-1) within the last `max_age`, or `OPEN` if there is none.
  - `min_snapshots`, the minimum number of snapshots to retain. The limit is the `snapshot_id` of the oldest of the last
    `min_snapshots` snapshots of the ref, `0` if the ref has fewer snapshots, or `OPEN` if `min_snapshots` is 0.

  A ref retains every snapshot at or above its retention floor. The floor is `0` without a `retention` row or without
  limits, and the ref retains every snapshot. The snapshots of a ref are the distinct `snapshot_id` values of its
  `snapshot` rows.
- **RET-2.** A ref is **live** if it is not deleted. The **retained reads** are the reads `(r, s)` of every live ref `r`
  at every `s` from its retention floor to `LATEST`. With a floor of `OPEN`, the only retained read of the ref is at
  `LATEST`.

  The levels of the chain of a retained read (VIS-3) are **reachable**. The inherited rows of a deleted ref remain
  reachable from its live descendants. A live branch retains the state of its parent at the fork point. A merge advances
  the fork point of the branch to the merge commit (MRG-4).
- **RET-3.** A row is **collectable** under these conditions:

  | Row | Condition |
  |---|---|
  | `data_file`, `tombstone`, `deletion_vector`, `ref_base` and the versioned tables | The row is not valid at any reachable level (VIS-4). |
  | `snapshot` | The snapshot is not the snapshot of its table at any retained read (CMT-2). |
  | `commit` | The `commit_seq` is not the id of a remaining snapshot, the `created_seq` of a ref or a `commit_seq` in `idempotency`. In addition, the ref is deleted, or the `commit_seq` is below the retention floor of the ref. |
  | `idempotency` | The ref is deleted, or the `app_id` has the prefix `iceberg:` (CMT-5) and the `commit_seq` is below the retention floor of the ref. |

  The change feed can thus return every commit within the retention, including commits without a snapshot (CHG-1). The
  `iceberg:` keys serve only retries. Any other `app_id` MAY be used for the lifetime of its writer. Collection never
  changes the result of a retained read.

  *Note.* For a live ref `r`, every sequence number at or above its retention floor is reachable, and so are the fork
  points in `r` of the retained reads of other refs. For a deleted ref, only these fork points are reachable. A row of
  `r` with the validity interval `[begin, end)` is collectable if and only if both conditions are true:

  - The interval contains none of these fork points.
  - `r` is deleted, or the row is closed and `end` is at or below the retention floor of `r`.

  The open rows of a live ref are never collectable.

### 13.2 Expiration and sweep

- **RET-4.** **Expiration** deletes collectable rows, in one or more transactions. A transaction MAY delete any subset
  of the collectable rows.

  The transaction that deletes the last `data_file` or `deletion_vector` row with an owned path also inserts the path
  into `deletion_queue`, pending deletion from storage. The `kind` is `data` for a data file and `puffin` for a Puffin
  file. The owner MAY be any table of the catalog (OWN-1). The object of a path without an owner remains in storage.

  Expiration deletes the `inline_file` and `file_footer` rows of a file with its last `data_file` row. An inline file
  has no object in storage. Rows are deleted before their objects.
- **RET-5.** Each transaction of an expiration is serialized against three operations: the creation of a ref at an
  earlier snapshot, the change of a retention policy and the deletion of a ref. Expiration need not be serialized
  against commits. A sweep needs no serialization.

  Expiration and the addition of a file are mutually exclusive per `path`. A path therefore cannot enter
  `deletion_queue` during the commit of its file. An implementation MAY lock a hash bucket of paths instead of a path,
  to limit the number of locks. The reference implementation uses 1,024 buckets.
- **RET-6.** A ref can only be created at `LATEST` or at a retained snapshot of its parent (BR-1). With RET-5, the
  creation of a ref never makes a collectable row reachable again.
- **RET-8.** A commit is refused if the `path` of an added data file or Puffin file is in `deletion_queue` (CMT-9).
  Writers SHOULD use a new path for each file, and not depend on this check.
- **RET-9.** A **sweep** deletes the objects in `deletion_queue` from storage after the grace period, `collect_grace`
  (LAY-2). The grace period starts at the insertion of the path into the queue. After the deletion of an object, the
  sweep deletes its row from the queue. A sweep is idempotent.

  A read SHOULD finish within the grace period, because the files are opened after query planning.

### 13.3 Orphans

- **RET-7.** An **orphan** is a path with an expired `intent` and no row in `data_file`, `deletion_vector` or
  `deletion_queue`. The collector reads the orphans from the `intent` table, without listing the storage. The collector
  deletes the object of each orphan and then its `intent` row.

  A commit is refused if the intent of an added data file or Puffin file has expired (CMT-9). A merge is refused if the
  intent of an added Puffin file has expired. After the renewal of an expired intent, the writer verifies the existence
  of the object (CMT-10).
- **RET-7b.** Writers without intents, such as Iceberg clients, can leave untracked files in storage. The collector MAY
  list the location and the owned prefixes of a table (OWN-1). An **untracked** object has no row in the catalog and is
  older than any write in progress. The collector inserts an expired `intent` for each untracked object, unless its path
  already has an `intent`. The object is then an orphan (RET-7).

  The files generated by the Iceberg projection (`metalake-*`) are excluded from collection, and have no rows in the
  catalog. The projection expires these files (REST-6), as in Iceberg snapshot expiration: the manifest lists,
  manifests, delete files and inline files unreachable from the served snapshots and older than `collect_grace`. A
  remaining metadata file can reference an expired snapshot, as in Iceberg.

### 13.4 Ownership

A table can contain external files, registered in place and still in use by another system, such as the files of a Hive
table. MetaLake reads, branches and merges external files, but deletes only owned files.

- **OWN-1.** A table **owns** the paths under its `location` and under its owned prefixes, the `owned_prefix` rows. Any
  other path of the table is **referenced**. Collection (RET-4, RET-7b) deletes an object only if a table of the catalog
  owns its path.

  A path is **under** a prefix if the path is equal to the prefix, or consists of the prefix, `/` and further path
  segments. A final `/` of the prefix is ignored.
- **OWN-2.** A commit MAY add owned prefixes to a touched table, with its `commit_seq` as `adopted_seq`. An adopted
  prefix is permanent, and has the scheme and authority of a path of the table, without a query or a fragment. The
  adoption deletes no objects. RET-7b applies to the untracked objects under the prefix.

### 13.5 Remote paths

A **remote path** is a read-only URL prefix outside the storage of the warehouse, with its own credential, such as a
bucket of another account. The files under a remote path are registered in place. MetaLake never writes, adopts or
deletes objects under a remote path.

- **RP-1.** The `url` of a remote path consists of a scheme, an authority and a path ending in `/`, without a query or a
  fragment. The `name` is unique in the catalog. The term *under* is defined in OWN-1.
- **RP-2.** Two prefixes **overlap** if they are equal or nested. A remote path MUST NOT overlap another remote path,
  the warehouse or the `location` of a table.
- **RP-3.** `credential` is an opaque reference to a credential, not a secret. The reader resolves the reference.
  Without the resolved credential, a reader cannot read the files under the remote path.
- **RP-4.** A path under a remote path is referenced, never owned. The `location` of a table cannot overlap a remote
  path (RP-2). A commit is refused if an added owned prefix overlaps a remote path (OWN-2). Collection (RET-4, RET-7b)
  never deletes an object under a remote path.
- **RP-5.** A commit on `main` creates or drops a remote path. `created_seq` is the `commit_seq` of its creation. A
  remote path cannot be dropped while a `data_file` or `deletion_vector` row references a path under the remote path.

## 14. Time and changes

- **TT-1.** Implementations MUST run PostgreSQL with `track_commit_timestamp = on`. The **commit time** of a commit is
  the commit timestamp of its transaction. After the commit, an asynchronous task copies the commit time to
  `commit.committed_at`. Until then, `committed_at` is `NULL`, and readers call `pg_xact_commit_timestamp` with the
  `xid` of the commit.

  PostgreSQL removes commit timestamps during vacuum. The task MUST copy each commit time before the removal of the
  timestamp. The task runs continuously, in batches, from the oldest commit. A visible commit without a commit time is a
  corruption of the catalog. Reads of the missing commit time, such as a time travel (TT-3) or change feed (CHG-1) read,
  are refused with SQLSTATE `0A000`. Implementations MUST NOT estimate a commit time.
- **TT-2.** The **commit order** of a catalog is the order of `(committed_at, commit_seq)`. The commit order can differ
  from the order of `commit_seq`, because concurrent commits can finish in a different order. Both orders agree for the
  commits of a `(ref, table)` (CMT-4).
- **TT-3.** A **time travel** read of table `t` on ref `r` as of time `T` is the read `(r, s)`, with `s` the first
  existing value of:
  1. The greatest `snapshot_id` of `t` on `r` committed at or before `T`, from the `begin_seq` of the `ref_base` row of
     `r` at `T`, or from 0 without one.
  2. The `begin_seq` of the `ref_base` row of `r` at `T`. For a table, the read then returns the state of the parent at
     the fork point.

  The `ref_base` row at `T` is the row with a `begin_seq` committed at or before `T` and an `end_seq` not committed at
  `T`. If neither value exists, no read corresponds to `T`. An example is a `T` before the creation of `r`.

  The same rule applies to a namespace, with the versions of the namespace and of its properties (NS-4) instead of the
  snapshots of the table.

  `s` is specific to each table: no single sequence number identifies the state of the catalog at `T` (TT-2). The read
  is repeatable once every commit with a commit time up to `T` is visible.

  Implementations MUST refuse a `T` later than one second before the current time. If `s` is below the retention floor
  of `r`, implementations MUST also refuse `T`, with SQLSTATE `22023`, because collection can have deleted the required
  files. No read of a deleted ref is retained (RET-2).
- **CHG-1.** The **change feed** returns commits in commit order (TT-2), after the cursor `(committed_at, commit_seq)`
  of the last delivered commit. The feed excludes the commits of the last second. PostgreSQL assigns the commit
  timestamp of a synchronous commit before the WAL flush and synchronous replication, and the commit becomes visible
  only after both.

  The feed returns every commit exactly once, without gaps, under two conditions:
  - Every commit becomes visible within one second of its commit timestamp.
  - The clock never goes backwards, even after a failover to another server.

  The feed excludes collected commits (RET-3), so a consumer with a lag longer than the retention can miss commits. The
  feed MAY be restricted to one table, and then returns only the commits with a snapshot of the table.
- **CHG-2.** The **changes of a table** `t` on ref `r` between two retained reads `(r, a)` and `(r, b)`, with `a < b`,
  are:
  - The added files, visible at `b` but not at `a`.
  - The removed files, visible at `a` but not at `b`.
  - The files visible at both with a different deletion vector, with both vectors.

  Files are identified by `file_id`. If either read is not retained, the query is refused with SQLSTATE `22023`. An
  engine computes the row-level changes, inserts and deletes, by reading these files and deletion vectors from storage,
  or from the catalog if inline.
- **CHG-3.** The **changes of a commit** `s` to table `t` are the changes between the retained reads `(r, s - 1)` and
  `(r, s)` (CHG-2). Each change contains the metadata required to read the file: path or inline content, sizes, stored
  footer, `spec_id`, partition values and `first_row_id`. The deletion vector determines the live rows of the file, at
  `s` for an added file and at `s - 1` for a removed file.

  The cost of the query is proportional to the number of files changed by the commit, not to the size of the table. The
  exception is a commit with a change to the `ref_base` row of `r`. A reader of row-level changes MAY skip the commits
  with operation `replace`, without changes to table data (CMT-11).

  *Note.* A merge without a selection changes the `ref_base` row of the branch at `m`, but inserts no snapshot of the
  branch (MRG-4). The feed of a table therefore contains no branch commit for the changes inherited at `m`. The changes
  of commit `m` on the branch include the inherited changes.
- **CHG-4.** A **streaming read** of table `t` on ref `r` returns an initial snapshot of the table and then the changes
  of each new commit:
  1. Read the current time `at`, the last sequence number drawn, `s`, and the transaction ID `X` of VIS-11, in this
     order. The reference function `stream_point()` returns the three values.
  2. Once `s` is stable, read the initial snapshot `(r, s)`.
  3. Read the change feed of `t` (CHG-1) from the cursor `(at, 0)`, without the commits of other refs and the commits at
     or below `s`.

  A streaming read thus reads every commit of `t` on `r` exactly once, under the conditions of CHG-1. The commits at or
  below `s` are in the initial snapshot. The commits above `s` have a commit time later than `at`, because their
  `commit_seq` was drawn after `at`. On a branch, the streaming read excludes the changes inherited in a merge (CHG-3).

  The feed does not report collected commits (CHG-1). Let `p` be the last commit of `t` read, below the retention floor
  of `r`. If `r` has no parent and the snapshot of `t` at the floor is at or below `p`, the reader did not miss any
  commit. Otherwise, the reader can have missed commits.
- **CHG-5.** A streaming read MAY instead start at a time `T`. The initial snapshot is the time travel read `(r, s)` as
  of `T` (TT-3). The change feed is read as in CHG-4, from the cursor `(T, 0)`.

  Every commit is also read exactly once, under the same conditions. The commits of a `(ref, table)` have the same order
  by `commit_seq` and by commit time (TT-2). The commits at or before `T` are therefore at or below `s`, and the later
  commits are above `s`.

  A streaming read from `T` requires no transaction ID and no stable sequence number. TT-3 refuses a `T` within the last
  second, the interval of CHG-1. Readers with the same `T` read the same initial snapshot and the same commits, at any
  start time. The workers of an engine can thus divide the files of a table and read each commit completely. The read is
  refused if `r` did not exist at `T`.

## 15. Partition values

Partition values follow the partition transforms of the Iceberg table specification, format version 3 (Apache Iceberg
1.10.0), including the truncate transform details and the hash requirements (Appendix B).

- **PAR-1.** A partition transform produces a partition value from a source value `v`. The partition value of a null is
  null.

  | Transform | Partition value |
  |---|---|
  | `identity` | `v` |
  | `bucket[N]` | `(h & 2147483647) mod N`, with `h` the 32-bit Murmur3 hash of `v`, x86 variant, seed 0, as a signed integer |
  | `truncate[W]` | For `int` and `long`, `v - (((v mod W) + W) mod W)`. For `decimal`, the same formula on the unscaled value. For `string`, the first `W` code points. For `binary`, the first `W` bytes. |
  | `year`, `month`, `day`, `hour` | The number of years, months, days or hours from 1970-01-01T00:00 UTC to `v`, rounded down |
  | `void` | Null |

  The hash input of `bucket[N]` depends on the type. A `long` is 8 bytes, little-endian:

  | Type | Hash input |
  |---|---|
  | `int`, `long` | The value as a `long` |
  | `date` | Days from 1970-01-01, as a `long` |
  | `time` | Microseconds from midnight, as a `long` |
  | Timestamp types | Microseconds from 1970-01-01T00:00 UTC, as a `long`. Nanoseconds are divided by 1000 and rounded down. |
  | `decimal` | The unscaled value in two's complement, with the minimum number of bytes, big-endian |
  | `string` | UTF-8 bytes |
  | `uuid` | 16 bytes, big-endian |
  | `fixed`, `binary` | The bytes |
- **PAR-2.** The partition values of a file are the same for all its rows. `data_file.partition` stores one per field of
  the partition spec, in the Iceberg JSON single-value serialization of the result type of the transform. The result
  type is the source type for `identity` and `truncate`, and `int` for the others.
- **PAR-3.** A commit refuses a file with a partition value inconsistent with its statistics. The check covers each
  partition field with a transform `T` other than `void`, a visible source field and statistics in the file. The bounds
  are converted as in STA-7:

  | Partition value | Requirement |
  |---|---|
  | Null | `lower` and `upper` are `NULL`: the file has no non-null source values. |
  | Not null | `null_count` is 0, if known. The next two rows apply if neither bound is `NULL`. |
  | `value`, from `identity`, `truncate`, `year`, `month`, `day` or `hour` | `T(lower)` and `T(upper)` are equal to `value`. For `string` and `binary`, `T(lower) <= value <= T(upper)`. |
  | `value`, from `bucket[N]` | `T(lower)` is equal to `value`, if `lower = upper` and the source type is neither `string` nor `binary`. |

  The transforms of the third row preserve the order of the source values. The bounds of `string` and `binary` MAY be
  truncated (STA-8), so their partition value can be between both results.

## 16. Iceberg projection

The **projection** generates the Iceberg metadata of a MetaLake table from the catalog: table metadata, manifest lists
and manifests. The projection also applies an Iceberg REST `updateTable` as a MetaLake commit. The generated files are
derived data, not a source of truth.

The projection follows format version 2 of the Iceberg table specification and the REST catalog API
([`open-api/rest-catalog-open-api.yaml`](https://github.com/apache/iceberg/blob/apache-iceberg-1.11.0/open-api/rest-catalog-open-api.yaml)),
as published with Apache Iceberg 1.11.0. Server-side scan planning (`planTableScan`) is not in v0.1.

The Iceberg harness (`v0/conformance/iceberg/`) checks the `ICE` rules with PyIceberg. The `REST` rules are requirements
for an Iceberg REST server of the projection. The server tests check the `REST` rules.

### 16.1 Outbound

- **ICE-1.** The table metadata of a table `t` has these fields:

  | Field | Value |
  |---|---|
  | `format-version` | 2. Format version 3 requires row lineage (§19). |
  | `table-uuid` | `table_id`. |
  | `location` | `tbl.location`. |
  | `last-sequence-number`, `last-updated-ms` | The greatest `snapshot_id` and commit time of the served snapshots and of a creation without files. |
  | `last-column-id`, `last-partition-id` | The counters of the table. |
  | `schemas` | One schema for each distinct `schema_seq` of the served snapshots, in the JSON form of TYP-6, with the `schema_seq` as `schema-id`. |
  | `current-schema-id` | The `schema-id` of the current snapshot of `main`. |
  | `partition-specs` | Every partition spec of the table, with its single source field in `source-id`. |
  | `sort-orders` | Every sort order of the table, and the unsorted order 0. |
  | `default-spec-id`, `default-sort-order-id` | The defaults of `main`. |
  | `properties` | The properties visible on `main`. |
  | `snapshots` | The served snapshots (ICE-2). |
  | `current-snapshot-id` | The current snapshot of `main`. |
  | `refs` | The type of each live ref with the table, and its current snapshot of the table (CMT-2). |
  | `snapshot-log` | The current snapshot of `main` and its served ancestors, from oldest to newest, with their `timestamp-ms`. |
  | `metadata-log` | Empty. A metadata file never refers to a previous metadata file, and is therefore reproducible (REST-6). |

  Each snapshot has these fields:

  | Field | Value |
  |---|---|
  | `snapshot-id`, `sequence-number` | The `snapshot_id`. |
  | `timestamp-ms` | The commit time (TT-1) in milliseconds, rounded up. A read as of any millisecond then returns the same snapshot as TT-3. |
  | `parent-snapshot-id`, `schema-id` | The parent snapshot and the schema of the snapshot. |
  | `manifest-list` | The path of the manifest list of the snapshot. |
  | `summary` | The summary of the snapshot, with the corresponding Iceberg `operation`. |

  The Iceberg `operation` of a `merge` with only added files is `append`. The Iceberg `operation` of any other `merge`
  and of a `rebase` is `overwrite`.

  An Iceberg table has no snapshot before its first write. A creation snapshot without files is therefore not served
  while it is the current snapshot of `main`, and `refs` excludes the refs to this snapshot.

  On `main`, the parent of each snapshot is the previous snapshot. The `snapshot-log` is thus the history of the current
  snapshot. A time travel read of an engine uses the last entry at or before the time, the same snapshot as in TT-3.

  An Iceberg schema id is a 32-bit integer. The projection thus requires a `commit_seq` below 2³¹.
- **ICE-2.** The projection serves every remaining snapshot of the table. After a conflict, a client can thus retry its
  commit from any served snapshot. The manifests of a snapshot `S` of ref `R` list exactly the files visible at
  `(R, S)`, with this status:

  | Status | Files |
  |---|---|
  | `ADDED` | The files added on `R` by the commit of `S`, and the files in a reused manifest, added by an earlier snapshot. |
  | `EXISTING` | Any other visible file. |

  Each data manifest entry has the spec, partition, record count, size and statistics (ICE-3) of the file. The
  `snapshot_id` and the data sequence number of the entry are the `begin_seq` of the `data_file` row. The
  `added_snapshot_id` of a manifest is the greatest `begin_seq` of its entries. All the entries of a data manifest have
  the same status, so the manifests of `S` identify the files added by `S`.
- **ICE-3.** The projection serves each bound in the Iceberg single-value serialization for the type of the field at the
  snapshot, converted from the MetaLake encoding (§8, STA-7):

  | Type | Encoding |
  |---|---|
  | `int`, `date` | 4 bytes, little-endian. |
  | `long`, `time` and timestamps | 8 bytes, little-endian. |
  | `float`, `double` | IEEE 754 in 4 and 8 bytes, little-endian. |
  | `decimal` | The unscaled value in two's complement, big-endian, with the minimum number of bytes. |
  | `uuid` | 16 bytes, big-endian. |
  | `geometry`, `geography` | IEEE 754 in 8 bytes, little-endian, for each coordinate. |
  | Other types | The bytes of the value. |

  Counts are served without conversion.
- **ICE-4.** The projection converts each deletion vector, inline or in a Puffin file, to an Iceberg v2 position delete
  file. The position delete file is a Parquet file at `<location>/metalake-deletes/<file_id>-<begin_seq>.parquet`, with
  one row per position, sorted by position, and these columns:

  | Column | Field id | Value |
  |---|---|---|
  | `file_path` | 2147483546 | The served path of the data file. |
  | `pos` | 2147483545 | The position. |

  A delete manifest lists the position delete file, with these values: the `record_count` is the cardinality of the
  vector, the `referenced_data_file` is the data file, and the `snapshot_id` and the data sequence number are the
  `begin_seq` of the vector. The data sequence number of the data file is less than or equal to the `begin_seq` of the
  vector, as Iceberg requires.
- **ICE-5.** The projection serves an inline file as an exact copy in a Parquet file, at
  `<location>/metalake-inline/<file_id>.parquet`. The generated metadata does not contain the rows of the file.

- **ICE-7.** The projection serves the existing namespaces of its ref (NS-1). A listing returns the direct children of a
  parent namespace. A load returns the properties of a namespace (NS-4). The creation, the property updates and the drop
  of a namespace are commits (NS-2, NS-3). The drop fails with the Iceberg `NamespaceNotEmptyException` (HTTP 409) if
  the namespace is not empty.

  A namespace cannot be renamed, as in the Iceberg REST specification.

### 16.2 Inbound

- **ICE-6.** The projection applies an Iceberg REST `updateTable` as one MetaLake commit on the ref of its
  `set-snapshot-ref`:

  | Request | Commit |
  |---|---|
  | The requirement `assert-ref-snapshot-id` | `expected_snapshot` (CMT-6). A mismatch fails with 409 `CommitFailedException`. |
  | `ADDED` entries of the manifests added by the new snapshot | Added files, with bounds converted from the Iceberg serialization to the MetaLake encoding (STA-5). The bounds of `geometry` and `geography` are ignored. |
  | `DELETED` entries of the manifests added by the new snapshot | Removed files. A file neither visible on the ref nor added in the same request fails with 409. |
  | Several chained snapshots | One commit. |
  | `set-statistics`, `remove-statistics`, `set-partition-statistics`, `remove-partition-statistics` | None. Iceberg statistics files are informational, and the catalog has its own statistics. |
  | Any other update | Refused in v0.1, except for the updates of §16.3. |

  The response contains the table metadata after the commit, with the snapshot id assigned by MetaLake.

### 16.3 Iceberg REST

- **REST-1.** `/v1/config` returns in `endpoints` the exact list of supported endpoints: namespaces, tables,
  `renameTable`, `transactions/commit` and `loadCredentials` (REST-11). Server-side scan planning, remote signing,
  metrics, views, `register` and `unregister` are not in v0.1.
- **REST-2.** The HTTP status of a commit response is:

  | Status | Result |
  |---|---|
  | 409 | The commit is not applied. |
  | 5xx | The commit state is unknown. The client raises `CommitStateUnknownException`. |
  | 400 | The commit is invalid. |
  | 403 | The role does not have the required permission. |

- **REST-3.** The UUID of the table must match the requirement `assert-table-uuid`. A commit with a snapshot is
  idempotent (CMT-5), with the idempotency key `iceberg:<table_id>:<snapshot-id>` as `app_id` and 1 as `app_version`.
  `<snapshot-id>` is the snapshot id proposed by the client, constant across retries. A retry after a lost response
  therefore returns 200 without a second commit.
- **REST-4.** Every table is served with `write.delete.mode`, `write.update.mode` and `write.merge.mode` set to
  `copy-on-write`. Inbound delete files are not supported: an `updateTable` with an added delete file is refused with
  400 and a descriptive error message. The removal of a delete file is ignored, because a deletion vector is removed
  with its data file.
- **REST-5.** A load applies Iceberg snapshot expiration to each ref. The response contains the current snapshot of the
  ref and its remaining ancestors under either condition:

  | Property | Condition | Default |
  |---|---|---|
  | `history.expire.max-snapshot-age-ms` | The maximum age of the snapshot. | 5 days |
  | `history.expire.min-snapshots-to-keep` | The number of most recent snapshots of the ref. | 1 |

  The other snapshots of ICE-2 are not served. MetaLake can still read them in the catalog, under the retention policy
  (§13).
- **REST-6.** Manifests are generated at table load. Every file referenced in a response exists. For append-only
  commits, the server reuses the manifests of the parent snapshot. The generated files are under `<location>/metalake-*`
  and are reproducible.

  The server merges manifests smaller than `commit.manifest.target-size-bytes`, the target size, with the value of the
  property at load time, also for older snapshots. Manifest merging does not change the set of listed files.

  The server retains the latest metadata file of a table and the `write.metadata.previous-versions-max` previous ones
  (100 by default).

  If `metalake.iceberg.metadata` is `on-commit` on a ref (REST-9), the server SHOULD generate the manifests and a
  metadata file asynchronously, within seconds of each commit to the table on the ref. Commits do not wait for metadata
  generation. A load returns the same metadata in both modes. At startup, the server generates the missing metadata of
  these tables. Metadata generation is deterministic, so a single process MAY generate the metadata for every server of
  a catalog.

  A metadata file contains the state of the table at generation time, without later commits. For a reader of only the
  metadata file, the table is as old as the last load, or a few seconds behind the last commit in `on-commit` mode.
- **REST-7.** `createTable` creates the table in one commit. The server assigns new field ids from 1 and partition field
  ids from 1000, and ignores the ids in the request. With `stage-create`, the server returns the table metadata without
  a commit. A subsequent `updateTable` with `assert-create` creates the table with its first files in one commit.
- **REST-8.** `dropTable` and `renameTable` are commits. The objects of a dropped table are deleted under the retention
  policy (§13), because the table can remain on other refs. `purgeRequested` has no effect.
- **REST-9.** `set-properties` and `remove-properties` apply to every property except `format-version` and the write
  modes (REST-4). `transactions/commit` applies changes to several tables atomically, in one commit on one ref. Changes
  on several refs are refused.

  The table property `metalake.iceberg.metadata` (TBL-2) selects the mode of metadata generation on a ref:

  | Value | Metadata generation |
  |---|---|
  | `on-load` | At table load (REST-6), the default. |
  | `on-commit` | After each commit. |

  A request with any other value is refused. Any other value set by another writer is equivalent to `on-load`.
- **REST-10.** Requests are authenticated with a bearer token, as `Authorization: Bearer`. A token has the `reader` or
  `writer` role of the protocol (§2), with the permissions of the role in the catalog. The server stores only the hash
  of a token.
- **REST-11.** **Credential vending** returns temporary credentials for the storage of a table in `storage-credentials`.
  A load and `createTable` return credentials under two conditions:
  - The request has the header `X-Iceberg-Access-Delegation: vended-credentials`.
  - The table location (`tbl.location`) is in object storage, regardless of the warehouse.

  The response has one credential for each storage prefix with files of the table, starting with the table location. The
  scope of a credential is its prefix, with read-only access for a `reader` and read and write access for a `writer`.
  Every credential expires. The server never returns a long-term key. The issuer of a credential depends on the store:

  | Store | Scope | Issuer |
  |---|---|---|
  | GCS | Credential Access Boundary | Google STS |
  | Azure | SAS on the directory | The server, with the account key or a user delegation key |
  | S3 | Session policy of `AssumeRole` | AWS STS |

  On AWS, the scope cannot be restricted without a role to assume. The server then issues credentials with
  `GetSessionToken`, only for a `writer` and only from a long-term key, because AWS does not issue a session token from
  temporary credentials.

  Each credential contains the Iceberg client properties of its store:

  | Store | Credential | Refresh endpoint |
  |---|---|---|
  | S3 | `s3.access-key-id`, `s3.secret-access-key`, `s3.session-token`, `s3.session-token-expires-at-ms`, `client.region`, `s3.region` and, for a custom endpoint, `s3.endpoint` and `s3.path-style-access` | `client.refresh-credentials-endpoint` |
  | GCS | `gcs.oauth2.token`, `gcs.oauth2.token-expires-at` | `gcs.oauth2.refresh-credentials-endpoint` |
  | Azure | `adls.sas-token.<account host>`, `adls.sas-token.<account name>`, `adls.sas-token-expires-at-ms.<account host>` | `adls.refresh-credentials-endpoint` |

  The refresh endpoint is `loadCredentials`. The credentials of a staged `createTable` have no refresh endpoint, because
  the table does not exist until its commit. If the server cannot issue the requested credentials, `createTable` fails
  without creating the table.

  Only authenticated requests (REST-10) receive credentials. A request for credentials without a token fails with 403,
  before any file read.

  A single-user server, such as the local server of a lake, has one token, with the `writer` role, readable only by the
  user. No network address replaces the token, including loopback.

  For a local table location, a load returns no credential, and clients read the files directly.

  A table registered from a remote path (§13.5), with the source in the property `metalake.register.source`, has an
  additional credential for the source, issued from the credential of the remote path (RP-3). The additional credential
  is read-only for every role, including `writer` (RP-4). If the scope cannot be restricted, as with an AWS key without
  a role to assume, a load with a request for credentials is refused.
- **REST-12.** `updateTable` and `transactions/commit` validate these requirements against the definition of the table
  on `main`, as in a load (ICE-1), for a commit on any ref: `assert-current-schema-id`, `assert-last-assigned-field-id`,
  `assert-last-assigned-partition-id`, `assert-default-spec-id` and `assert-default-sort-order-id`. A mismatch fails
  with 409, and nothing is applied (REST-2). `assert-table-uuid` and `assert-ref-snapshot-id` follow REST-3 and ICE-6.

  These requirements detect a change of the definition between the planning and the commit of a write. DuckDB
  sends the requirements with every insert. For a commit to `main` with these requirements but without
  `assert-ref-snapshot-id`, the `expected_snapshot` (CMT-6) is the snapshot of the validated definition. A concurrent
  change of the definition thus also fails with 409.

  Definition updates on an existing table are refused (§19), with two exceptions:

  | Updates | Commit |
  |---|---|
  | `add-spec` and `set-default-spec` to the added spec, or only `set-default-spec` to a spec of the table | A new default spec (TBL-3). |
  | `add-schema` and `set-current-schema` to the added schema | The column changes between the current schema and the added schema. |

  The server matches columns by field id. A column can be added last, dropped, renamed, widened (TYP-3) or made
  optional. New partition fields and columns have new ids from the counters of the table (ID-5). The ids in the request
  are ignored.

  Neither update can be combined with a snapshot. The `expected_snapshot` of the commit is the current snapshot at the
  validation of the request. These changes are refused:
  - `add-spec` without `set-default-spec` to the added spec, or `add-schema` without `set-current-schema` to the added
    schema.
  - A return to an earlier schema.
  - A new nested column, or a change in a nested field.
  - A new column with a default, a change of a default, or a widening with a different default value.
  - A change of the identifier fields.
  - A change in the order or the `doc` of a column, or a column made required.

## 17. Conformance

An implementation **conforms** to this specification under these conditions:

- The written catalogs satisfy §2 to §15.
- Every read returns the same result as the reference implementation, for the same catalog, ref and sequence number.
- The Iceberg projection, if any, satisfies §16. The projection is optional.

The SQL suite (`v0/run.sh`) checks every rule except RET-7b and the `ENG`, `ICE` and `REST` rules. The Iceberg harness
(`v0/conformance/iceberg/run.sh`) checks the `ICE` rules. Both run against the reference implementation. To demonstrate
conformance, an implementation passes the SQL suite with its own operations instead of the operations of the reference
implementation. An implementation with a projection also passes the harness.

## 18. Versioning

- `format_version` (LAY-2) is an integer. This text defines versions `0` and `1`. The first commit that sets a name
  mapping changes `format_version` to `1` (ENG-4).
- A change is **forward-compatible** if a reader of the previous text can ignore the change and still read the catalog
  correctly. A forward-compatible change keeps `format_version`. Examples are an optional column, a table and a
  property. LAY-1 includes the added tables. Readers ignore unknown columns and tables.
- Any other change increments `format_version`. The text of the new version specifies the migration from the previous
  version. A reader refuses an unknown version (LAY-3).
- `writer_version` (LAY-5) is an integer. A forward-compatible change with a new requirement for writers increments
  `writer_version`.
- `protocol_version` is the version of the functions installed in the catalog. The `protocol_version` of the client and
  the catalog MUST match. Otherwise, the client refuses the catalog. `metalake migrate` installs the functions of the
  client.
- Rule ids are never reused or renumbered.

Versions of this specification:

| Key | Value |
|---|---|
| `format_version` | `0` or `1` |
| `writer_version` | `5` |
| `protocol_version` | `4` |

### 18.1 Migrations

A **migration** upgrades a catalog with an earlier `writer_version` to the current one, in one transaction. The
migration applies the changes of every later `writer_version` in order, and changes no existing table data:

| `writer_version` | Catalog changes |
|---|---|
| `1` | Inserts a `commit` row on `main` with operation `migrate`. Inserts the missing namespaces of the tables at `LATEST`, and their parents, on `main` and on every other live branch. |
| `2` | Creates `deletion_queue` and the indexes of `v0/schema/`. Sets `collect_grace` to `1 day` if absent. |
| `3` | None. |
| `4` | Creates an empty `owned_prefix`. |
| `5` | Creates an empty `remote_path`. |

A new catalog has no namespace. After a migration to `writer_version` 4 or later, existing paths under the table
location are owned (OWN-1), including all files written by MetaLake. Existing paths outside the table location, such as
files from Iceberg clients (ICE-6), are referenced, and collection does not delete the objects.

## 19. Not in v0.1

These features are not in v0.1:

- **Row lineage.** `data_file.first_row_id` MAY be `NULL`, and readers ignore the column. Iceberg format version 3
  requires row lineage, so v0.1 has no projection to version 3 and no native deletion vectors of version 3 (§16).
- **Equality deletes**, in the catalog or from Iceberg writers. An inbound Iceberg delete file is refused.
- **Server-side scan planning** in the projection (`planTableScan`).
- **Inbound Iceberg updates**, except for the updates of §16.3. On an existing table, Iceberg clients can set a new
  default spec and make the column changes of REST-12, but cannot change the sort order, remove unused specs or schemas,
  or replace the table. Only MetaLake commits change the sort order.
- **Position deletes from Iceberg writers.** The row-level `DELETE`, `UPDATE` and `MERGE` of Trino are refused. The
  `INSERT` of Trino and the deletion of entire partitions are supported. The conversion of position deletes to deletion
  vectors is the first extension planned after v0.1.
- **Credentials for a single query.** The smallest scope of a credential is the prefix of a table, with read or write
  access (REST-11). A scope limited to the files of one scan requires server-side scan planning.
- **Merges** into a ref other than the parent, and merges with conflict detection by row or predicate, instead of by
  file and key (§12).
- **`variant` bounds** (STA-9).
- **Views, functions, models** and any other catalog object apart from tables, namespaces and remote paths. A namespace
  cannot be renamed, and its drop does not drop its tables (NS-3).
- **Table constraints**, **encryption**, **catalog databases other than PostgreSQL**, and **transactions across
  catalogs**.
