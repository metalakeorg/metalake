// Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.
// Boundary: consola (medium language, direction inbound, control both_ours, fidelity lossless).
// Standard: typescript-error. Discriminator: tipo-generado.

/** Qué hace quien llama: usage, conflict, failed o unknown; solo este. */
export type Kind = 'usage' | 'conflict' | 'failed' | 'unknown';

/** Si repetir sirve, y qué repetir. */
export type Retry = 'never' | 'call' | 'transaction';

/** A qué parte pertenece la condición. */
export type Class = 'condition' | 'internal' | 'boundary';

/** `BUILD_FEATURE_NOT_ENABLED`: build feature <feature> not enabled[, path <path>][, credential <credential>] */
export type BuildFeatureNotEnabled =
  | { condition: 'BUILD_FEATURE_NOT_ENABLED'; params: { feature: string; path?: string; credential?: string } }
  | { condition: 'BUILD_FEATURE_NOT_ENABLED.HDFS'; params: { feature: string; path?: string; credential?: string } }
  | { condition: 'BUILD_FEATURE_NOT_ENABLED.DISTRIBUTED'; params: { feature: string; path?: string; credential?: string; url?: string } }
  | { condition: 'BUILD_FEATURE_NOT_ENABLED.CLOUD_CREDENTIAL'; params: { feature: string; path?: string; credential?: string } };

/** `COLUMN_NOT_FOUND`: column <column> not found[, table <table>][, usage <usage>][, path <path>] */
export interface ColumnNotFound {
  condition:
    | 'COLUMN_NOT_FOUND'
    | 'COLUMN_NOT_FOUND.FIELD_ID';
  params: { column: string; table?: string; usage?: string; path?: string };
}

/** `ENGINE_UNAVAILABLE`: engine <engine> unavailable: url <url>[, engine type <engine_type>][, count <count>][: <cause>] */
export interface EngineUnavailable {
  condition:
    | 'ENGINE_UNAVAILABLE'
    | 'ENGINE_UNAVAILABLE.CONNECTION_FAILED'
    | 'ENGINE_UNAVAILABLE.BUSY'
    | 'ENGINE_UNAVAILABLE.TIMEOUT'
    | 'ENGINE_UNAVAILABLE.TRUNCATED_RESPONSE';
  params: { engine: string; url: string; engine_type?: string; count?: string; cause?: string };
}

/** `FIELD_TYPE_CONFLICT`: field <field> type conflict: type <type>[, from <from>][, to <to>] */
export interface FieldTypeConflict {
  condition: 'FIELD_TYPE_CONFLICT';
  params: { field: string; type: string; from?: string; to?: string };
}

/** `INTERNAL_ERROR_COMMIT`: internal error (commit) */
export type InternalErrorCommit =
  | { condition: 'INTERNAL_ERROR_COMMIT.DUPLICATE_TABLE_ID'; params: Record<string, never> }
  | { condition: 'INTERNAL_ERROR_COMMIT.INVALID_FIELD_ID'; params: { field: string } }
  | { condition: 'INTERNAL_ERROR_COMMIT.INVALID_PARTITION_FIELD_ID'; params: { field: string } }
  | { condition: 'INTERNAL_ERROR_COMMIT.INVALID_STATISTICS'; params: { field?: string; column?: string; file?: string } }
  | { condition: 'INTERNAL_ERROR_COMMIT.PARTITION_VALUE_STATISTICS_MISMATCH'; params: { file?: string; seq?: string } }
  | { condition: 'INTERNAL_ERROR_COMMIT.INVALID_INLINE_FILE'; params: { file?: string; seq?: string } }
  | { condition: 'INTERNAL_ERROR_COMMIT.FOOTER_SIZE_MISMATCH'; params: { seq: string; footer: string; file?: string } }
  | { condition: 'INTERNAL_ERROR_COMMIT.INVALID_OWNED_PREFIX'; params: { prefix?: string } }
  | { condition: 'INTERNAL_ERROR_COMMIT.DELETION_VECTOR_OUT_OF_RANGE'; params: { file: string; seq?: string; path?: string } }
  | { condition: 'INTERNAL_ERROR_COMMIT.INVALID_ID_CLASS'; params: { kind: string } }
  | { condition: 'INTERNAL_ERROR_COMMIT.TABLE_NOT_FOUND'; params: Record<string, never> };

/** `INTERNAL_ERROR_ICEBERG_SERVER`: internal error (iceberg server) */
export type InternalErrorIcebergServer =
  | { condition: 'INTERNAL_ERROR_ICEBERG_SERVER.MALFORMED_MANIFEST'; params: { cause?: string } }
  | { condition: 'INTERNAL_ERROR_ICEBERG_SERVER.DELETE_FILE_WRITE_FAILED'; params: { cause: string } }
  | { condition: 'INTERNAL_ERROR_ICEBERG_SERVER.TABLE_METADATA_SERIALIZE_FAILED'; params: { path: string; cause: string } }
  | { condition: 'INTERNAL_ERROR_ICEBERG_SERVER.PARTITION_SOURCE_NOT_FOUND'; params: { field: string } }
  | { condition: 'INTERNAL_ERROR_ICEBERG_SERVER.PARTITION_VALUE_TYPE_MISMATCH'; params: { file: string } }
  | { condition: 'INTERNAL_ERROR_ICEBERG_SERVER.MISSING_FILE_CONTENT'; params: { file: string } }
  | { condition: 'INTERNAL_ERROR_ICEBERG_SERVER.SNAPSHOT_DEFINITION_NOT_FOUND'; params: { seq: string } }
  | { condition: 'INTERNAL_ERROR_ICEBERG_SERVER.REF_UPDATE_FAILED'; params: { pipeline: string; ref: string; status: string } };

/** `INTERNAL_ERROR_LAKE`: internal error (lake) */
export type InternalErrorLake =
  | { condition: 'INTERNAL_ERROR_LAKE.MALFORMED_PARTITION_FIELD'; params: { value?: string; field?: string } }
  | { condition: 'INTERNAL_ERROR_LAKE.PARTITION_SOURCE_NOT_FOUND'; params: Record<string, never> }
  | { condition: 'INTERNAL_ERROR_LAKE.MISSING_NESTED_FIELD'; params: { engine_type: string } }
  | { condition: 'INTERNAL_ERROR_LAKE.MALFORMED_COMMIT_CHANGE'; params: { value?: string; key?: string; point?: string } }
  | { condition: 'INTERNAL_ERROR_LAKE.COMMIT_TIME_OUT_OF_RANGE'; params: { seq: string } }
  | { condition: 'INTERNAL_ERROR_LAKE.TABLE_SNAPSHOT_NOT_FOUND'; params: { table: string; snapshot: string } }
  | { condition: 'INTERNAL_ERROR_LAKE.TABLE_DEFINITION_NOT_FOUND'; params: Record<string, never> }
  | { condition: 'INTERNAL_ERROR_LAKE.NEW_REF_NOT_FOUND'; params: Record<string, never> }
  | { condition: 'INTERNAL_ERROR_LAKE.MALFORMED_TABLE_DEFINITION'; params: { part?: string; cause?: string } };

/** `INVALID_ENGINE_TYPE`: invalid engine type <engine_type>: known <known> */
export interface InvalidEngineType {
  condition: 'INVALID_ENGINE_TYPE';
  params: { engine_type: string; known: string };
}

/** `LAKE_CORRUPTED`: lake corrupted */
export type LakeCorrupted =
  | { condition: 'LAKE_CORRUPTED.REF_PARENT_CYCLE'; params: { seq: string } };

/** `MISSING_STATEMENT`: missing statement */
export interface MissingStatement {
  condition:
    | 'MISSING_STATEMENT'
    | 'MISSING_STATEMENT.EMPTY_TEXT'
    | 'MISSING_STATEMENT.NO_SOURCE';
  params: Record<string, never>;
}

/** `PARQUET_READ_FAILED`: parquet read failed: value <value>: <cause> */
export interface ParquetReadFailed {
  condition: 'PARQUET_READ_FAILED';
  params: { value: string; cause: string };
}

/** `SEQUENCE_OUT_OF_RANGE`: sequence out of range: table <table>, seq <seq>, stable <stable>, value <value> */
export interface SequenceOutOfRange {
  condition: 'SEQUENCE_OUT_OF_RANGE';
  params: { table: string; seq: string; stable: string; value: string };
}

/** `STORAGE_LIST_FAILED`: storage list failed: <cause> */
export interface StorageListFailed {
  condition: 'STORAGE_LIST_FAILED';
  params: { cause: string };
}

/** `TABLE_ALREADY_EXISTS`: table <table> already exists[, ref <ref>][, operation <operation>] */
export interface TableAlreadyExists {
  condition: 'TABLE_ALREADY_EXISTS';
  params: { table: string; ref?: string; operation?: string };
}

/** `TABLE_NOT_FOUND`: table <table> not found[, ref <ref>][, namespace <namespace>][, pipeline <pipeline>][, seq <seq>][, tables <tables>] */
export interface TableNotFound {
  condition:
    | 'TABLE_NOT_FOUND'
    | 'TABLE_NOT_FOUND.AT_SEQUENCE'
    | 'TABLE_NOT_FOUND.IN_ANY_BRANCH'
    | 'TABLE_NOT_FOUND.AT_STATEMENT_START'
    | 'TABLE_NOT_FOUND.IN_TABLE_LIST';
  params: { table: string; ref?: string; namespace?: string; pipeline?: string; seq?: string; tables?: string };
}

/** `TABLE_SNAPSHOT_CONFLICT`: table <table> snapshot conflict */
export interface TableSnapshotConflict {
  condition: 'TABLE_SNAPSHOT_CONFLICT';
  params: { table: string };
}

/** Any condition of the catalog, discriminated by `condition`. */
export type Condition =
  | BuildFeatureNotEnabled
  | ColumnNotFound
  | EngineUnavailable
  | FieldTypeConflict
  | InternalErrorCommit
  | InternalErrorIcebergServer
  | InternalErrorLake
  | InvalidEngineType
  | LakeCorrupted
  | MissingStatement
  | ParquetReadFailed
  | SequenceOutOfRange
  | StorageListFailed
  | TableAlreadyExists
  | TableNotFound
  | TableSnapshotConflict;

/** The name of every condition (without its reason), to check a problem at run time. */
export const CONDITIONS: ReadonlySet<string> = new Set([
  'BUILD_FEATURE_NOT_ENABLED',
  'COLUMN_NOT_FOUND',
  'ENGINE_UNAVAILABLE',
  'FIELD_TYPE_CONFLICT',
  'INTERNAL_ERROR_COMMIT',
  'INTERNAL_ERROR_ICEBERG_SERVER',
  'INTERNAL_ERROR_LAKE',
  'INVALID_ENGINE_TYPE',
  'LAKE_CORRUPTED',
  'MISSING_STATEMENT',
  'PARQUET_READ_FAILED',
  'SEQUENCE_OUT_OF_RANGE',
  'STORAGE_LIST_FAILED',
  'TABLE_ALREADY_EXISTS',
  'TABLE_NOT_FOUND',
  'TABLE_SNAPSHOT_CONFLICT',
]);
