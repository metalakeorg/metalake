// Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.
// Boundary: consola (medium language, direction inbound, control both_ours, fidelity lossless).
// Standard: typescript-error. Discriminator: tipo-generado.

/** Qué hace quien llama: usage, conflict, failed o unknown; solo este. */
export type Kind = 'usage' | 'conflict' | 'failed' | 'unknown';

/** Si repetir sirve, y qué repetir. */
export type Retry = 'never' | 'call' | 'transaction';

/** A qué parte pertenece la condición. */
export type Class = 'condition' | 'internal' | 'boundary';

/** `AMBIGUOUS_CHANGE_FEED_START`: ambiguous change feed start: table <table> */
export interface AmbiguousChangeFeedStart {
  condition: 'AMBIGUOUS_CHANGE_FEED_START';
  params: { table: string };
}

/** `AMBIGUOUS_POSTGRES_CREDENTIAL`: ambiguous postgres credential <credential> */
export interface AmbiguousPostgresCredential {
  condition:
    | 'AMBIGUOUS_POSTGRES_CREDENTIAL'
    | 'AMBIGUOUS_POSTGRES_CREDENTIAL.CONNECTION_STRING_CREDENTIAL';
  params: { credential: string };
}

/** `AMBIGUOUS_REFERENCE`: ambiguous reference[, column <column>][: <cause>] */
export interface AmbiguousReference {
  condition: 'AMBIGUOUS_REFERENCE';
  params: { column?: string; cause?: string };
}

/** `AMBIGUOUS_TIME_POINT`: ambiguous time point: ref <ref> */
export interface AmbiguousTimePoint {
  condition: 'AMBIGUOUS_TIME_POINT';
  params: { ref: string };
}

/** `ARROW_BATCH_BUILD_FAILED`: arrow batch build failed: <cause> */
export interface ArrowBatchBuildFailed {
  condition: 'ARROW_BATCH_BUILD_FAILED';
  params: { cause: string };
}

/** `ARROW_CAST_FAILED`: arrow cast failed: field <field>[, value <value>][, type <type>][: <cause>] */
export interface ArrowCastFailed {
  condition:
    | 'ARROW_CAST_FAILED'
    | 'ARROW_CAST_FAILED.PARTITION_VALUE_TYPE'
    | 'ARROW_CAST_FAILED.DEFAULT_TYPE'
    | 'ARROW_CAST_FAILED.UNSUPPORTED_DEFAULT_TYPE'
    | 'ARROW_CAST_FAILED.REQUIRED_MISSING'
    | 'ARROW_CAST_FAILED.OVERFLOW';
  params: { field: string; value?: string; type?: string; cause?: string };
}

/** `ARROW_READ_FAILED`: arrow read failed: <cause> */
export interface ArrowReadFailed {
  condition: 'ARROW_READ_FAILED';
  params: { cause: string };
}

/** `ARROW_WRITE_FAILED`: arrow write failed[, field <field>]: <cause> */
export interface ArrowWriteFailed {
  condition: 'ARROW_WRITE_FAILED';
  params: { field?: string; cause: string };
}

/** `ARROYO_CHANGE_UNKNOWN`: arroyo change <change> unknown[, seq <seq>] */
export interface ArroyoChangeUnknown {
  condition: 'ARROYO_CHANGE_UNKNOWN';
  params: { change: string; seq?: string };
}

/** `ARTIFACT_CHECKSUM_MISMATCH`: artifact <artifact> checksum mismatch: value <value>, expected <expected>[, url <url>] */
export interface ArtifactChecksumMismatch {
  condition: 'ARTIFACT_CHECKSUM_MISMATCH';
  params: { artifact: string; value: string; expected: string; url?: string };
}

/** `ARTIFACT_CLIENT_BUILD_FAILED`: artifact client build failed: <cause> */
export interface ArtifactClientBuildFailed {
  condition: 'ARTIFACT_CLIENT_BUILD_FAILED';
  params: { cause: string };
}

/** `ARTIFACT_DOWNLOAD_FAILED`: artifact <artifact> download failed[, url <url>]: <cause> */
export interface ArtifactDownloadFailed {
  condition: 'ARTIFACT_DOWNLOAD_FAILED';
  params: { artifact: string; url?: string; cause: string };
}

/** `BALLISTA_START_FAILED`: ballista start failed: <cause> */
export interface BallistaStartFailed {
  condition: 'BALLISTA_START_FAILED';
  params: { cause: string };
}

/** `BINARY_NOT_FOUND`: binary <binary> not found[, variable <variable>] */
export interface BinaryNotFound {
  condition: 'BINARY_NOT_FOUND';
  params: { binary: string; variable?: string };
}

/** `BUILD_FEATURE_NOT_ENABLED`: build feature <feature> not enabled[, path <path>][, credential <credential>] */
export type BuildFeatureNotEnabled =
  | { condition: 'BUILD_FEATURE_NOT_ENABLED'; params: { feature: string; path?: string; credential?: string } }
  | { condition: 'BUILD_FEATURE_NOT_ENABLED.HDFS'; params: { feature: string; path?: string; credential?: string } }
  | { condition: 'BUILD_FEATURE_NOT_ENABLED.DISTRIBUTED'; params: { feature: string; path?: string; credential?: string; url?: string } }
  | { condition: 'BUILD_FEATURE_NOT_ENABLED.CLOUD_CREDENTIAL'; params: { feature: string; path?: string; credential?: string } };

/** `CANNOT_CHANGE_COLUMN_TYPE`: cannot change column <column> type: to <to>, engine type <engine_type>[, from <from>] */
export interface CannotChangeColumnType {
  condition: 'CANNOT_CHANGE_COLUMN_TYPE';
  params: { column: string; to: string; engine_type: string; from?: string };
}

/** `CANNOT_COMMIT_TO_REF`: cannot commit to ref <ref> */
export interface CannotCommitToRef {
  condition: 'CANNOT_COMMIT_TO_REF';
  params: { ref: string };
}

/** `CANNOT_DROP_PARTITION_SOURCE_COLUMN`: cannot drop partition source column <column>: partition spec <partition_spec> */
export interface CannotDropPartitionSourceColumn {
  condition: 'CANNOT_DROP_PARTITION_SOURCE_COLUMN';
  params: { column: string; partition_spec: string };
}

/** `CANNOT_DROP_REF`: cannot drop ref <ref> */
export interface CannotDropRef {
  condition: 'CANNOT_DROP_REF';
  params: { ref: string };
}

/** `CANNOT_DROP_SESSION_REF`: cannot drop session ref <ref> */
export interface CannotDropSessionRef {
  condition: 'CANNOT_DROP_SESSION_REF';
  params: { ref: string };
}

/** `CANNOT_MERGE_PARTIAL_COMMIT`: cannot merge partial commit <commit>[, seq <seq>] */
export interface CannotMergePartialCommit {
  condition: 'CANNOT_MERGE_PARTIAL_COMMIT';
  params: { commit: string; seq?: string };
}

/** `CANNOT_MERGE_REF`: cannot merge ref <ref>[, branch <branch>][, parent <parent>][, path <path>] */
export interface CannotMergeRef {
  condition:
    | 'CANNOT_MERGE_REF'
    | 'CANNOT_MERGE_REF.NO_PARENT'
    | 'CANNOT_MERGE_REF.PARENT_NOT_MERGEABLE'
    | 'CANNOT_MERGE_REF.NOT_CHILD_BRANCH';
  params: { ref: string; branch?: string; parent?: string; path?: string };
}

/** `CANNOT_MOVE_TO_POINT_WITH_ENGINES`: cannot move to point with engines: ref <ref> */
export interface CannotMoveToPointWithEngines {
  condition: 'CANNOT_MOVE_TO_POINT_WITH_ENGINES';
  params: { ref: string };
}

/** `CANNOT_REGISTER_REJECTED_FILES`: cannot register rejected files: count <count>, file <file>[, problems <problems>] */
export interface CannotRegisterRejectedFiles {
  condition: 'CANNOT_REGISTER_REJECTED_FILES';
  params: { file: string; count: string; problems?: string };
}

/** `CANNOT_SEND_CREDENTIAL_TO_UNVERIFIED_POSTGRES`: cannot send credential <credential> to unverified postgres */
export interface CannotSendCredentialToUnverifiedPostgres {
  condition: 'CANNOT_SEND_CREDENTIAL_TO_UNVERIFIED_POSTGRES';
  params: { credential: string };
}

/** `CANNOT_SEND_CREDENTIAL_UNENCRYPTED`: cannot send credential unencrypted: engine <engine>[, engine type <engine_type>] */
export interface CannotSendCredentialUnencrypted {
  condition: 'CANNOT_SEND_CREDENTIAL_UNENCRYPTED';
  params: { engine: string; engine_type?: string };
}

/** `CANNOT_SET_COLUMN_NOT_NULL`: cannot set column <column> not null */
export interface CannotSetColumnNotNull {
  condition: 'CANNOT_SET_COLUMN_NOT_NULL';
  params: { column: string };
}

/** `CANNOT_USE_CLOUD_CREDENTIAL_ON_LOCAL_POSTGRES`: cannot use cloud credential on local postgres: credential <credential>, lake <lake> */
export interface CannotUseCloudCredentialOnLocalPostgres {
  condition: 'CANNOT_USE_CLOUD_CREDENTIAL_ON_LOCAL_POSTGRES';
  params: { lake: string; credential: string };
}

/** `CANNOT_WRITE_PIPELINE_SOURCE`: cannot write pipeline source: table <table> */
export interface CannotWritePipelineSource {
  condition: 'CANNOT_WRITE_PIPELINE_SOURCE';
  params: { table: string };
}

/** `CATALOG_ALREADY_EXISTS`: catalog <catalog> already exists[, ref <ref>] */
export interface CatalogAlreadyExists {
  condition: 'CATALOG_ALREADY_EXISTS';
  params: { catalog: string; ref?: string };
}

/** `CATALOG_NOT_EMPTY`: catalog <catalog> not empty */
export interface CatalogNotEmpty {
  condition: 'CATALOG_NOT_EMPTY';
  params: { catalog: string };
}

/** `CATALOG_NOT_FOUND`: catalog <catalog> not found[, ref <ref>] */
export interface CatalogNotFound {
  condition: 'CATALOG_NOT_FOUND';
  params: { catalog: string; ref?: string };
}

/** `CERTIFICATE_COPY_FAILED`: certificate copy failed: path <path>: <cause> */
export interface CertificateCopyFailed {
  condition: 'CERTIFICATE_COPY_FAILED';
  params: { path: string; cause: string };
}

/** `CERTIFICATE_NOT_FOUND`: certificate <certificate> not found[, file <file>][: <cause>] */
export interface CertificateNotFound {
  condition:
    | 'CERTIFICATE_NOT_FOUND'
    | 'CERTIFICATE_NOT_FOUND.SYSTEM_ROOTS'
    | 'CERTIFICATE_NOT_FOUND.ROOT_FILE'
    | 'CERTIFICATE_NOT_FOUND.NO_CERTIFICATE';
  params: { certificate: string; file?: string; cause?: string };
}

/** `CHANGE_FEED_ROWS_NOT_AVAILABLE`: change feed rows not available: row <row> */
export interface ChangeFeedRowsNotAvailable {
  condition: 'CHANGE_FEED_ROWS_NOT_AVAILABLE';
  params: { row: string };
}

/** `CLI_OUTPUT_WRITE_FAILED`: cli output write failed: <cause> */
export interface CliOutputWriteFailed {
  condition: 'CLI_OUTPUT_WRITE_FAILED';
  params: { cause: string };
}

/** `CLOUD_CREDENTIAL_FAILED`: cloud credential failed[, provider <provider>][, part <part>][, host <host>][, url <url>][, path <path>][, value <value>][, status <status>][, variable <variable>][: <cause>] */
export interface CloudCredentialFailed {
  condition:
    | 'CLOUD_CREDENTIAL_FAILED'
    | 'CLOUD_CREDENTIAL_FAILED.LOCATION'
    | 'CLOUD_CREDENTIAL_FAILED.MALFORMED_ANSWER'
    | 'CLOUD_CREDENTIAL_FAILED.NOT_CONFIGURED'
    | 'CLOUD_CREDENTIAL_FAILED.OWN_CREDENTIAL'
    | 'CLOUD_CREDENTIAL_FAILED.SERVICE_ACCOUNT_KEY'
    | 'CLOUD_CREDENTIAL_FAILED.TOKEN_SERVICE_REFUSED'
    | 'CLOUD_CREDENTIAL_FAILED.TOKEN_SERVICE_UNREACHABLE';
  params: { provider?: string; part?: string; host?: string; url?: string; path?: string; value?: string; status?: string; variable?: string; cause?: string };
}

/** `COLUMN_ALREADY_EXISTS`: column <column> already exists: table <table>[, to <to>] */
export interface ColumnAlreadyExists {
  condition: 'COLUMN_ALREADY_EXISTS';
  params: { column: string; table: string; to?: string };
}

/** `COLUMN_NOT_FOUND`: column <column> not found[, table <table>][, usage <usage>][, path <path>] */
export interface ColumnNotFound {
  condition:
    | 'COLUMN_NOT_FOUND'
    | 'COLUMN_NOT_FOUND.FIELD_ID';
  params: { column: string; table?: string; usage?: string; path?: string };
}

/** `COLUMN_TYPE_MISMATCH`: column <column> type mismatch: given type <given_type>, expected type <expected_type>[: <cause>] */
export interface ColumnTypeMismatch {
  condition: 'COLUMN_TYPE_MISMATCH';
  params: { column: string; given_type: string; expected_type: string; cause?: string };
}

/** `COMMIT_TIME_NOT_TRACKED`: commit time not tracked: postgres <postgres>[, seq <seq>] */
export interface CommitTimeNotTracked {
  condition: 'COMMIT_TIME_NOT_TRACKED';
  params: { postgres: string; seq?: string };
}

/** `CONCURRENT_FILE_ADD`: concurrent file <file> add[, path <path>] */
export interface ConcurrentFileAdd {
  condition: 'CONCURRENT_FILE_ADD';
  params: { file: string; path?: string };
}

/** `CONCURRENT_FILE_REMOVE`: concurrent file <file> remove[, table <table>] */
export interface ConcurrentFileRemove {
  condition: 'CONCURRENT_FILE_REMOVE';
  params: { file: string; table?: string };
}

/** `CONCURRENT_RESULT_READ`: concurrent result read[, row <row>] */
export interface ConcurrentResultRead {
  condition: 'CONCURRENT_RESULT_READ';
  params: { row?: string };
}

/** `CONCURRENT_TABLE_DROP`: concurrent table <table> drop[, ref <ref>] */
export interface ConcurrentTableDrop {
  condition: 'CONCURRENT_TABLE_DROP';
  params: { table: string; ref?: string };
}

/** `CURSOR_FILE_READ_FAILED`: cursor file read failed: file <file>: <cause> */
export interface CursorFileReadFailed {
  condition: 'CURSOR_FILE_READ_FAILED';
  params: { file: string; cause: string };
}

/** `CURSOR_FILE_WRITE_FAILED`: cursor file write failed: file <file>: <cause> */
export interface CursorFileWriteFailed {
  condition: 'CURSOR_FILE_WRITE_FAILED';
  params: { file: string; cause: string };
}

/** `DATAFUSION_ERROR`: datafusion error: <cause> */
export interface DatafusionError {
  condition: 'DATAFUSION_ERROR';
  params: { cause: string };
}

/** `DELETION_VECTOR_CONFLICT`: deletion vector conflict: file <file> */
export interface DeletionVectorConflict {
  condition: 'DELETION_VECTOR_CONFLICT';
  params: { file: string };
}

/** `DELETION_VECTOR_CORRUPTED`: deletion vector corrupted */
export interface DeletionVectorCorrupted {
  condition: 'DELETION_VECTOR_CORRUPTED.MALFORMED_CONTENT';
  params: Record<string, never>;
}

/** `DELETION_VECTOR_INTENT_EXPIRED`: deletion vector <deletion_vector> intent expired */
export interface DeletionVectorIntentExpired {
  condition: 'DELETION_VECTOR_INTENT_EXPIRED';
  params: { deletion_vector: string };
}

/** `DEPENDENT_REF_NOT_FOUND`: dependent ref <ref> not found[, table <table>] */
export interface DependentRefNotFound {
  condition: 'DEPENDENT_REF_NOT_FOUND';
  params: { ref: string; table?: string };
}

/** `DUPLICATE_PARTITION_FIELD`: duplicate partition field <partition_field>: field <field>[, column <column>] */
export interface DuplicatePartitionField {
  condition: 'DUPLICATE_PARTITION_FIELD';
  params: { partition_field: string; field: string; column?: string };
}

/** `DUPLICATE_TIME_TRANSFORM`: duplicate time transform: partition field <partition_field>, column <column>[, expected <expected>] */
export interface DuplicateTimeTransform {
  condition: 'DUPLICATE_TIME_TRANSFORM';
  params: { partition_field: string; column: string; expected?: string };
}

/** `EMPTY_MERGE_SELECTION`: empty merge selection */
export interface EmptyMergeSelection {
  condition: 'EMPTY_MERGE_SELECTION';
  params: Record<string, never>;
}

/** `ENGINE_ACCESS_DENIED`: engine <engine> access denied: url <url>[, engine type <engine_type>][, status <status>][: <cause>] */
export interface EngineAccessDenied {
  condition: 'ENGINE_ACCESS_DENIED';
  params: { engine: string; url: string; engine_type?: string; status?: string; cause?: string };
}

/** `ENGINE_ALREADY_EXISTS`: engine <engine> already exists */
export interface EngineAlreadyExists {
  condition: 'ENGINE_ALREADY_EXISTS';
  params: { engine: string };
}

/** `ENGINE_CHECK_FAILED`: engine <engine> check failed[, option <option>][: <cause>] */
export interface EngineCheckFailed {
  condition:
    | 'ENGINE_CHECK_FAILED'
    | 'ENGINE_CHECK_FAILED.LAKE_NOT_CHECKED';
  params: { engine: string; option?: string; cause?: string };
}

/** `ENGINE_CREDENTIAL_NOT_FOUND`: engine <engine> credential not found: variable <variable> */
export interface EngineCredentialNotFound {
  condition: 'ENGINE_CREDENTIAL_NOT_FOUND';
  params: { engine: string; variable: string };
}

/** `ENGINE_LAKE_NOT_CONFIGURED`: engine <engine> lake not configured */
export interface EngineLakeNotConfigured {
  condition: 'ENGINE_LAKE_NOT_CONFIGURED';
  params: { engine: string };
}

/** `ENGINE_NOT_FOUND`: engine <engine> not found[, engines <engines>] */
export interface EngineNotFound {
  condition:
    | 'ENGINE_NOT_FOUND'
    | 'ENGINE_NOT_FOUND.USING';
  params: { engine: string; engines?: string };
}

/** `ENGINE_REF_MISMATCH`: engine ref <ref> mismatch: engine <engine>, value <value>, expected <expected> */
export interface EngineRefMismatch {
  condition: 'ENGINE_REF_MISMATCH';
  params: { ref: string; engine: string; value: string; expected: string };
}

/** `ENGINE_SESSION_EXPIRED`: engine <engine> session expired: url <url>[, engine type <engine_type>] */
export interface EngineSessionExpired {
  condition: 'ENGINE_SESSION_EXPIRED';
  params: { engine: string; url: string; engine_type?: string };
}

/** `ENGINE_STATEMENT_FAILED`: engine statement failed[, engine <engine>][, url <url>][, status <status>][, class <error_class>][, engine sqlstate <engine_sqlstate>]: <cause> */
export interface EngineStatementFailed {
  condition: 'ENGINE_STATEMENT_FAILED';
  params: { engine?: string; url?: string; status?: string; error_class?: string; engine_sqlstate?: string; cause: string };
}

/** `ENGINE_TLS_SETUP_FAILED`: engine tls setup failed[, url <url>]: <cause> */
export interface EngineTlsSetupFailed {
  condition: 'ENGINE_TLS_SETUP_FAILED';
  params: { url?: string; cause: string };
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

/** `EPOCH_FILE_NOT_FOUND`: epoch file not found: path <path> */
export interface EpochFileNotFound {
  condition: 'EPOCH_FILE_NOT_FOUND';
  params: { path: string };
}

/** `FIELD_CONFLICT`: field <field> conflict[, table <table>] */
export interface FieldConflict {
  condition:
    | 'FIELD_CONFLICT'
    | 'FIELD_CONFLICT.NAME_ALREADY_EXISTS'
    | 'FIELD_CONFLICT.NOT_VISIBLE';
  params: { field: string; table?: string };
}

/** `FIELD_PARENT_NOT_FOUND`: field <field> parent not found: table <table>[, type <type>][, known <known>] */
export interface FieldParentNotFound {
  condition: 'FIELD_PARENT_NOT_FOUND';
  params: { field: string; table: string; type?: string; known?: string };
}

/** `FIELD_TYPE_CONFLICT`: field <field> type conflict: type <type>[, from <from>][, to <to>] */
export interface FieldTypeConflict {
  condition: 'FIELD_TYPE_CONFLICT';
  params: { field: string; type: string; from?: string; to?: string };
}

/** `FILE_FORMAT_INVALID`: file format invalid[, path <path>][: <cause>] */
export interface FileFormatInvalid {
  condition: 'FILE_FORMAT_INVALID';
  params: { path?: string; cause?: string };
}

/** `FILTER_VALUE_TYPE_MISMATCH`: filter value type mismatch: value <value>, column <column>, type <type>, expected <expected> */
export interface FilterValueTypeMismatch {
  condition: 'FILTER_VALUE_TYPE_MISMATCH';
  params: { column: string; value: string; type: string; expected: string };
}

/** `FUNCTION_NOT_FOUND`: function not found[, function <function>][: <cause>] */
export interface FunctionNotFound {
  condition: 'FUNCTION_NOT_FOUND';
  params: { function?: string; cause?: string };
}

/** `HISTORY_LIMIT_OUT_OF_RANGE`: history limit out of range: value <value>, max <max> */
export interface HistoryLimitOutOfRange {
  condition: 'HISTORY_LIMIT_OUT_OF_RANGE';
  params: { value: string; max: string };
}

/** `HOME_DIRECTORY_NOT_FOUND`: home directory not found: variable <variable> */
export interface HomeDirectoryNotFound {
  condition:
    | 'HOME_DIRECTORY_NOT_FOUND'
    | 'HOME_DIRECTORY_NOT_FOUND.PIPELINE'
    | 'HOME_DIRECTORY_NOT_FOUND.BINARY';
  params: { variable: string };
}

/** `ICEBERG_ACCESS_DENIED`: iceberg access denied */
export interface IcebergAccessDenied {
  condition:
    | 'ICEBERG_ACCESS_DENIED'
    | 'ICEBERG_ACCESS_DENIED.CREDENTIALS_REFUSED'
    | 'ICEBERG_ACCESS_DENIED.SESSION_REFUSED'
    | 'ICEBERG_ACCESS_DENIED.UNKNOWN_TOKEN';
  params: Record<string, never>;
}

/** `ICEBERG_COMMIT_CONFLICT`: iceberg commit conflict: <reason> */
export interface IcebergCommitConflict {
  condition: 'ICEBERG_COMMIT_CONFLICT';
  params: { reason: string };
}

/** `ICEBERG_REF_READ_ONLY`: iceberg ref <ref> read only */
export interface IcebergRefReadOnly {
  condition: 'ICEBERG_REF_READ_ONLY';
  params: { ref: string };
}

/** `ICEBERG_REQUEST_INVALID`: iceberg request invalid[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>] */
export interface IcebergRequestInvalid {
  condition:
    | 'ICEBERG_REQUEST_INVALID'
    | 'ICEBERG_REQUEST_INVALID.COLUMN_MOVED'
    | 'ICEBERG_REQUEST_INVALID.CREATE_REMOVES_FILES'
    | 'ICEBERG_REQUEST_INVALID.DUPLICATE_COLUMN'
    | 'ICEBERG_REQUEST_INVALID.EVOLUTION_WITH_SNAPSHOT'
    | 'ICEBERG_REQUEST_INVALID.MADE_REQUIRED'
    | 'ICEBERG_REQUEST_INVALID.MALFORMED'
    | 'ICEBERG_REQUEST_INVALID.MANY_REFS'
    | 'ICEBERG_REQUEST_INVALID.MISSING_PART'
    | 'ICEBERG_REQUEST_INVALID.NEW_COLUMN_NOT_LAST'
    | 'ICEBERG_REQUEST_INVALID.NOT_ALONE'
    | 'ICEBERG_REQUEST_INVALID.NOT_FOUND'
    | 'ICEBERG_REQUEST_INVALID.NO_TABLE_CHANGE'
    | 'ICEBERG_REQUEST_INVALID.ONLY_AT_CREATE'
    | 'ICEBERG_REQUEST_INVALID.ONLY_THROUGH_METALAKE'
    | 'ICEBERG_REQUEST_INVALID.PARTITION_OVER_NEW_COLUMN'
    | 'ICEBERG_REQUEST_INVALID.SENT_TWICE'
    | 'ICEBERG_REQUEST_INVALID.SERVER_PROPERTY'
    | 'ICEBERG_REQUEST_INVALID.SET_AND_REMOVED'
    | 'ICEBERG_REQUEST_INVALID.SNAPSHOTS_NOT_CHAINED'
    | 'ICEBERG_REQUEST_INVALID.UNASSERTED_REF'
    | 'ICEBERG_REQUEST_INVALID.UNSUPPORTED'
    | 'ICEBERG_REQUEST_INVALID.WITHOUT_COMPANION'
    | 'ICEBERG_REQUEST_INVALID.WRONG_TARGET';
  params: { action?: string; feature?: string; part?: string; property?: string; column?: string; field?: string; type?: string; value?: string; expected?: string; partition_spec?: string; format_version?: string; path?: string; cause?: string };
}

/** `ICEBERG_ROUTE_NOT_FOUND`: iceberg route not found: path <path> */
export interface IcebergRouteNotFound {
  condition: 'ICEBERG_ROUTE_NOT_FOUND';
  params: { path: string };
}

/** `ICEBERG_SERVER_NOT_STOPPED`: iceberg server <server> not stopped: url <url>[, wait <wait>] */
export interface IcebergServerNotStopped {
  condition: 'ICEBERG_SERVER_NOT_STOPPED';
  params: { server: string; url: string; wait?: string };
}

/** `ICEBERG_SERVER_REF_UPDATE_FAILED`: iceberg server ref update failed: ref <ref>, status <status>, pipeline <pipeline>[, session <session>]: <cause> */
export interface IcebergServerRefUpdateFailed {
  condition:
    | 'ICEBERG_SERVER_REF_UPDATE_FAILED'
    | 'ICEBERG_SERVER_REF_UPDATE_FAILED.NO_RESPONSE';
  params: { ref: string; status: string; pipeline: string; session?: string; cause: string };
}

/** `ICEBERG_SERVER_START_FAILED`: iceberg server start failed[, exit code <exit_code>][, log <log>][, wait <wait>][, files <files>]: <cause> */
export interface IcebergServerStartFailed {
  condition:
    | 'ICEBERG_SERVER_START_FAILED'
    | 'ICEBERG_SERVER_START_FAILED.SPAWN_FAILED'
    | 'ICEBERG_SERVER_START_FAILED.EXITED'
    | 'ICEBERG_SERVER_START_FAILED.TIMEOUT';
  params: { exit_code?: string; log?: string; wait?: string; files?: string; cause: string };
}

/** `IDEMPOTENCY_KEY_TAKEN`: idempotency key <key> taken: table <table> */
export interface IdempotencyKeyTaken {
  condition: 'IDEMPOTENCY_KEY_TAKEN';
  params: { key: string; table: string };
}

/** `IDEMPOTENCY_VERSION_MISMATCH`: idempotency version mismatch: value <value>[, expected <expected>] */
export interface IdempotencyVersionMismatch {
  condition:
    | 'IDEMPOTENCY_VERSION_MISMATCH'
    | 'IDEMPOTENCY_VERSION_MISMATCH.MISSING_VERSION'
    | 'IDEMPOTENCY_VERSION_MISMATCH.UNEXPECTED_VERSION';
  params: { value: string; expected?: string };
}

/** `INGEST_INPUT_READ_FAILED`: ingest input read failed: <cause> */
export interface IngestInputReadFailed {
  condition: 'INGEST_INPUT_READ_FAILED';
  params: { cause: string };
}

/** `INTERNAL_ERROR_CLIENT`: internal error (client) */
export type InternalErrorClient =
  | { condition: 'INTERNAL_ERROR_CLIENT.MISSING_ARTIFACT_CHECKSUM'; params: { artifact: string } }
  | { condition: 'INTERNAL_ERROR_CLIENT.INVALID_ICEBERG_SERVER_URL'; params: { cause?: string } }
  | { condition: 'INTERNAL_ERROR_CLIENT.STATE_FILE_SERIALIZE_FAILED'; params: Record<string, never> }
  | { condition: 'INTERNAL_ERROR_CLIENT.EMPTY_LAUNCH_COMMAND'; params: Record<string, never> }
  | { condition: 'INTERNAL_ERROR_CLIENT.RUNTIME_START_FAILED'; params: { cause: string } }
  | { condition: 'INTERNAL_ERROR_CLIENT.UNEXPECTED_WRITE_RESPONSE'; params: Record<string, never> }
  | { condition: 'INTERNAL_ERROR_CLIENT.JSON_OUTPUT_SERIALIZE_FAILED'; params: { cause: string } }
  | { condition: 'INTERNAL_ERROR_CLIENT.ARROW_STREAM_WRITE_FAILED'; params: { cause: string } };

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

/** `INTERNAL_ERROR_ENGINE`: internal error (engine) */
export type InternalErrorEngine =
  | { condition: 'INTERNAL_ERROR_ENGINE.MALFORMED_RESPONSE'; params: { url?: string; cause?: string } };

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

/** `INTERNAL_ERROR_PIPELINE`: internal error (pipeline) */
export type InternalErrorPipeline =
  | { condition: 'INTERNAL_ERROR_PIPELINE.RECORD_SERIALIZE_FAILED'; params: Record<string, never> }
  | { condition: 'INTERNAL_ERROR_PIPELINE.MALFORMED_RECORD'; params: { part?: string; value?: string; expected?: string; cause?: string } }
  | { condition: 'INTERNAL_ERROR_PIPELINE.CONNECTOR_ROLE_MISMATCH'; params: { table: string } };

/** `INTERNAL_ERROR_PLAN`: internal error (plan) */
export type InternalErrorPlan =
  | { condition: 'INTERNAL_ERROR_PLAN.MALFORMED_GENERATED_NAME'; params: { cause: string } }
  | { condition: 'INTERNAL_ERROR_PLAN.DECODE_FAILED'; params: { kind?: string; found?: string; cause?: string } }
  | { condition: 'INTERNAL_ERROR_PLAN.ENCODE_FAILED'; params: { cause: string } }
  | { condition: 'INTERNAL_ERROR_PLAN.INVALID_NODE_INPUTS'; params: Record<string, never> }
  | { condition: 'INTERNAL_ERROR_PLAN.MERGE_COLUMNS_ENCODE_FAILED'; params: { cause: string } }
  | { condition: 'INTERNAL_ERROR_PLAN.UNEXPECTED_SCAN'; params: Record<string, never> }
  | { condition: 'INTERNAL_ERROR_PLAN.MISSING_FILE_TASK'; params: { path: string } }
  | { condition: 'INTERNAL_ERROR_PLAN.TABLE_COLUMNS_MISMATCH'; params: Record<string, never> }
  | { condition: 'INTERNAL_ERROR_PLAN.MALFORMED_PARTITION_VALUE'; params: { file: string; cause: string } }
  | { condition: 'INTERNAL_ERROR_PLAN.GENERATED_STATEMENT_MISMATCH'; params: Record<string, never> };

/** `INTERNAL_ERROR_READ`: internal error (read) */
export type InternalErrorRead =
  | { condition: 'INTERNAL_ERROR_READ.MISSING_ROW_POSITION_COLUMN'; params: Record<string, never> }
  | { condition: 'INTERNAL_ERROR_READ.MISSING_DELETION_VECTOR_CONTENT'; params: { file: string } }
  | { condition: 'INTERNAL_ERROR_READ.DELETION_VECTOR_SIZE_MISMATCH'; params: { file: string } }
  | { condition: 'INTERNAL_ERROR_READ.MISSING_FILE_CONTENT'; params: { file: string } }
  | { condition: 'INTERNAL_ERROR_READ.MISSING_FILE_TASK'; params: { file: string } };

/** `INTERNAL_ERROR_TASK`: internal error (task) */
export type InternalErrorTask =
  | { condition: 'INTERNAL_ERROR_TASK.ENGINE_OR_PIPELINE'; params: { engine?: string; cause?: string } }
  | { condition: 'INTERNAL_ERROR_TASK.CLIENT'; params: Record<string, never> }
  | { condition: 'INTERNAL_ERROR_TASK.BACKGROUND'; params: Record<string, never> };

/** `INTERNAL_ERROR_WRITE`: internal error (write) */
export type InternalErrorWrite =
  | { condition: 'INTERNAL_ERROR_WRITE.COLUMN_TYPE_MISMATCH'; params: { engine_type: string; column: string } }
  | { condition: 'INTERNAL_ERROR_WRITE.PARTITION_TRANSFORM_TYPE_MISMATCH'; params: { engine_type: string; value: string } }
  | { condition: 'INTERNAL_ERROR_WRITE.MALFORMED_FOOTER'; params: Record<string, never> }
  | { condition: 'INTERNAL_ERROR_WRITE.MALFORMED_REGISTERED_FOOTER'; params: { url: string; cause?: string } }
  | { condition: 'INTERNAL_ERROR_WRITE.INVALID_STATISTICS_VALUE'; params: { value?: string } };

/** `INVALID_ARGUMENT_VALUE`: invalid argument value[, function <function>][, value <value>][: <cause>] */
export interface InvalidArgumentValue {
  condition: 'INVALID_ARGUMENT_VALUE';
  params: { function?: string; value?: string; cause?: string };
}

/** `INVALID_ARROW_MAP_TYPE`: invalid arrow map type <type>: column <column> */
export interface InvalidArrowMapType {
  condition: 'INVALID_ARROW_MAP_TYPE';
  params: { type: string; column: string };
}

/** `INVALID_ARTIFACT_PATH`: invalid artifact path <path>: <cause> */
export interface InvalidArtifactPath {
  condition: 'INVALID_ARTIFACT_PATH';
  params: { path: string; cause: string };
}

/** `INVALID_CATALOG_NAME`: invalid catalog <catalog> name[, namespace <namespace>] */
export interface InvalidCatalogName {
  condition:
    | 'INVALID_CATALOG_NAME'
    | 'INVALID_CATALOG_NAME.IN_SCHEMA_NAME';
  params: { catalog: string; namespace?: string };
}

/** `INVALID_CHANGE_FEED_ARGUMENTS`: invalid change feed arguments: statement <statement>[, function <function>][, argument <argument>][, value <value>][, count <count>][, expected <expected>][: <cause>] */
export interface InvalidChangeFeedArguments {
  condition:
    | 'INVALID_CHANGE_FEED_ARGUMENTS'
    | 'INVALID_CHANGE_FEED_ARGUMENTS.NOT_LITERALS'
    | 'INVALID_CHANGE_FEED_ARGUMENTS.NOT_A_SEQUENCE'
    | 'INVALID_CHANGE_FEED_ARGUMENTS.ARGUMENT_COUNT'
    | 'INVALID_CHANGE_FEED_ARGUMENTS.TABLE_NOT_STRING';
  params: { statement: string; function?: string; argument?: string; value?: string; count?: string; expected?: string; cause?: string };
}

/** `INVALID_CHANGE_FEED_RANGE`: invalid change feed range: table <table>, after <after>, until <until>[, path <path>] */
export interface InvalidChangeFeedRange {
  condition:
    | 'INVALID_CHANGE_FEED_RANGE'
    | 'INVALID_CHANGE_FEED_RANGE.PYTHON';
  params: { table: string; after: string; until: string; path?: string };
}

/** `INVALID_CHANGE_FEED_START`: invalid change feed start: table <table>[, value <value>] */
export interface InvalidChangeFeedStart {
  condition:
    | 'INVALID_CHANGE_FEED_START'
    | 'INVALID_CHANGE_FEED_START.AMBIGUOUS'
    | 'INVALID_CHANGE_FEED_START.UNSUPPORTED_VALUE';
  params: { table: string; value?: string };
}

/** `INVALID_CLAUSE_SYNTAX`: invalid clause syntax: statement <statement>[, clause <clause>][, found <found>][, count <count>][, value <value>][: <cause>] */
export interface InvalidClauseSyntax {
  condition:
    | 'INVALID_CLAUSE_SYNTAX'
    | 'INVALID_CLAUSE_SYNTAX.MISSING_NAME'
    | 'INVALID_CLAUSE_SYNTAX.EXPECTED_INTEGER'
    | 'INVALID_CLAUSE_SYNTAX.EXPECTED_STRING'
    | 'INVALID_CLAUSE_SYNTAX.TRAILING_TEXT';
  params: { statement: string; clause?: string; found?: string; count?: string; value?: string; cause?: string };
}

/** `INVALID_CLI_ARGUMENTS`: invalid cli arguments[, argument <argument>][: <cause>] */
export interface InvalidCliArguments {
  condition: 'INVALID_CLI_ARGUMENTS';
  params: { argument?: string; cause?: string };
}

/** `INVALID_CLUSTER_KEY`: invalid cluster key <cluster_key> */
export interface InvalidClusterKey {
  condition: 'INVALID_CLUSTER_KEY';
  params: { cluster_key: string };
}

/** `INVALID_COLUMN_DEFAULT`: invalid column <column> default[, type <type>] */
export interface InvalidColumnDefault {
  condition:
    | 'INVALID_COLUMN_DEFAULT'
    | 'INVALID_COLUMN_DEFAULT.NOT_CONSTANT'
    | 'INVALID_COLUMN_DEFAULT.UNSUPPORTED_TYPE';
  params: { column: string; type?: string };
}

/** `INVALID_COMMIT_SUMMARY`: invalid commit summary[, commit <commit>] */
export interface InvalidCommitSummary {
  condition: 'INVALID_COMMIT_SUMMARY';
  params: { commit?: string };
}

/** `INVALID_CONFIGURATION`: invalid configuration[, option <option>][, value <value>][: <cause>] */
export interface InvalidConfiguration {
  condition: 'INVALID_CONFIGURATION';
  params: { option?: string; value?: string; cause?: string };
}

/** `INVALID_CONNECTION_STRING`: invalid connection string <connection_string>[, part <part>][, value <value>] */
export interface InvalidConnectionString {
  condition:
    | 'INVALID_CONNECTION_STRING'
    | 'INVALID_CONNECTION_STRING.MISSING_PART'
    | 'INVALID_CONNECTION_STRING.MALFORMED'
    | 'INVALID_CONNECTION_STRING.INVALID_SSLMODE';
  params: { connection_string: string; part?: string; value?: string };
}

/** `INVALID_CONNECTOR_COLUMNS`: invalid connector columns[, column <column>][, table <table>][: <cause>] */
export interface InvalidConnectorColumns {
  condition:
    | 'INVALID_CONNECTOR_COLUMNS'
    | 'INVALID_CONNECTOR_COLUMNS.MISSING_COLUMNS'
    | 'INVALID_CONNECTOR_COLUMNS.UNEXPECTED_FORMAT'
    | 'INVALID_CONNECTOR_COLUMNS.COLUMNS_MISMATCH';
  params: { column?: string; table?: string; cause?: string };
}

/** `INVALID_CONNECTOR_OPTION`: invalid connector option <option>[, value <value>][, expected <expected>][: <cause>] */
export interface InvalidConnectorOption {
  condition:
    | 'INVALID_CONNECTOR_OPTION'
    | 'INVALID_CONNECTOR_OPTION.INVALID_ROLE'
    | 'INVALID_CONNECTOR_OPTION.MALFORMED_TIME'
    | 'INVALID_CONNECTOR_OPTION.INTENT_TTL_OUT_OF_RANGE'
    | 'INVALID_CONNECTOR_OPTION.UNSUPPORTED_VALUE';
  params: { option: string; value?: string; expected?: string; cause?: string };
}

/** `INVALID_CREDENTIAL_METHOD`: invalid credential <credential> method: value <value>[, known <known>] */
export interface InvalidCredentialMethod {
  condition: 'INVALID_CREDENTIAL_METHOD';
  params: { credential: string; value: string; known?: string };
}

/** `INVALID_DELETE_FILTER`: invalid delete filter: statement <statement>[, value <value>][: <cause>] */
export interface InvalidDeleteFilter {
  condition:
    | 'INVALID_DELETE_FILTER'
    | 'INVALID_DELETE_FILTER.MALFORMED'
    | 'INVALID_DELETE_FILTER.NOT_SINGLE_DELETE';
  params: { statement: string; value?: string; cause?: string };
}

/** `INVALID_DURATION`: invalid duration: table <table>[, argument <argument>] */
export interface InvalidDuration {
  condition: 'INVALID_DURATION';
  params: { table: string; argument?: string };
}

/** `INVALID_ENGINE_CATALOG_NAME`: invalid engine catalog <catalog> name */
export interface InvalidEngineCatalogName {
  condition: 'INVALID_ENGINE_CATALOG_NAME';
  params: { catalog: string };
}

/** `INVALID_ENGINE_CREDENTIAL`: invalid engine <engine> credential[, engine type <engine_type>] */
export interface InvalidEngineCredential {
  condition:
    | 'INVALID_ENGINE_CREDENTIAL'
    | 'INVALID_ENGINE_CREDENTIAL.AMBIGUOUS'
    | 'INVALID_ENGINE_CREDENTIAL.MISSING_USER';
  params: { engine: string; engine_type?: string };
}

/** `INVALID_ENGINE_HEADER_VALUE`: invalid engine <engine> header value[, header <header>][, value <value>][, key <key>] */
export interface InvalidEngineHeaderValue {
  condition: 'INVALID_ENGINE_HEADER_VALUE';
  params: { engine: string; header?: string; value?: string; key?: string };
}

/** `INVALID_ENGINE_ICEBERG_SERVER_URL`: invalid engine iceberg server <server> url: url <url>[: <cause>] */
export interface InvalidEngineIcebergServerUrl {
  condition:
    | 'INVALID_ENGINE_ICEBERG_SERVER_URL'
    | 'INVALID_ENGINE_ICEBERG_SERVER_URL.MALFORMED'
    | 'INVALID_ENGINE_ICEBERG_SERVER_URL.UNSUPPORTED_SCHEME';
  params: { server: string; url: string; cause?: string };
}

/** `INVALID_ENGINE_NAME`: invalid engine <engine> name */
export interface InvalidEngineName {
  condition:
    | 'INVALID_ENGINE_NAME'
    | 'INVALID_ENGINE_NAME.RESERVED'
    | 'INVALID_ENGINE_NAME.MALFORMED';
  params: { engine: string };
}

/** `INVALID_ENGINE_OPTION_VALUE`: invalid engine <engine> option value[, field <field>][, value <value>][, variable <variable>] */
export interface InvalidEngineOptionValue {
  condition:
    | 'INVALID_ENGINE_OPTION_VALUE'
    | 'INVALID_ENGINE_OPTION_VALUE.UNSUPPORTED_VALUE'
    | 'INVALID_ENGINE_OPTION_VALUE.INVALID_VARIABLE_NAME';
  params: { engine: string; field?: string; value?: string; variable?: string };
}

/** `INVALID_ENGINE_TYPE`: invalid engine type <engine_type>: known <known> */
export interface InvalidEngineType {
  condition: 'INVALID_ENGINE_TYPE';
  params: { engine_type: string; known: string };
}

/** `INVALID_ENGINE_URL`: invalid engine <engine> url[, engine type <engine_type>][, url <url>][, value <value>][, part <part>][: <cause>] */
export interface InvalidEngineUrl {
  condition:
    | 'INVALID_ENGINE_URL'
    | 'INVALID_ENGINE_URL.MALFORMED'
    | 'INVALID_ENGINE_URL.UNSUPPORTED_SCHEME'
    | 'INVALID_ENGINE_URL.MISSING_HOST'
    | 'INVALID_ENGINE_URL.UNSUPPORTED_PARAMETER';
  params: { engine: string; engine_type?: string; url?: string; value?: string; part?: string; cause?: string };
}

/** `INVALID_ENGINE_VARIABLE`: invalid engine <engine> variable[, variable <variable>][, value <value>][: <cause>] */
export interface InvalidEngineVariable {
  condition: 'INVALID_ENGINE_VARIABLE';
  params: { engine: string; variable?: string; value?: string; cause?: string };
}

/** `INVALID_FIELD_TYPE`: invalid field <field> type: type <type> */
export interface InvalidFieldType {
  condition: 'INVALID_FIELD_TYPE';
  params: { field: string; type: string };
}

/** `INVALID_FUNCTION_ARGUMENTS`: invalid function arguments[, function <function>][: <cause>] */
export interface InvalidFunctionArguments {
  condition: 'INVALID_FUNCTION_ARGUMENTS';
  params: { function?: string; cause?: string };
}

/** `INVALID_ICEBERG_SERVER_URL`: invalid iceberg server <server> url: url <url> */
export interface InvalidIcebergServerUrl {
  condition: 'INVALID_ICEBERG_SERVER_URL';
  params: { server: string; url: string };
}

/** `INVALID_IDEMPOTENCY_VERSION`: invalid idempotency version[, commit <commit>][, value <value>] */
export interface InvalidIdempotencyVersion {
  condition: 'INVALID_IDEMPOTENCY_VERSION';
  params: { commit?: string; value?: string };
}

/** `INVALID_IDEMPOTENCY_VERSION_COLUMN`: invalid idempotency version column <column> */
export interface InvalidIdempotencyVersionColumn {
  condition:
    | 'INVALID_IDEMPOTENCY_VERSION_COLUMN'
    | 'INVALID_IDEMPOTENCY_VERSION_COLUMN.TYPE_MISMATCH'
    | 'INVALID_IDEMPOTENCY_VERSION_COLUMN.NULLS';
  params: { column: string };
}

/** `INVALID_LAKE_FILE`: invalid lake file <lake_file>[, file <file>] */
export interface InvalidLakeFile {
  condition:
    | 'INVALID_LAKE_FILE'
    | 'INVALID_LAKE_FILE.AMBIGUOUS_POSTGRES'
    | 'INVALID_LAKE_FILE.MALFORMED_ENGINES';
  params: { lake_file: string; file?: string };
}

/** `INVALID_LAKE_PATH`: invalid lake path <path>[, catalog <catalog>] */
export interface InvalidLakePath {
  condition: 'INVALID_LAKE_PATH';
  params: { path: string; catalog?: string };
}

/** `INVALID_MAINTENANCE_SCOPE`: invalid maintenance scope[, table <table>] */
export interface InvalidMaintenanceScope {
  condition:
    | 'INVALID_MAINTENANCE_SCOPE'
    | 'INVALID_MAINTENANCE_SCOPE.UNSUPPORTED_TASK'
    | 'INVALID_MAINTENANCE_SCOPE.MISSING_TABLE';
  params: { table?: string };
}

/** `INVALID_MAINTENANCE_TASK`: invalid maintenance task <task>: known <known> */
export interface InvalidMaintenanceTask {
  condition: 'INVALID_MAINTENANCE_TASK';
  params: { task: string; known: string };
}

/** `INVALID_NAMESPACE`: invalid namespace <namespace> */
export interface InvalidNamespace {
  condition:
    | 'INVALID_NAMESPACE'
    | 'INVALID_NAMESPACE.DUPLICATE'
    | 'INVALID_NAMESPACE.EMPTY_PART'
    | 'INVALID_NAMESPACE.UNCLOSED_QUOTE'
    | 'INVALID_NAMESPACE.TEXT_AFTER_QUOTE'
    | 'INVALID_NAMESPACE.QUOTE_IN_LEVEL';
  params: { namespace: string };
}

/** `INVALID_NAME_MAPPING`: invalid name mapping: table <table>: <cause> */
export interface InvalidNameMapping {
  condition: 'INVALID_NAME_MAPPING';
  params: { table: string; cause: string };
}

/** `INVALID_NEW_TABLE_ID`: invalid new table <table> id */
export interface InvalidNewTableId {
  condition: 'INVALID_NEW_TABLE_ID';
  params: { table: string };
}

/** `INVALID_ORC_ARGUMENTS`: invalid orc arguments: statement <statement> */
export interface InvalidOrcArguments {
  condition: 'INVALID_ORC_ARGUMENTS';
  params: { statement: string };
}

/** `INVALID_PARQUET_FILE`: invalid parquet file: path <path>[, size <size>][, footer <footer>][: <cause>] */
export interface InvalidParquetFile {
  condition:
    | 'INVALID_PARQUET_FILE'
    | 'INVALID_PARQUET_FILE.TOO_SMALL'
    | 'INVALID_PARQUET_FILE.NO_FOOTER'
    | 'INVALID_PARQUET_FILE.FOOTER_TOO_LARGE'
    | 'INVALID_PARQUET_FILE.MALFORMED_FOOTER'
    | 'INVALID_PARQUET_FILE.UNSUPPORTED_SCHEMA';
  params: { path: string; size?: string; footer?: string; cause?: string };
}

/** `INVALID_PARTITION_FIELD`: invalid partition field[, partition field <partition_field>][, column <column>][, type <type>][, partition spec <partition_spec>] */
export interface InvalidPartitionField {
  condition:
    | 'INVALID_PARTITION_FIELD'
    | 'INVALID_PARTITION_FIELD.SOURCE_NOT_PRIMITIVE'
    | 'INVALID_PARTITION_FIELD.TRANSFORM_TYPE_MISMATCH';
  params: { partition_field?: string; column?: string; type?: string; partition_spec?: string };
}

/** `INVALID_PARTITION_FIELD_SYNTAX`: invalid partition field syntax[, partition field <partition_field>][, part <part>][, found <found>][, expected <expected>][, function <function>][: <cause>] */
export interface InvalidPartitionFieldSyntax {
  condition:
    | 'INVALID_PARTITION_FIELD_SYNTAX'
    | 'INVALID_PARTITION_FIELD_SYNTAX.EXPECTED_NAME';
  params: { partition_field?: string; part?: string; found?: string; expected?: string; function?: string; cause?: string };
}

/** `INVALID_PARTITION_TRANSFORM`: invalid partition transform: partition field <partition_field>[, value <value>] */
export interface InvalidPartitionTransform {
  condition: 'INVALID_PARTITION_TRANSFORM';
  params: { partition_field: string; value?: string };
}

/** `INVALID_PIPELINE_NAME`: invalid pipeline <pipeline> name */
export interface InvalidPipelineName {
  condition: 'INVALID_PIPELINE_NAME';
  params: { pipeline: string };
}

/** `INVALID_PIPELINE_OPTION`: invalid pipeline <pipeline> option[, option <option>][, value <value>] */
export interface InvalidPipelineOption {
  condition:
    | 'INVALID_PIPELINE_OPTION'
    | 'INVALID_PIPELINE_OPTION.NOT_FOUND'
    | 'INVALID_PIPELINE_OPTION.INVALID_VALUE';
  params: { pipeline: string; option?: string; value?: string };
}

/** `INVALID_QUERY`: invalid query[: <cause>] */
export interface InvalidQuery {
  condition: 'INVALID_QUERY';
  params: { cause?: string };
}

/** `INVALID_REF_NAME`: invalid ref <ref> name */
export interface InvalidRefName {
  condition:
    | 'INVALID_REF_NAME'
    | 'INVALID_REF_NAME.CORE';
  params: { ref: string };
}

/** `INVALID_REF_START`: invalid ref <ref> start[, point <point>][, from <from>] */
export interface InvalidRefStart {
  condition: 'INVALID_REF_START';
  params: { ref: string; point?: string; from?: string };
}

/** `INVALID_REGISTER_FIELD_ID`: invalid register field id: column <column>, value <value>[, expected <expected>][, path <path>] */
export interface InvalidRegisterFieldId {
  condition:
    | 'INVALID_REGISTER_FIELD_ID'
    | 'INVALID_REGISTER_FIELD_ID.COLUMN_CONFLICT'
    | 'INVALID_REGISTER_FIELD_ID.ID_CONFLICT'
    | 'INVALID_REGISTER_FIELD_ID.NAME_MISMATCH';
  params: { column: string; value: string; expected?: string; path?: string };
}

/** `INVALID_REGISTER_PARTITION_FIELD`: invalid register partition field <partition_field>[, column <column>][, type <type>][, value <value>] */
export interface InvalidRegisterPartitionField {
  condition:
    | 'INVALID_REGISTER_PARTITION_FIELD'
    | 'INVALID_REGISTER_PARTITION_FIELD.MALFORMED'
    | 'INVALID_REGISTER_PARTITION_FIELD.DEPTH_MISMATCH'
    | 'INVALID_REGISTER_PARTITION_FIELD.UNSUPPORTED_TYPE';
  params: { partition_field: string; column?: string; type?: string; value?: string };
}

/** `INVALID_REGISTER_SCHEMA_SOURCE`: invalid register schema <schema> source: value <value>[, path <path>][, expected <expected>][: <cause>] */
export interface InvalidRegisterSchemaSource {
  condition:
    | 'INVALID_REGISTER_SCHEMA_SOURCE'
    | 'INVALID_REGISTER_SCHEMA_SOURCE.FILES_AT_ROOT'
    | 'INVALID_REGISTER_SCHEMA_SOURCE.PARTITIONED'
    | 'INVALID_REGISTER_SCHEMA_SOURCE.HIVE_DATABASE';
  params: { schema: string; value: string; path?: string; expected?: string; cause?: string };
}

/** `INVALID_REGISTER_SYNTAX`: invalid register syntax: statement <statement>[, clause <clause>] */
export interface InvalidRegisterSyntax {
  condition:
    | 'INVALID_REGISTER_SYNTAX'
    | 'INVALID_REGISTER_SYNTAX.UNEXPECTED_CLAUSE'
    | 'INVALID_REGISTER_SYNTAX.DUPLICATE_CLAUSE'
    | 'INVALID_REGISTER_SYNTAX.MISSING_FROM';
  params: { statement: string; clause?: string };
}

/** `INVALID_REMOTE_PATH_URL`: invalid remote path <remote_path> url: url <url> */
export interface InvalidRemotePathUrl {
  condition: 'INVALID_REMOTE_PATH_URL';
  params: { remote_path: string; url: string };
}

/** `INVALID_REPLACE_COMMIT`: invalid replace commit[, commit <commit>][, table <table>][, expected <expected>][, value <value>][, problems <problems>] */
export interface InvalidReplaceCommit {
  condition:
    | 'INVALID_REPLACE_COMMIT'
    | 'INVALID_REPLACE_COMMIT.UNEXPECTED_CHANGES'
    | 'INVALID_REPLACE_COMMIT.ROW_COUNT_MISMATCH';
  params: { commit?: string; table?: string; expected?: string; value?: string; problems?: string };
}

/** `INVALID_RETENTION_SCOPE`: invalid retention scope[, retention <retention>] */
export interface InvalidRetentionScope {
  condition:
    | 'INVALID_RETENTION_SCOPE'
    | 'INVALID_RETENTION_SCOPE.MISSING_CRITERION'
    | 'INVALID_RETENTION_SCOPE.MISSING_REF';
  params: { retention?: string };
}

/** `INVALID_SESSION_OPTION_VALUE`: invalid session option <option> value: value <value>[: <cause>] */
export interface InvalidSessionOptionValue {
  condition:
    | 'INVALID_SESSION_OPTION_VALUE'
    | 'INVALID_SESSION_OPTION_VALUE.UNSUPPORTED_VALUE'
    | 'INVALID_SESSION_OPTION_VALUE.VERSION_OUT_OF_RANGE';
  params: { option: string; value: string; cause?: string };
}

/** `INVALID_SORT_ORDER`: invalid sort order <sort_order>[, field <field>] */
export interface InvalidSortOrder {
  condition: 'INVALID_SORT_ORDER';
  params: { sort_order: string; field?: string };
}

/** `INVALID_STATEMENT_PARAMETER`: invalid statement parameter[, value <value>][: <cause>] */
export interface InvalidStatementParameter {
  condition: 'INVALID_STATEMENT_PARAMETER';
  params: { value?: string; cause?: string };
}

/** `INVALID_STATEMENT_SYNTAX`: invalid statement syntax[, statement <statement>][, clause <clause>][, expected <expected>][, kind <kind>][, key <key>][: <cause>] */
export interface InvalidStatementSyntax {
  condition:
    | 'INVALID_STATEMENT_SYNTAX'
    | 'INVALID_STATEMENT_SYNTAX.PIPELINE'
    | 'INVALID_STATEMENT_SYNTAX.PIPELINE_VERB'
    | 'INVALID_STATEMENT_SYNTAX.PIPELINE_OPTIONS'
    | 'INVALID_STATEMENT_SYNTAX.MISSING_OPTION_VALUE';
  params: { statement?: string; clause?: string; expected?: string; kind?: string; key?: string; cause?: string };
}

/** `INVALID_TABLE_PATH`: invalid table path <path> */
export interface InvalidTablePath {
  condition: 'INVALID_TABLE_PATH';
  params: { path: string };
}

/** `INVALID_TYPE_PARAMETER`: invalid type <type> parameter: value <value> */
export interface InvalidTypeParameter {
  condition:
    | 'INVALID_TYPE_PARAMETER'
    | 'INVALID_TYPE_PARAMETER.DECIMAL_PRECISION'
    | 'INVALID_TYPE_PARAMETER.FIXED_LENGTH';
  params: { type: string; value: string };
}

/** `INVALID_UI_TOKEN`: invalid ui token[, count <count>] */
export interface InvalidUiToken {
  condition:
    | 'INVALID_UI_TOKEN'
    | 'INVALID_UI_TOKEN.TOO_SHORT'
    | 'INVALID_UI_TOKEN.INVALID_CHARACTERS';
  params: { count?: string };
}

/** `INVALID_USING_SYNTAX`: invalid using syntax: statement <statement> */
export interface InvalidUsingSyntax {
  condition: 'INVALID_USING_SYNTAX';
  params: { statement: string };
}

/** `INVALID_WAREHOUSE_PATH`: invalid warehouse path <path> */
export interface InvalidWarehousePath {
  condition: 'INVALID_WAREHOUSE_PATH';
  params: { path: string };
}

/** `LAKE_CORRUPTED`: lake corrupted */
export type LakeCorrupted =
  | { condition: 'LAKE_CORRUPTED.REF_PARENT_CYCLE'; params: { seq: string } };

/** `LAKE_FILE_ALREADY_EXISTS`: lake file <lake_file> already exists: file <file> */
export interface LakeFileAlreadyExists {
  condition: 'LAKE_FILE_ALREADY_EXISTS';
  params: { lake_file: string; file: string };
}

/** `LAKE_FILE_NOT_FOUND`: lake file <lake_file> not found */
export interface LakeFileNotFound {
  condition: 'LAKE_FILE_NOT_FOUND';
  params: { lake_file: string };
}

/** `LAKE_FILE_PARSE_FAILED`: lake file parse failed: file <file>: <cause> */
export interface LakeFileParseFailed {
  condition: 'LAKE_FILE_PARSE_FAILED';
  params: { file: string; cause: string };
}

/** `LAKE_FILE_READ_FAILED`: lake file read failed: file <file>: <cause> */
export interface LakeFileReadFailed {
  condition: 'LAKE_FILE_READ_FAILED';
  params: { file: string; cause: string };
}

/** `LAKE_FILE_WRITE_FAILED`: lake file write failed[, file <file>]: <cause> */
export interface LakeFileWriteFailed {
  condition: 'LAKE_FILE_WRITE_FAILED';
  params: { file?: string; cause: string };
}

/** `LAKE_NOT_FOUND`: lake <lake> not found[, path <path>] */
export interface LakeNotFound {
  condition:
    | 'LAKE_NOT_FOUND'
    | 'LAKE_NOT_FOUND.SEARCH'
    | 'LAKE_NOT_FOUND.AT_PATH';
  params: { lake: string; path?: string };
}

/** `LAKE_NOT_OPEN`: lake <lake> not open[, object <object>] */
export interface LakeNotOpen {
  condition: 'LAKE_NOT_OPEN';
  params: { lake: string; object?: string };
}

/** `LAKE_PROCESS_MISMATCH`: lake process mismatch: value <value>, expected <expected>[, object <object>] */
export interface LakeProcessMismatch {
  condition: 'LAKE_PROCESS_MISMATCH';
  params: { value: string; expected: string; object?: string };
}

/** `LOCAL_ENGINE_NOT_FOUND`: local engine <engine> not found */
export interface LocalEngineNotFound {
  condition:
    | 'LOCAL_ENGINE_NOT_FOUND'
    | 'LOCAL_ENGINE_NOT_FOUND.PYTHON_NOT_FOUND'
    | 'LOCAL_ENGINE_NOT_FOUND.PACKAGE_NOT_FOUND';
  params: { engine: string };
}

/** `LOCAL_ENGINE_PROCESS_FAILED`: local engine <engine> process failed: <cause> */
export interface LocalEngineProcessFailed {
  condition: 'LOCAL_ENGINE_PROCESS_FAILED';
  params: { engine: string; cause: string };
}

/** `LOCAL_POSTGRES_NOT_FOUND`: local postgres not found[, lake <lake>] */
export interface LocalPostgresNotFound {
  condition: 'LOCAL_POSTGRES_NOT_FOUND';
  params: { lake?: string };
}

/** `LOCAL_POSTGRES_SETUP_FAILED`: local postgres setup failed[, lake <lake>]: <cause> */
export interface LocalPostgresSetupFailed {
  condition: 'LOCAL_POSTGRES_SETUP_FAILED';
  params: { lake?: string; cause: string };
}

/** `MALFORMED_CONNECTION_STRING_TLS`: malformed connection string tls[, value <value>]: <cause> */
export interface MalformedConnectionStringTls {
  condition:
    | 'MALFORMED_CONNECTION_STRING_TLS'
    | 'MALFORMED_CONNECTION_STRING_TLS.CATALOG';
  params: { value?: string; cause: string };
}

/** `MALFORMED_CURSOR_FILE`: malformed cursor file: path <path>, value <value> */
export interface MalformedCursorFile {
  condition: 'MALFORMED_CURSOR_FILE';
  params: { path: string; value: string };
}

/** `MALFORMED_DURATION`: malformed duration: value <value> */
export interface MalformedDuration {
  condition: 'MALFORMED_DURATION';
  params: { value: string };
}

/** `MALFORMED_PIPELINE_STATEMENT`: malformed pipeline statement: value <value>: <cause> */
export interface MalformedPipelineStatement {
  condition: 'MALFORMED_PIPELINE_STATEMENT';
  params: { value: string; cause: string };
}

/** `MALFORMED_POINT`: malformed point: value <value>[, point <point>][: <cause>] */
export interface MalformedPoint {
  condition:
    | 'MALFORMED_POINT'
    | 'MALFORMED_POINT.REF_POINT'
    | 'MALFORMED_POINT.CHANGE_FEED_START';
  params: { value: string; point?: string; cause?: string };
}

/** `MALFORMED_UI_REQUEST`: malformed ui request: value <value>: <cause> */
export interface MalformedUiRequest {
  condition: 'MALFORMED_UI_REQUEST';
  params: { value: string; cause: string };
}

/** `MERGE_CARDINALITY_VIOLATION`: merge cardinality violation: table <table> */
export interface MergeCardinalityViolation {
  condition: 'MERGE_CARDINALITY_VIOLATION';
  params: { table: string };
}

/** `MERGE_CHECK_REFUSED`: merge check refused: rule <rule>, reason <reason> */
export interface MergeCheckRefused {
  condition: 'MERGE_CHECK_REFUSED';
  params: { rule: string; reason: string };
}

/** `MERGE_DELETION_VECTOR_CONFLICT`: merge deletion vector <deletion_vector> conflict[, scope <scope>] */
export interface MergeDeletionVectorConflict {
  condition:
    | 'MERGE_DELETION_VECTOR_CONFLICT'
    | 'MERGE_DELETION_VECTOR_CONFLICT.MISSING_MERGED_VECTOR'
    | 'MERGE_DELETION_VECTOR_CONFLICT.INCOMPLETE_MERGED_VECTOR'
    | 'MERGE_DELETION_VECTOR_CONFLICT.RETRIES_EXHAUSTED';
  params: { deletion_vector: string; scope?: string };
}

/** `MERGE_FILE_CONFLICT`: merge file <file> conflict[, scope <scope>] */
export interface MergeFileConflict {
  condition:
    | 'MERGE_FILE_CONFLICT'
    | 'MERGE_FILE_CONFLICT.REMOVED_ON_BOTH_SIDES'
    | 'MERGE_FILE_CONFLICT.REMOVED_AND_DELETED';
  params: { file: string; scope?: string };
}

/** `MERGE_NAMESPACE_CONFLICT`: merge namespace conflict: schema <schema>[, scope <scope>] */
export interface MergeNamespaceConflict {
  condition: 'MERGE_NAMESPACE_CONFLICT';
  params: { schema: string; scope?: string };
}

/** `MERGE_NAMESPACE_VIOLATION`: merge namespace violation: schema <schema>[, problems <problems>][, scope <scope>][, seq <seq>][, table <table>] */
export interface MergeNamespaceViolation {
  condition: 'MERGE_NAMESPACE_VIOLATION';
  params: { schema: string; problems?: string; scope?: string; seq?: string; table?: string };
}

/** `MERGE_TABLE_DEFINITION_CONFLICT`: merge table <table> definition conflict[, part <part>][, scope <scope>] */
export interface MergeTableDefinitionConflict {
  condition: 'MERGE_TABLE_DEFINITION_CONFLICT';
  params: { table: string; part?: string; scope?: string };
}

/** `MERGE_TABLE_DROP_CONFLICT`: merge table <table> drop conflict[, path <path>][, parent <parent>] */
export interface MergeTableDropConflict {
  condition: 'MERGE_TABLE_DROP_CONFLICT';
  params: { table: string; path?: string; parent?: string };
}

/** `MERGE_TABLE_NAME_CONFLICT`: merge table <table> name conflict[, scope <scope>] */
export interface MergeTableNameConflict {
  condition: 'MERGE_TABLE_NAME_CONFLICT';
  params: { table: string; scope?: string };
}

/** `MERGE_TABLE_VIOLATION`: merge table <table> violation: problems <problems>[, scope <scope>] */
export interface MergeTableViolation {
  condition: 'MERGE_TABLE_VIOLATION';
  params: { table: string; problems: string; scope?: string };
}

/** `MISSING_COLUMN_DEFAULT`: missing column default: table <table>[, column <column>][, type <type>] */
export interface MissingColumnDefault {
  condition: 'MISSING_COLUMN_DEFAULT';
  params: { column?: string; table: string; type?: string };
}

/** `MISSING_CSV_HEADER`: missing csv header: table <table> */
export interface MissingCsvHeader {
  condition: 'MISSING_CSV_HEADER';
  params: { table: string };
}

/** `MISSING_ENGINE_VARIABLE`: missing engine <engine> variable[, variable <variable>][, usage <usage>] */
export interface MissingEngineVariable {
  condition: 'MISSING_ENGINE_VARIABLE';
  params: { engine: string; variable?: string; usage?: string };
}

/** `MISSING_ICEBERG_SERVER_STOP_CREDENTIAL`: missing iceberg server <server> stop credential[, variable <variable>] */
export interface MissingIcebergServerStopCredential {
  condition: 'MISSING_ICEBERG_SERVER_STOP_CREDENTIAL';
  params: { server: string; variable?: string };
}

/** `MISSING_PIPELINE_STATEMENT`: missing pipeline <pipeline> statement */
export interface MissingPipelineStatement {
  condition: 'MISSING_PIPELINE_STATEMENT';
  params: { pipeline: string };
}

/** `MISSING_REGISTER_SOURCE`: missing register source: table <table>, ref <ref> */
export interface MissingRegisterSource {
  condition:
    | 'MISSING_REGISTER_SOURCE'
    | 'MISSING_REGISTER_SOURCE.TABLE_NOT_FOUND'
    | 'MISSING_REGISTER_SOURCE.NO_SOURCE';
  params: { table: string; ref: string };
}

/** `MISSING_REGISTER_TABLE`: missing register table[, ref <ref>] */
export interface MissingRegisterTable {
  condition: 'MISSING_REGISTER_TABLE';
  params: { ref?: string };
}

/** `MISSING_RETENTION_CRITERION`: missing retention criterion: ref <ref> */
export interface MissingRetentionCriterion {
  condition: 'MISSING_RETENTION_CRITERION';
  params: { ref: string };
}

/** `MISSING_ROW_KEY`: missing row key: table <table> */
export interface MissingRowKey {
  condition: 'MISSING_ROW_KEY';
  params: { table: string };
}

/** `MISSING_ROW_POSITION_COLUMNS`: missing row position columns: table <table>[, column <column>] */
export interface MissingRowPositionColumns {
  condition: 'MISSING_ROW_POSITION_COLUMNS';
  params: { table: string; column?: string };
}

/** `MISSING_STATEMENT`: missing statement */
export interface MissingStatement {
  condition:
    | 'MISSING_STATEMENT'
    | 'MISSING_STATEMENT.EMPTY_TEXT'
    | 'MISSING_STATEMENT.NO_SOURCE';
  params: Record<string, never>;
}

/** `MISSING_TABLE_LIST`: missing table list: ref <ref> */
export interface MissingTableList {
  condition: 'MISSING_TABLE_LIST';
  params: { ref: string };
}

/** `MISSING_TABLE_LOCATION`: missing table location: ref <ref>[, table <table>] */
export interface MissingTableLocation {
  condition: 'MISSING_TABLE_LOCATION';
  params: { ref: string; table?: string };
}

/** `MISSING_VIEWFS_FALLBACK`: missing viewfs fallback: path <path>, value <value>, storage <storage> */
export interface MissingViewfsFallback {
  condition: 'MISSING_VIEWFS_FALLBACK';
  params: { storage: string; path: string; value: string };
}

/** `MISSING_WAREHOUSE`: missing warehouse[, lake <lake>] */
export interface MissingWarehouse {
  condition: 'MISSING_WAREHOUSE';
  params: { lake?: string };
}

/** `NAMESPACE_NOT_EMPTY`: namespace not empty: schema <schema> */
export interface NamespaceNotEmpty {
  condition: 'NAMESPACE_NOT_EMPTY';
  params: { schema: string };
}

/** `NAMESPACE_STATE_MISMATCH`: namespace <namespace> state mismatch: value <value>, expected <expected>[, table <table>] */
export interface NamespaceStateMismatch {
  condition:
    | 'NAMESPACE_STATE_MISMATCH'
    | 'NAMESPACE_STATE_MISMATCH.ALREADY_EXISTS'
    | 'NAMESPACE_STATE_MISMATCH.NOT_FOUND'
    | 'NAMESPACE_STATE_MISMATCH.DROPPED';
  params: { namespace: string; value: string; expected: string; table?: string };
}

/** `NAME_MAPPING_NOT_FOUND`: name mapping not found: table <table>, ref <ref> */
export interface NameMappingNotFound {
  condition: 'NAME_MAPPING_NOT_FOUND';
  params: { table: string; ref: string };
}

/** `NOTEBOOK_START_FAILED`: notebook start failed[, exit code <exit_code>][, wait <wait>][, path <path>][: <cause>] */
export interface NotebookStartFailed {
  condition:
    | 'NOTEBOOK_START_FAILED'
    | 'NOTEBOOK_START_FAILED.PYTHON_NOT_FOUND'
    | 'NOTEBOOK_START_FAILED.SPAWN_FAILED'
    | 'NOTEBOOK_START_FAILED.UI_ENDING'
    | 'NOTEBOOK_START_FAILED.EXITED'
    | 'NOTEBOOK_START_FAILED.TIMEOUT';
  params: { exit_code?: string; wait?: string; path?: string; cause?: string };
}

/** `NOTEBOOK_UNAVAILABLE`: notebook unavailable[: <cause>] */
export interface NotebookUnavailable {
  condition:
    | 'NOTEBOOK_UNAVAILABLE'
    | 'NOTEBOOK_UNAVAILABLE.NOT_RUNNING'
    | 'NOTEBOOK_UNAVAILABLE.CONNECTION_FAILED'
    | 'NOTEBOOK_UNAVAILABLE.NO_RESPONSE';
  params: { cause?: string };
}

/** `NOT_NULL_VIOLATION`: not null violation: column <column> */
export interface NotNullViolation {
  condition: 'NOT_NULL_VIOLATION';
  params: { column: string };
}

/** `NUMERIC_OVERFLOW`: numeric overflow[, value <value>][, type <type>][: <cause>] */
export interface NumericOverflow {
  condition: 'NUMERIC_OVERFLOW';
  params: { value?: string; type?: string; cause?: string };
}

/** `PARENT_REF_NOT_FOUND`: parent ref <ref> not found: parent <parent> */
export interface ParentRefNotFound {
  condition: 'PARENT_REF_NOT_FOUND';
  params: { ref: string; parent: string };
}

/** `PARQUET_READ_FAILED`: parquet read failed: value <value>: <cause> */
export interface ParquetReadFailed {
  condition: 'PARQUET_READ_FAILED';
  params: { value: string; cause: string };
}

/** `PARQUET_WRITE_FAILED`: parquet write failed[, value <value>]: <cause> */
export interface ParquetWriteFailed {
  condition: 'PARQUET_WRITE_FAILED';
  params: { value?: string; cause: string };
}

/** `PARTITION_FIELD_ALREADY_EXISTS`: partition field <partition_field> already exists: table <table> */
export interface PartitionFieldAlreadyExists {
  condition:
    | 'PARTITION_FIELD_ALREADY_EXISTS'
    | 'PARTITION_FIELD_ALREADY_EXISTS.PARTITION_FIELD'
    | 'PARTITION_FIELD_ALREADY_EXISTS.COLUMN_NAME';
  params: { partition_field: string; table: string };
}

/** `PARTITION_FIELD_NOT_FOUND`: partition field <partition_field> not found: table <table>[, column <column>][, field <field>][: <cause>] */
export interface PartitionFieldNotFound {
  condition: 'PARTITION_FIELD_NOT_FOUND';
  params: { partition_field: string; table: string; column?: string; field?: string; cause?: string };
}

/** `PERMISSION_DENIED`: permission denied[: <cause>] */
export interface PermissionDenied {
  condition: 'PERMISSION_DENIED';
  params: { cause?: string };
}

/** `PIPELINE_ALREADY_EXISTS`: pipeline <pipeline> already exists */
export interface PipelineAlreadyExists {
  condition: 'PIPELINE_ALREADY_EXISTS';
  params: { pipeline: string };
}

/** `PIPELINE_ENGINE_FAILED`: pipeline engine failed[, part <part>][, column <column>][, type <type>][: <cause>] */
export interface PipelineEngineFailed {
  condition:
    | 'PIPELINE_ENGINE_FAILED'
    | 'PIPELINE_ENGINE_FAILED.CONTROLLER_GONE'
    | 'PIPELINE_ENGINE_FAILED.MISSING_COLUMN'
    | 'PIPELINE_ENGINE_FAILED.NO_START_TIME'
    | 'PIPELINE_ENGINE_FAILED.UNEXPECTED_SCHEMA';
  params: { part?: string; column?: string; type?: string; cause?: string };
}

/** `PIPELINE_HOST_MISMATCH`: pipeline <pipeline> host mismatch: host <host>, expected <expected> */
export interface PipelineHostMismatch {
  condition: 'PIPELINE_HOST_MISMATCH';
  params: { pipeline: string; host: string; expected: string };
}

/** `PIPELINE_LOCK_NOT_AVAILABLE`: pipeline <pipeline> lock not available[, host <host>][: <cause>] */
export interface PipelineLockNotAvailable {
  condition: 'PIPELINE_LOCK_NOT_AVAILABLE';
  params: { pipeline: string; host?: string; cause?: string };
}

/** `PIPELINE_NOT_FOUND`: pipeline <pipeline> not found */
export interface PipelineNotFound {
  condition: 'PIPELINE_NOT_FOUND';
  params: { pipeline: string };
}

/** `PIPELINE_RECORD_WRITE_FAILED`: pipeline <pipeline> record write failed: <cause> */
export interface PipelineRecordWriteFailed {
  condition: 'PIPELINE_RECORD_WRITE_FAILED';
  params: { pipeline: string; cause: string };
}

/** `PIPELINE_RUNNER_COMMAND_FAILED`: pipeline runner command failed[, action <action>]: <cause> */
export interface PipelineRunnerCommandFailed {
  condition: 'PIPELINE_RUNNER_COMMAND_FAILED';
  params: { action?: string; cause: string };
}

/** `PIPELINE_RUNNER_NOT_FOUND`: pipeline <pipeline> runner not found[, variable <variable>] */
export interface PipelineRunnerNotFound {
  condition: 'PIPELINE_RUNNER_NOT_FOUND';
  params: { pipeline: string; variable?: string };
}

/** `PIPELINE_RUNNER_START_FAILED`: pipeline runner start failed[, binary <binary>]: <cause> */
export type PipelineRunnerStartFailed =
  | { condition: 'PIPELINE_RUNNER_START_FAILED'; params: { binary?: string; cause: string } }
  | { condition: 'PIPELINE_RUNNER_START_FAILED.PROCESS'; params: { binary?: string; cause: string } }
  | { condition: 'PIPELINE_RUNNER_START_FAILED.CONTAINER'; params: { binary?: string; cause: string; operation?: string } }
  | { condition: 'PIPELINE_RUNNER_START_FAILED.CONTAINER_COMMAND'; params: { binary?: string; cause: string } }
  | { condition: 'PIPELINE_RUNNER_START_FAILED.CONTAINER_EXITED'; params: { binary?: string; cause: string } };

/** `PIPELINE_RUNNER_STOP_FAILED`: pipeline runner stop failed: <cause> */
export interface PipelineRunnerStopFailed {
  condition: 'PIPELINE_RUNNER_STOP_FAILED';
  params: { cause: string };
}

/** `PIPELINE_TARGET_NOT_EMPTY`: pipeline target not empty: table <table>, path <path> */
export interface PipelineTargetNotEmpty {
  condition: 'PIPELINE_TARGET_NOT_EMPTY';
  params: { table: string; path: string };
}

/** `PLAN_VERSION_MISMATCH`: plan version mismatch: value <value>, expected <expected> */
export interface PlanVersionMismatch {
  condition: 'PLAN_VERSION_MISMATCH';
  params: { value: string; expected: string };
}

/** `POINT_EXPIRED`: point expired: ref <ref>[, point <point>][, table <table>][, position <position>][, expected <expected>][, after <after>][, until <until>][, seq <seq>] */
export interface PointExpired {
  condition:
    | 'POINT_EXPIRED'
    | 'POINT_EXPIRED.TIME_TRAVEL'
    | 'POINT_EXPIRED.CURSOR'
    | 'POINT_EXPIRED.CHANGE_FEED_RANGE';
  params: { ref: string; point?: string; table?: string; position?: string; expected?: string; after?: string; until?: string; seq?: string };
}

/** `POSTGRES_BINARY_RUN_FAILED`: postgres binary run failed[, exit code <exit_code>][, wait <wait>][: <cause>] */
export interface PostgresBinaryRunFailed {
  condition:
    | 'POSTGRES_BINARY_RUN_FAILED'
    | 'POSTGRES_BINARY_RUN_FAILED.TIMEOUT'
    | 'POSTGRES_BINARY_RUN_FAILED.EXITED'
    | 'POSTGRES_BINARY_RUN_FAILED.MALFORMED_PID_FILE';
  params: { exit_code?: string; wait?: string; cause?: string };
}

/** `POSTGRES_BINARY_VERSION_MISMATCH`: postgres binary version mismatch: path <path>, found <found>, expected <expected> */
export interface PostgresBinaryVersionMismatch {
  condition:
    | 'POSTGRES_BINARY_VERSION_MISMATCH'
    | 'POSTGRES_BINARY_VERSION_MISMATCH.OTHER_MAJOR'
    | 'POSTGRES_BINARY_VERSION_MISMATCH.UNREADABLE';
  params: { path: string; found: string; expected: string };
}

/** `POSTGRES_CONNECTION_LOST`: postgres connection lost: <cause> */
export interface PostgresConnectionLost {
  condition: 'POSTGRES_CONNECTION_LOST';
  params: { cause: string };
}

/** `POSTGRES_CONNECTION_STRING_PARSE_FAILED`: postgres connection string parse failed: <cause> */
export interface PostgresConnectionStringParseFailed {
  condition: 'POSTGRES_CONNECTION_STRING_PARSE_FAILED';
  params: { cause: string };
}

/** `POSTGRES_CONNECT_FAILED`: postgres connect failed: <cause> */
export interface PostgresConnectFailed {
  condition: 'POSTGRES_CONNECT_FAILED';
  params: { cause: string };
}

/** `POSTGRES_ERROR`: postgres error <postgres_sqlstate>[, rule <rule>]: <cause> */
export interface PostgresError {
  condition: 'POSTGRES_ERROR';
  params: { postgres_sqlstate: string; rule?: string; cause: string };
}

/** `POSTGRES_POOL_TIMEOUT`: postgres <postgres> pool timeout: max <max>, wait <wait> */
export interface PostgresPoolTimeout {
  condition: 'POSTGRES_POOL_TIMEOUT';
  params: { postgres: string; max: string; wait: string };
}

/** `POSTGRES_SERIALIZATION_FAILED`: postgres serialization failed <postgres_sqlstate>[, rule <rule>]: <cause> */
export interface PostgresSerializationFailed {
  condition: 'POSTGRES_SERIALIZATION_FAILED';
  params: { postgres_sqlstate: string; rule?: string; cause: string };
}

/** `POSTGRES_TLS_SETUP_FAILED`: postgres tls setup failed: <cause> */
export interface PostgresTlsSetupFailed {
  condition: 'POSTGRES_TLS_SETUP_FAILED';
  params: { cause: string };
}

/** `PREPARED_STATEMENT_NOT_FOUND`: prepared statement not found[, value <value>][: <cause>] */
export interface PreparedStatementNotFound {
  condition: 'PREPARED_STATEMENT_NOT_FOUND';
  params: { value?: string; cause?: string };
}

/** `PROTOCOL_VERSION_MISMATCH`: protocol version mismatch: action <action>, value <value>[, protocol version <protocol_version>] */
export interface ProtocolVersionMismatch {
  condition: 'PROTOCOL_VERSION_MISMATCH';
  params: { action: string; value: string; protocol_version?: string };
}

/** `PYTHON_EXCEPTION_BUILD_FAILED`: python exception build failed: <cause> */
export interface PythonExceptionBuildFailed {
  condition: 'PYTHON_EXCEPTION_BUILD_FAILED';
  params: { cause: string };
}

/** `PYTHON_LIBRARY_NOT_INSTALLED`: python library <library> not installed[, operation <operation>][, extra <extra>][, expected <expected>][, value <value>] */
export interface PythonLibraryNotInstalled {
  condition:
    | 'PYTHON_LIBRARY_NOT_INSTALLED'
    | 'PYTHON_LIBRARY_NOT_INSTALLED.MISSING'
    | 'PYTHON_LIBRARY_NOT_INSTALLED.TOO_OLD';
  params: { library: string; operation?: string; extra?: string; expected?: string; value?: string };
}

/** `REF_ALREADY_EXISTS`: ref already exists[, ref <ref>][, kind <kind>][: <cause>] */
export interface RefAlreadyExists {
  condition:
    | 'REF_ALREADY_EXISTS'
    | 'REF_ALREADY_EXISTS.DELETED';
  params: { ref?: string; kind?: string; cause?: string };
}

/** `REF_DROP_NOT_CONFIRMED`: ref <ref> drop not confirmed[, kind <kind>] */
export interface RefDropNotConfirmed {
  condition:
    | 'REF_DROP_NOT_CONFIRMED'
    | 'REF_DROP_NOT_CONFIRMED.SQL'
    | 'REF_DROP_NOT_CONFIRMED.CLI';
  params: { ref: string; kind?: string };
}

/** `REF_NOT_FOUND`: ref <ref> not found[, kind <kind>][, from <from>] */
export interface RefNotFound {
  condition:
    | 'REF_NOT_FOUND'
    | 'REF_NOT_FOUND.ICEBERG_SERVER'
    | 'REF_NOT_FOUND.SESSION';
  params: { ref: string; kind?: string; from?: string };
}

/** `REF_READ_ONLY`: ref <ref> read only[, kind <kind>] */
export interface RefReadOnly {
  condition:
    | 'REF_READ_ONLY'
    | 'REF_READ_ONLY.TAG'
    | 'REF_READ_ONLY.PAST_POINT';
  params: { ref: string; kind?: string };
}

/** `REF_START_NOT_RETAINED`: ref <ref> start not retained: point <point>, parent <parent> */
export interface RefStartNotRetained {
  condition: 'REF_START_NOT_RETAINED';
  params: { ref: string; point: string; parent: string };
}

/** `REGISTER_FILES_NOT_FOUND`: register files not found: path <path> */
export interface RegisterFilesNotFound {
  condition: 'REGISTER_FILES_NOT_FOUND';
  params: { path: string };
}

/** `REGISTER_PARTITION_CONFLICT`: register partition conflict: table <table>, expected <expected>, value <value>, partition field <partition_field> */
export interface RegisterPartitionConflict {
  condition: 'REGISTER_PARTITION_CONFLICT';
  params: { partition_field: string; table: string; expected: string; value: string };
}

/** `REMOTE_PATH_ALREADY_EXISTS`: remote path <remote_path> already exists[, url <url>] */
export interface RemotePathAlreadyExists {
  condition: 'REMOTE_PATH_ALREADY_EXISTS';
  params: { remote_path: string; url?: string };
}

/** `REMOTE_PATH_CREDENTIAL_UNRESOLVED`: remote path credential <credential> unresolved: url <url>[: <cause>] */
export interface RemotePathCredentialUnresolved {
  condition:
    | 'REMOTE_PATH_CREDENTIAL_UNRESOLVED'
    | 'REMOTE_PATH_CREDENTIAL_UNRESOLVED.NOT_FOUND'
    | 'REMOTE_PATH_CREDENTIAL_UNRESOLVED.FAILED';
  params: { credential: string; url: string; cause?: string };
}

/** `REMOTE_PATH_IN_USE`: remote path <remote_path> in use: url <url>[, path <path>] */
export interface RemotePathInUse {
  condition: 'REMOTE_PATH_IN_USE';
  params: { remote_path: string; url: string; path?: string };
}

/** `REMOTE_PATH_NOT_FOUND`: remote path <remote_path> not found */
export interface RemotePathNotFound {
  condition: 'REMOTE_PATH_NOT_FOUND';
  params: { remote_path: string };
}

/** `REMOTE_PATH_OVERLAP`: remote path <remote_path> overlap: url <url>, prefix <prefix> */
export interface RemotePathOverlap {
  condition:
    | 'REMOTE_PATH_OVERLAP'
    | 'REMOTE_PATH_OVERLAP.REMOTE_PATH'
    | 'REMOTE_PATH_OVERLAP.WAREHOUSE'
    | 'REMOTE_PATH_OVERLAP.TABLE_LOCATION';
  params: { remote_path: string; url: string; prefix: string };
}

/** `REMOTE_PATH_READ_ONLY`: remote path read only: url <url> */
export interface RemotePathReadOnly {
  condition: 'REMOTE_PATH_READ_ONLY';
  params: { url: string };
}

/** `RESOURCES_EXHAUSTED`: resources exhausted[: <cause>] */
export interface ResourcesExhausted {
  condition: 'RESOURCES_EXHAUSTED';
  params: { cause?: string };
}

/** `RETENTION_OUT_OF_RANGE`: retention out of range: value <value>, expected <expected>, count <count>[, kind <kind>] */
export interface RetentionOutOfRange {
  condition: 'RETENTION_OUT_OF_RANGE';
  params: { value: string; expected: string; count: string; kind?: string };
}

/** `ROW_KEY_VIOLATION`: row <row> key violation[, key <key>][, ref <ref>] */
export interface RowKeyViolation {
  condition:
    | 'ROW_KEY_VIOLATION'
    | 'ROW_KEY_VIOLATION.NULLS'
    | 'ROW_KEY_VIOLATION.DUPLICATES';
  params: { row: string; key?: string; ref?: string };
}

/** `ROW_POSITION_OUT_OF_RANGE`: row position out of range: max <max>, row position <row_position>[, file <file>][, path <path>] */
export interface RowPositionOutOfRange {
  condition:
    | 'ROW_POSITION_OUT_OF_RANGE'
    | 'ROW_POSITION_OUT_OF_RANGE.NEGATIVE';
  params: { file?: string; max: string; row_position: string; path?: string };
}

/** `SCHEMA_NOT_FOUND`: schema <schema> not found[, ref <ref>] */
export interface SchemaNotFound {
  condition: 'SCHEMA_NOT_FOUND';
  params: { schema: string; ref?: string };
}

/** `SCHEMA_TABLES_NOT_REGISTERED`: schema <schema> tables not registered: count <count>, tables <tables>[, total <total>] */
export interface SchemaTablesNotRegistered {
  condition: 'SCHEMA_TABLES_NOT_REGISTERED';
  params: { schema: string; count: string; tables: string; total?: string };
}

/** `SEQUENCE_OUT_OF_RANGE`: sequence out of range: table <table>, seq <seq>, stable <stable>, value <value> */
export interface SequenceOutOfRange {
  condition: 'SEQUENCE_OUT_OF_RANGE';
  params: { table: string; seq: string; stable: string; value: string };
}

/** `SESSION_OPTION_NOT_FOUND`: session option <option> not found */
export interface SessionOptionNotFound {
  condition: 'SESSION_OPTION_NOT_FOUND';
  params: { option: string };
}

/** `SESSION_POINT_READ_ONLY`: session <session> point read only: operation <operation>, ref <ref> */
export interface SessionPointReadOnly {
  condition: 'SESSION_POINT_READ_ONLY';
  params: { session: string; operation: string; ref: string };
}

/** `STALE_COMMIT_FILE`: stale commit file[, value <value>][, expected <expected>][, path <path>][, expires at <expires_at>] */
export interface StaleCommitFile {
  condition:
    | 'STALE_COMMIT_FILE'
    | 'STALE_COMMIT_FILE.INTENT_EXPIRED'
    | 'STALE_COMMIT_FILE.QUEUED_FOR_DELETION';
  params: { path?: string; value?: string; expected?: string; expires_at?: string };
}

/** `STALE_IDEMPOTENCY_VERSION`: stale idempotency version: value <value>, highest <highest>[, column <column>] */
export interface StaleIdempotencyVersion {
  condition: 'STALE_IDEMPOTENCY_VERSION';
  params: { value: string; highest: string; column?: string };
}

/** `STATEMENT_FILE_READ_FAILED`: statement file read failed: file <file>: <cause> */
export interface StatementFileReadFailed {
  condition: 'STATEMENT_FILE_READ_FAILED';
  params: { file: string; cause: string };
}

/** `STORAGE_LISTING_FILE_NOT_FOUND`: storage listing file not found: path <path>, prefixes <prefixes> */
export interface StorageListingFileNotFound {
  condition: 'STORAGE_LISTING_FILE_NOT_FOUND';
  params: { path: string; prefixes: string };
}

/** `STORAGE_LIST_FAILED`: storage list failed: <cause> */
export interface StorageListFailed {
  condition: 'STORAGE_LIST_FAILED';
  params: { cause: string };
}

/** `STORAGE_OBJECT_NOT_FOUND`: storage object not found: path <path> */
export interface StorageObjectNotFound {
  condition: 'STORAGE_OBJECT_NOT_FOUND';
  params: { path: string };
}

/** `STORAGE_PATH_PARSE_FAILED`: storage path parse failed: url <url>: <cause> */
export interface StoragePathParseFailed {
  condition: 'STORAGE_PATH_PARSE_FAILED';
  params: { url: string; cause: string };
}

/** `STORAGE_READ_FAILED`: storage read failed[, path <path>]: <cause> */
export interface StorageReadFailed {
  condition: 'STORAGE_READ_FAILED';
  params: { path?: string; cause: string };
}

/** `STORAGE_WRITE_FAILED`: storage write failed[, path <path>]: <cause> */
export interface StorageWriteFailed {
  condition: 'STORAGE_WRITE_FAILED';
  params: { path?: string; cause: string };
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

/** `TABLE_SNAPSHOT_NOT_FOUND`: table <table> snapshot not found: ref <ref>[, point <point>][, seq <seq>][, time <time>] */
export interface TableSnapshotNotFound {
  condition:
    | 'TABLE_SNAPSHOT_NOT_FOUND'
    | 'TABLE_SNAPSHOT_NOT_FOUND.NO_SNAPSHOT'
    | 'TABLE_SNAPSHOT_NOT_FOUND.BEFORE_CREATION';
  params: { table: string; ref: string; point?: string; seq?: string; time?: string };
}

/** `TIMESTAMP_OUT_OF_RANGE`: timestamp out of range: seq <seq> */
export interface TimestampOutOfRange {
  condition: 'TIMESTAMP_OUT_OF_RANGE';
  params: { seq: string };
}

/** `TIME_NOT_STABLE`: time <time> not stable[, ref <ref>] */
export interface TimeNotStable {
  condition: 'TIME_NOT_STABLE';
  params: { time: string; ref?: string };
}

/** `UI_ACCESS_DENIED`: ui <ui> access denied[, host <host>] */
export interface UiAccessDenied {
  condition:
    | 'UI_ACCESS_DENIED'
    | 'UI_ACCESS_DENIED.UNEXPECTED_HOST'
    | 'UI_ACCESS_DENIED.MISSING_CREDENTIAL'
    | 'UI_ACCESS_DENIED.ORIGIN';
  params: { ui: string; host?: string };
}

/** `UI_CREDENTIAL_READ_FAILED`: ui credential read failed: <cause> */
export interface UiCredentialReadFailed {
  condition: 'UI_CREDENTIAL_READ_FAILED';
  params: { cause: string };
}

/** `UI_LAKE_NOT_CONFIGURED`: ui lake <lake> not configured */
export interface UiLakeNotConfigured {
  condition: 'UI_LAKE_NOT_CONFIGURED';
  params: { lake: string };
}

/** `UI_PORT_IN_USE`: ui <ui> port in use: port <port> */
export interface UiPortInUse {
  condition: 'UI_PORT_IN_USE';
  params: { ui: string; port: string };
}

/** `UI_QUERY_PARSE_FAILED`: ui query parse failed: <cause> */
export interface UiQueryParseFailed {
  condition: 'UI_QUERY_PARSE_FAILED';
  params: { cause: string };
}

/** `UI_ROUTE_NOT_FOUND`: ui route not found: path <path> */
export interface UiRouteNotFound {
  condition: 'UI_ROUTE_NOT_FOUND';
  params: { path: string };
}

/** `UI_START_FAILED`: ui start failed: <cause> */
export interface UiStartFailed {
  condition: 'UI_START_FAILED';
  params: { cause: string };
}

/** `UNEXPECTED_CONNECTION_STRING_CREDENTIAL`: unexpected connection string credential: value <value> */
export interface UnexpectedConnectionStringCredential {
  condition: 'UNEXPECTED_CONNECTION_STRING_CREDENTIAL';
  params: { value: string };
}

/** `UNEXPECTED_ENGINE_OPTION`: unexpected engine option: value <value>[, engine type <engine_type>][, field <field>] */
export interface UnexpectedEngineOption {
  condition: 'UNEXPECTED_ENGINE_OPTION';
  params: { value: string; engine_type?: string; field?: string };
}

/** `UNEXPECTED_ENGINE_URL_PART`: unexpected engine url part: value <value>[, engine type <engine_type>] */
export interface UnexpectedEngineUrlPart {
  condition: 'UNEXPECTED_ENGINE_URL_PART';
  params: { value: string; engine_type?: string };
}

/** `UNKNOWN_CONDITION`: unknown condition <condition_name>[: <cause>] */
export interface UnknownCondition {
  condition: 'UNKNOWN_CONDITION';
  params: { condition_name: string; cause?: string };
}

/** `UNSUPPORTED_ARROW_TYPE`: unsupported arrow type <type>[, column <column>][, value <value>][: <cause>] */
export interface UnsupportedArrowType {
  condition: 'UNSUPPORTED_ARROW_TYPE';
  params: { type: string; column?: string; value?: string; cause?: string };
}

/** `UNSUPPORTED_CHANGE_FEED_COLUMN_CHANGE`: unsupported change feed column change: table <table>[, seq <seq>][, path <path>][, position <position>][, problems <problems>] */
export interface UnsupportedChangeFeedColumnChange {
  condition:
    | 'UNSUPPORTED_CHANGE_FEED_COLUMN_CHANGE'
    | 'UNSUPPORTED_CHANGE_FEED_COLUMN_CHANGE.CSV_OUTPUT'
    | 'UNSUPPORTED_CHANGE_FEED_COLUMN_CHANGE.NOT_ADDITIVE';
  params: { table: string; seq?: string; path?: string; position?: string; problems?: string };
}

/** `UNSUPPORTED_CHANGE_FEED_ON_CHILD_BRANCH`: unsupported change feed on child branch: ref <ref> */
export interface UnsupportedChangeFeedOnChildBranch {
  condition: 'UNSUPPORTED_CHANGE_FEED_ON_CHILD_BRANCH';
  params: { ref: string };
}

/** `UNSUPPORTED_CREATE_CATALOG`: unsupported create catalog <catalog> */
export interface UnsupportedCreateCatalog {
  condition: 'UNSUPPORTED_CREATE_CATALOG';
  params: { catalog: string };
}

/** `UNSUPPORTED_DISTRIBUTED_ROW_POSITIONS`: unsupported distributed row positions[, statement <statement>] */
export interface UnsupportedDistributedRowPositions {
  condition: 'UNSUPPORTED_DISTRIBUTED_ROW_POSITIONS';
  params: { statement?: string };
}

/** `UNSUPPORTED_ENGINE_POINT`: unsupported engine point: engine <engine>, ref <ref> */
export interface UnsupportedEnginePoint {
  condition: 'UNSUPPORTED_ENGINE_POINT';
  params: { ref: string; engine: string };
}

/** `UNSUPPORTED_ENGINE_STORAGE`: unsupported engine <engine> storage: warehouse <warehouse> */
export interface UnsupportedEngineStorage {
  condition: 'UNSUPPORTED_ENGINE_STORAGE';
  params: { engine: string; warehouse: string };
}

/** `UNSUPPORTED_FORK`: unsupported fork[, lake <lake>] */
export interface UnsupportedFork {
  condition: 'UNSUPPORTED_FORK';
  params: { lake?: string };
}

/** `UNSUPPORTED_FORMAT_VERSION`: unsupported format version: catalog <catalog>[, format version <format_version>][, known <known>][, value <value>] */
export interface UnsupportedFormatVersion {
  condition: 'UNSUPPORTED_FORMAT_VERSION';
  params: { catalog: string; format_version?: string; known?: string; value?: string };
}

/** `UNSUPPORTED_INSERT_REPLACE`: unsupported insert replace: operation <operation>, table <table> */
export interface UnsupportedInsertReplace {
  condition: 'UNSUPPORTED_INSERT_REPLACE';
  params: { table: string; operation: string };
}

/** `UNSUPPORTED_MULTIPLE_STATEMENTS`: unsupported multiple statements: count <count> */
export interface UnsupportedMultipleStatements {
  condition: 'UNSUPPORTED_MULTIPLE_STATEMENTS';
  params: { count: string };
}

/** `UNSUPPORTED_ORC_LAYOUT`: unsupported orc layout: path <path> */
export interface UnsupportedOrcLayout {
  condition:
    | 'UNSUPPORTED_ORC_LAYOUT'
    | 'UNSUPPORTED_ORC_LAYOUT.HIVE_ACID'
    | 'UNSUPPORTED_ORC_LAYOUT.SUBDIRECTORIES';
  params: { path: string };
}

/** `UNSUPPORTED_PARTITIONED_WRITE_ON_CREATE`: unsupported partitioned write on create: table <table> */
export interface UnsupportedPartitionedWriteOnCreate {
  condition: 'UNSUPPORTED_PARTITIONED_WRITE_ON_CREATE';
  params: { table: string };
}

/** `UNSUPPORTED_PARTITION_SOURCE_TYPE`: unsupported partition source type: partition field <partition_field>, column <column>, type <type> */
export interface UnsupportedPartitionSourceType {
  condition: 'UNSUPPORTED_PARTITION_SOURCE_TYPE';
  params: { partition_field: string; column: string; type: string };
}

/** `UNSUPPORTED_PIPELINE_COLUMN_TYPE`: unsupported pipeline column <column> type: path <path>[, table <table>]: <cause> */
export interface UnsupportedPipelineColumnType {
  condition: 'UNSUPPORTED_PIPELINE_COLUMN_TYPE';
  params: { column: string; path: string; table?: string; cause: string };
}

/** `UNSUPPORTED_PIPELINE_ON_LOCAL_POSTGRES`: unsupported pipeline <pipeline> on local postgres[, variable <variable>] */
export interface UnsupportedPipelineOnLocalPostgres {
  condition: 'UNSUPPORTED_PIPELINE_ON_LOCAL_POSTGRES';
  params: { pipeline: string; variable?: string };
}

/** `UNSUPPORTED_PIPELINE_PARALLELISM_CHANGE`: unsupported pipeline parallelism change: table <table>, value <value>, expected <expected> */
export interface UnsupportedPipelineParallelismChange {
  condition: 'UNSUPPORTED_PIPELINE_PARALLELISM_CHANGE';
  params: { table: string; value: string; expected: string };
}

/** `UNSUPPORTED_PIPELINE_RUNNER_PLATFORM`: unsupported pipeline <pipeline> runner platform[, variable <variable>] */
export interface UnsupportedPipelineRunnerPlatform {
  condition: 'UNSUPPORTED_PIPELINE_RUNNER_PLATFORM';
  params: { pipeline: string; variable?: string };
}

/** `UNSUPPORTED_PIPELINE_STATEMENT`: unsupported pipeline statement <statement>[: <cause>] */
export interface UnsupportedPipelineStatement {
  condition:
    | 'UNSUPPORTED_PIPELINE_STATEMENT'
    | 'UNSUPPORTED_PIPELINE_STATEMENT.NOT_INSERT'
    | 'UNSUPPORTED_PIPELINE_STATEMENT.TABLE_DECLARATION'
    | 'UNSUPPORTED_PIPELINE_STATEMENT.MISSING_TARGET_TABLE';
  params: { statement: string; cause?: string };
}

/** `UNSUPPORTED_PROJECTED_PARTITION_TYPE`: unsupported projected partition type: partition field <partition_field>, value <value>[, type <type>] */
export interface UnsupportedProjectedPartitionType {
  condition: 'UNSUPPORTED_PROJECTED_PARTITION_TYPE';
  params: { partition_field: string; value: string; type?: string };
}

/** `UNSUPPORTED_REGISTER_PARTITION`: unsupported register partition: table <table>, field <field>, partition field <partition_field> */
export interface UnsupportedRegisterPartition {
  condition: 'UNSUPPORTED_REGISTER_PARTITION';
  params: { partition_field: string; table: string; field: string };
}

/** `UNSUPPORTED_SQL_FEATURE`: unsupported sql feature[, feature <feature>][: <cause>] */
export interface UnsupportedSqlFeature {
  condition: 'UNSUPPORTED_SQL_FEATURE';
  params: { feature?: string; cause?: string };
}

/** `UNSUPPORTED_STREAMING_SELECT`: unsupported streaming select: url <url>, statement <statement> */
export interface UnsupportedStreamingSelect {
  condition: 'UNSUPPORTED_STREAMING_SELECT';
  params: { statement: string; url: string };
}

/** `UNSUPPORTED_TABLE_CLAUSE`: unsupported table <table> clause[, clause <clause>] */
export interface UnsupportedTableClause {
  condition: 'UNSUPPORTED_TABLE_CLAUSE';
  params: { table: string; clause?: string };
}

/** `UNSUPPORTED_TYPE`: unsupported type <type>: value <value> */
export interface UnsupportedType {
  condition: 'UNSUPPORTED_TYPE';
  params: { type: string; value: string };
}

/** `UNSUPPORTED_WAREHOUSE_SCHEME`: unsupported warehouse <warehouse> scheme: value <value> */
export interface UnsupportedWarehouseScheme {
  condition: 'UNSUPPORTED_WAREHOUSE_SCHEME';
  params: { warehouse: string; value: string };
}

/** `UNSUPPORTED_WRITER_VERSION`: unsupported writer version: catalog <catalog>[, writer version <writer_version>][, value <value>] */
export interface UnsupportedWriterVersion {
  condition: 'UNSUPPORTED_WRITER_VERSION';
  params: { catalog: string; writer_version?: string; value?: string };
}

/** `URL_PARSE_FAILED`: url parse failed[, path <path>][, url <url>][, warehouse <warehouse>]: <cause> */
export interface UrlParseFailed {
  condition: 'URL_PARSE_FAILED';
  params: { path?: string; url?: string; warehouse?: string; cause: string };
}

/** `WAREHOUSE_NOT_CONFIGURED`: warehouse not configured: catalog <catalog> */
export interface WarehouseNotConfigured {
  condition:
    | 'WAREHOUSE_NOT_CONFIGURED'
    | 'WAREHOUSE_NOT_CONFIGURED.DISTRIBUTED_ENGINE';
  params: { catalog: string };
}

/** `WAREHOUSE_PATH_MISMATCH`: warehouse path mismatch: value <value>, expected <expected>[, url <url>][, warehouse <warehouse>] */
export interface WarehousePathMismatch {
  condition: 'WAREHOUSE_PATH_MISMATCH';
  params: { value: string; expected: string; url?: string; warehouse?: string };
}

/** `WAREHOUSE_PROBE_FAILED`: warehouse <warehouse> probe failed: <cause> */
export interface WarehouseProbeFailed {
  condition: 'WAREHOUSE_PROBE_FAILED';
  params: { warehouse: string; cause: string };
}

/** `WRITER_COLUMNS_MISMATCH`: writer columns mismatch: value <value>, expected <expected> */
export interface WriterColumnsMismatch {
  condition: 'WRITER_COLUMNS_MISMATCH';
  params: { value: string; expected: string };
}

/** `WRITER_COLUMN_NOT_FOUND`: writer column <column> not found: table <table> */
export interface WriterColumnNotFound {
  condition: 'WRITER_COLUMN_NOT_FOUND';
  params: { column: string; table: string };
}

/** `WRITER_INPUT_READ_FAILED`: writer input read failed: count <count>: <cause> */
export interface WriterInputReadFailed {
  condition: 'WRITER_INPUT_READ_FAILED';
  params: { count: string; cause: string };
}

/** `WRITER_NOT_OPEN`: writer not open: table <table> */
export interface WriterNotOpen {
  condition: 'WRITER_NOT_OPEN';
  params: { table: string };
}

/** `WRITE_COLUMNS_MISMATCH`: write columns mismatch: value <value>, expected <expected>[, table <table>] */
export interface WriteColumnsMismatch {
  condition: 'WRITE_COLUMNS_MISMATCH';
  params: { value: string; expected: string; table?: string };
}

/** Any condition of the catalog, discriminated by `condition`. */
export type Condition =
  | AmbiguousChangeFeedStart
  | AmbiguousPostgresCredential
  | AmbiguousReference
  | AmbiguousTimePoint
  | ArrowBatchBuildFailed
  | ArrowCastFailed
  | ArrowReadFailed
  | ArrowWriteFailed
  | ArroyoChangeUnknown
  | ArtifactChecksumMismatch
  | ArtifactClientBuildFailed
  | ArtifactDownloadFailed
  | BallistaStartFailed
  | BinaryNotFound
  | BuildFeatureNotEnabled
  | CannotChangeColumnType
  | CannotCommitToRef
  | CannotDropPartitionSourceColumn
  | CannotDropRef
  | CannotDropSessionRef
  | CannotMergePartialCommit
  | CannotMergeRef
  | CannotMoveToPointWithEngines
  | CannotRegisterRejectedFiles
  | CannotSendCredentialToUnverifiedPostgres
  | CannotSendCredentialUnencrypted
  | CannotSetColumnNotNull
  | CannotUseCloudCredentialOnLocalPostgres
  | CannotWritePipelineSource
  | CatalogAlreadyExists
  | CatalogNotEmpty
  | CatalogNotFound
  | CertificateCopyFailed
  | CertificateNotFound
  | ChangeFeedRowsNotAvailable
  | CliOutputWriteFailed
  | CloudCredentialFailed
  | ColumnAlreadyExists
  | ColumnNotFound
  | ColumnTypeMismatch
  | CommitTimeNotTracked
  | ConcurrentFileAdd
  | ConcurrentFileRemove
  | ConcurrentResultRead
  | ConcurrentTableDrop
  | CursorFileReadFailed
  | CursorFileWriteFailed
  | DatafusionError
  | DeletionVectorConflict
  | DeletionVectorCorrupted
  | DeletionVectorIntentExpired
  | DependentRefNotFound
  | DuplicatePartitionField
  | DuplicateTimeTransform
  | EmptyMergeSelection
  | EngineAccessDenied
  | EngineAlreadyExists
  | EngineCheckFailed
  | EngineCredentialNotFound
  | EngineLakeNotConfigured
  | EngineNotFound
  | EngineRefMismatch
  | EngineSessionExpired
  | EngineStatementFailed
  | EngineTlsSetupFailed
  | EngineUnavailable
  | EpochFileNotFound
  | FieldConflict
  | FieldParentNotFound
  | FieldTypeConflict
  | FileFormatInvalid
  | FilterValueTypeMismatch
  | FunctionNotFound
  | HistoryLimitOutOfRange
  | HomeDirectoryNotFound
  | IcebergAccessDenied
  | IcebergCommitConflict
  | IcebergRefReadOnly
  | IcebergRequestInvalid
  | IcebergRouteNotFound
  | IcebergServerNotStopped
  | IcebergServerRefUpdateFailed
  | IcebergServerStartFailed
  | IdempotencyKeyTaken
  | IdempotencyVersionMismatch
  | IngestInputReadFailed
  | InternalErrorClient
  | InternalErrorCommit
  | InternalErrorEngine
  | InternalErrorIcebergServer
  | InternalErrorLake
  | InternalErrorPipeline
  | InternalErrorPlan
  | InternalErrorRead
  | InternalErrorTask
  | InternalErrorWrite
  | InvalidArgumentValue
  | InvalidArrowMapType
  | InvalidArtifactPath
  | InvalidCatalogName
  | InvalidChangeFeedArguments
  | InvalidChangeFeedRange
  | InvalidChangeFeedStart
  | InvalidClauseSyntax
  | InvalidCliArguments
  | InvalidClusterKey
  | InvalidColumnDefault
  | InvalidCommitSummary
  | InvalidConfiguration
  | InvalidConnectionString
  | InvalidConnectorColumns
  | InvalidConnectorOption
  | InvalidCredentialMethod
  | InvalidDeleteFilter
  | InvalidDuration
  | InvalidEngineCatalogName
  | InvalidEngineCredential
  | InvalidEngineHeaderValue
  | InvalidEngineIcebergServerUrl
  | InvalidEngineName
  | InvalidEngineOptionValue
  | InvalidEngineType
  | InvalidEngineUrl
  | InvalidEngineVariable
  | InvalidFieldType
  | InvalidFunctionArguments
  | InvalidIcebergServerUrl
  | InvalidIdempotencyVersion
  | InvalidIdempotencyVersionColumn
  | InvalidLakeFile
  | InvalidLakePath
  | InvalidMaintenanceScope
  | InvalidMaintenanceTask
  | InvalidNamespace
  | InvalidNameMapping
  | InvalidNewTableId
  | InvalidOrcArguments
  | InvalidParquetFile
  | InvalidPartitionField
  | InvalidPartitionFieldSyntax
  | InvalidPartitionTransform
  | InvalidPipelineName
  | InvalidPipelineOption
  | InvalidQuery
  | InvalidRefName
  | InvalidRefStart
  | InvalidRegisterFieldId
  | InvalidRegisterPartitionField
  | InvalidRegisterSchemaSource
  | InvalidRegisterSyntax
  | InvalidRemotePathUrl
  | InvalidReplaceCommit
  | InvalidRetentionScope
  | InvalidSessionOptionValue
  | InvalidSortOrder
  | InvalidStatementParameter
  | InvalidStatementSyntax
  | InvalidTablePath
  | InvalidTypeParameter
  | InvalidUiToken
  | InvalidUsingSyntax
  | InvalidWarehousePath
  | LakeCorrupted
  | LakeFileAlreadyExists
  | LakeFileNotFound
  | LakeFileParseFailed
  | LakeFileReadFailed
  | LakeFileWriteFailed
  | LakeNotFound
  | LakeNotOpen
  | LakeProcessMismatch
  | LocalEngineNotFound
  | LocalEngineProcessFailed
  | LocalPostgresNotFound
  | LocalPostgresSetupFailed
  | MalformedConnectionStringTls
  | MalformedCursorFile
  | MalformedDuration
  | MalformedPipelineStatement
  | MalformedPoint
  | MalformedUiRequest
  | MergeCardinalityViolation
  | MergeCheckRefused
  | MergeDeletionVectorConflict
  | MergeFileConflict
  | MergeNamespaceConflict
  | MergeNamespaceViolation
  | MergeTableDefinitionConflict
  | MergeTableDropConflict
  | MergeTableNameConflict
  | MergeTableViolation
  | MissingColumnDefault
  | MissingCsvHeader
  | MissingEngineVariable
  | MissingIcebergServerStopCredential
  | MissingPipelineStatement
  | MissingRegisterSource
  | MissingRegisterTable
  | MissingRetentionCriterion
  | MissingRowKey
  | MissingRowPositionColumns
  | MissingStatement
  | MissingTableList
  | MissingTableLocation
  | MissingViewfsFallback
  | MissingWarehouse
  | NamespaceNotEmpty
  | NamespaceStateMismatch
  | NameMappingNotFound
  | NotebookStartFailed
  | NotebookUnavailable
  | NotNullViolation
  | NumericOverflow
  | ParentRefNotFound
  | ParquetReadFailed
  | ParquetWriteFailed
  | PartitionFieldAlreadyExists
  | PartitionFieldNotFound
  | PermissionDenied
  | PipelineAlreadyExists
  | PipelineEngineFailed
  | PipelineHostMismatch
  | PipelineLockNotAvailable
  | PipelineNotFound
  | PipelineRecordWriteFailed
  | PipelineRunnerCommandFailed
  | PipelineRunnerNotFound
  | PipelineRunnerStartFailed
  | PipelineRunnerStopFailed
  | PipelineTargetNotEmpty
  | PlanVersionMismatch
  | PointExpired
  | PostgresBinaryRunFailed
  | PostgresBinaryVersionMismatch
  | PostgresConnectionLost
  | PostgresConnectionStringParseFailed
  | PostgresConnectFailed
  | PostgresError
  | PostgresPoolTimeout
  | PostgresSerializationFailed
  | PostgresTlsSetupFailed
  | PreparedStatementNotFound
  | ProtocolVersionMismatch
  | PythonExceptionBuildFailed
  | PythonLibraryNotInstalled
  | RefAlreadyExists
  | RefDropNotConfirmed
  | RefNotFound
  | RefReadOnly
  | RefStartNotRetained
  | RegisterFilesNotFound
  | RegisterPartitionConflict
  | RemotePathAlreadyExists
  | RemotePathCredentialUnresolved
  | RemotePathInUse
  | RemotePathNotFound
  | RemotePathOverlap
  | RemotePathReadOnly
  | ResourcesExhausted
  | RetentionOutOfRange
  | RowKeyViolation
  | RowPositionOutOfRange
  | SchemaNotFound
  | SchemaTablesNotRegistered
  | SequenceOutOfRange
  | SessionOptionNotFound
  | SessionPointReadOnly
  | StaleCommitFile
  | StaleIdempotencyVersion
  | StatementFileReadFailed
  | StorageListingFileNotFound
  | StorageListFailed
  | StorageObjectNotFound
  | StoragePathParseFailed
  | StorageReadFailed
  | StorageWriteFailed
  | TableAlreadyExists
  | TableNotFound
  | TableSnapshotConflict
  | TableSnapshotNotFound
  | TimestampOutOfRange
  | TimeNotStable
  | UiAccessDenied
  | UiCredentialReadFailed
  | UiLakeNotConfigured
  | UiPortInUse
  | UiQueryParseFailed
  | UiRouteNotFound
  | UiStartFailed
  | UnexpectedConnectionStringCredential
  | UnexpectedEngineOption
  | UnexpectedEngineUrlPart
  | UnknownCondition
  | UnsupportedArrowType
  | UnsupportedChangeFeedColumnChange
  | UnsupportedChangeFeedOnChildBranch
  | UnsupportedCreateCatalog
  | UnsupportedDistributedRowPositions
  | UnsupportedEnginePoint
  | UnsupportedEngineStorage
  | UnsupportedFork
  | UnsupportedFormatVersion
  | UnsupportedInsertReplace
  | UnsupportedMultipleStatements
  | UnsupportedOrcLayout
  | UnsupportedPartitionedWriteOnCreate
  | UnsupportedPartitionSourceType
  | UnsupportedPipelineColumnType
  | UnsupportedPipelineOnLocalPostgres
  | UnsupportedPipelineParallelismChange
  | UnsupportedPipelineRunnerPlatform
  | UnsupportedPipelineStatement
  | UnsupportedProjectedPartitionType
  | UnsupportedRegisterPartition
  | UnsupportedSqlFeature
  | UnsupportedStreamingSelect
  | UnsupportedTableClause
  | UnsupportedType
  | UnsupportedWarehouseScheme
  | UnsupportedWriterVersion
  | UrlParseFailed
  | WarehouseNotConfigured
  | WarehousePathMismatch
  | WarehouseProbeFailed
  | WriterColumnsMismatch
  | WriterColumnNotFound
  | WriterInputReadFailed
  | WriterNotOpen
  | WriteColumnsMismatch;

/** The name of every condition (without its reason), to check a problem at run time. */
export const CONDITIONS: ReadonlySet<string> = new Set([
  'AMBIGUOUS_CHANGE_FEED_START',
  'AMBIGUOUS_POSTGRES_CREDENTIAL',
  'AMBIGUOUS_REFERENCE',
  'AMBIGUOUS_TIME_POINT',
  'ARROW_BATCH_BUILD_FAILED',
  'ARROW_CAST_FAILED',
  'ARROW_READ_FAILED',
  'ARROW_WRITE_FAILED',
  'ARROYO_CHANGE_UNKNOWN',
  'ARTIFACT_CHECKSUM_MISMATCH',
  'ARTIFACT_CLIENT_BUILD_FAILED',
  'ARTIFACT_DOWNLOAD_FAILED',
  'BALLISTA_START_FAILED',
  'BINARY_NOT_FOUND',
  'BUILD_FEATURE_NOT_ENABLED',
  'CANNOT_CHANGE_COLUMN_TYPE',
  'CANNOT_COMMIT_TO_REF',
  'CANNOT_DROP_PARTITION_SOURCE_COLUMN',
  'CANNOT_DROP_REF',
  'CANNOT_DROP_SESSION_REF',
  'CANNOT_MERGE_PARTIAL_COMMIT',
  'CANNOT_MERGE_REF',
  'CANNOT_MOVE_TO_POINT_WITH_ENGINES',
  'CANNOT_REGISTER_REJECTED_FILES',
  'CANNOT_SEND_CREDENTIAL_TO_UNVERIFIED_POSTGRES',
  'CANNOT_SEND_CREDENTIAL_UNENCRYPTED',
  'CANNOT_SET_COLUMN_NOT_NULL',
  'CANNOT_USE_CLOUD_CREDENTIAL_ON_LOCAL_POSTGRES',
  'CANNOT_WRITE_PIPELINE_SOURCE',
  'CATALOG_ALREADY_EXISTS',
  'CATALOG_NOT_EMPTY',
  'CATALOG_NOT_FOUND',
  'CERTIFICATE_COPY_FAILED',
  'CERTIFICATE_NOT_FOUND',
  'CHANGE_FEED_ROWS_NOT_AVAILABLE',
  'CLI_OUTPUT_WRITE_FAILED',
  'CLOUD_CREDENTIAL_FAILED',
  'COLUMN_ALREADY_EXISTS',
  'COLUMN_NOT_FOUND',
  'COLUMN_TYPE_MISMATCH',
  'COMMIT_TIME_NOT_TRACKED',
  'CONCURRENT_FILE_ADD',
  'CONCURRENT_FILE_REMOVE',
  'CONCURRENT_RESULT_READ',
  'CONCURRENT_TABLE_DROP',
  'CURSOR_FILE_READ_FAILED',
  'CURSOR_FILE_WRITE_FAILED',
  'DATAFUSION_ERROR',
  'DELETION_VECTOR_CONFLICT',
  'DELETION_VECTOR_CORRUPTED',
  'DELETION_VECTOR_INTENT_EXPIRED',
  'DEPENDENT_REF_NOT_FOUND',
  'DUPLICATE_PARTITION_FIELD',
  'DUPLICATE_TIME_TRANSFORM',
  'EMPTY_MERGE_SELECTION',
  'ENGINE_ACCESS_DENIED',
  'ENGINE_ALREADY_EXISTS',
  'ENGINE_CHECK_FAILED',
  'ENGINE_CREDENTIAL_NOT_FOUND',
  'ENGINE_LAKE_NOT_CONFIGURED',
  'ENGINE_NOT_FOUND',
  'ENGINE_REF_MISMATCH',
  'ENGINE_SESSION_EXPIRED',
  'ENGINE_STATEMENT_FAILED',
  'ENGINE_TLS_SETUP_FAILED',
  'ENGINE_UNAVAILABLE',
  'EPOCH_FILE_NOT_FOUND',
  'FIELD_CONFLICT',
  'FIELD_PARENT_NOT_FOUND',
  'FIELD_TYPE_CONFLICT',
  'FILE_FORMAT_INVALID',
  'FILTER_VALUE_TYPE_MISMATCH',
  'FUNCTION_NOT_FOUND',
  'HISTORY_LIMIT_OUT_OF_RANGE',
  'HOME_DIRECTORY_NOT_FOUND',
  'ICEBERG_ACCESS_DENIED',
  'ICEBERG_COMMIT_CONFLICT',
  'ICEBERG_REF_READ_ONLY',
  'ICEBERG_REQUEST_INVALID',
  'ICEBERG_ROUTE_NOT_FOUND',
  'ICEBERG_SERVER_NOT_STOPPED',
  'ICEBERG_SERVER_REF_UPDATE_FAILED',
  'ICEBERG_SERVER_START_FAILED',
  'IDEMPOTENCY_KEY_TAKEN',
  'IDEMPOTENCY_VERSION_MISMATCH',
  'INGEST_INPUT_READ_FAILED',
  'INTERNAL_ERROR_CLIENT',
  'INTERNAL_ERROR_COMMIT',
  'INTERNAL_ERROR_ENGINE',
  'INTERNAL_ERROR_ICEBERG_SERVER',
  'INTERNAL_ERROR_LAKE',
  'INTERNAL_ERROR_PIPELINE',
  'INTERNAL_ERROR_PLAN',
  'INTERNAL_ERROR_READ',
  'INTERNAL_ERROR_TASK',
  'INTERNAL_ERROR_WRITE',
  'INVALID_ARGUMENT_VALUE',
  'INVALID_ARROW_MAP_TYPE',
  'INVALID_ARTIFACT_PATH',
  'INVALID_CATALOG_NAME',
  'INVALID_CHANGE_FEED_ARGUMENTS',
  'INVALID_CHANGE_FEED_RANGE',
  'INVALID_CHANGE_FEED_START',
  'INVALID_CLAUSE_SYNTAX',
  'INVALID_CLI_ARGUMENTS',
  'INVALID_CLUSTER_KEY',
  'INVALID_COLUMN_DEFAULT',
  'INVALID_COMMIT_SUMMARY',
  'INVALID_CONFIGURATION',
  'INVALID_CONNECTION_STRING',
  'INVALID_CONNECTOR_COLUMNS',
  'INVALID_CONNECTOR_OPTION',
  'INVALID_CREDENTIAL_METHOD',
  'INVALID_DELETE_FILTER',
  'INVALID_DURATION',
  'INVALID_ENGINE_CATALOG_NAME',
  'INVALID_ENGINE_CREDENTIAL',
  'INVALID_ENGINE_HEADER_VALUE',
  'INVALID_ENGINE_ICEBERG_SERVER_URL',
  'INVALID_ENGINE_NAME',
  'INVALID_ENGINE_OPTION_VALUE',
  'INVALID_ENGINE_TYPE',
  'INVALID_ENGINE_URL',
  'INVALID_ENGINE_VARIABLE',
  'INVALID_FIELD_TYPE',
  'INVALID_FUNCTION_ARGUMENTS',
  'INVALID_ICEBERG_SERVER_URL',
  'INVALID_IDEMPOTENCY_VERSION',
  'INVALID_IDEMPOTENCY_VERSION_COLUMN',
  'INVALID_LAKE_FILE',
  'INVALID_LAKE_PATH',
  'INVALID_MAINTENANCE_SCOPE',
  'INVALID_MAINTENANCE_TASK',
  'INVALID_NAMESPACE',
  'INVALID_NAME_MAPPING',
  'INVALID_NEW_TABLE_ID',
  'INVALID_ORC_ARGUMENTS',
  'INVALID_PARQUET_FILE',
  'INVALID_PARTITION_FIELD',
  'INVALID_PARTITION_FIELD_SYNTAX',
  'INVALID_PARTITION_TRANSFORM',
  'INVALID_PIPELINE_NAME',
  'INVALID_PIPELINE_OPTION',
  'INVALID_QUERY',
  'INVALID_REF_NAME',
  'INVALID_REF_START',
  'INVALID_REGISTER_FIELD_ID',
  'INVALID_REGISTER_PARTITION_FIELD',
  'INVALID_REGISTER_SCHEMA_SOURCE',
  'INVALID_REGISTER_SYNTAX',
  'INVALID_REMOTE_PATH_URL',
  'INVALID_REPLACE_COMMIT',
  'INVALID_RETENTION_SCOPE',
  'INVALID_SESSION_OPTION_VALUE',
  'INVALID_SORT_ORDER',
  'INVALID_STATEMENT_PARAMETER',
  'INVALID_STATEMENT_SYNTAX',
  'INVALID_TABLE_PATH',
  'INVALID_TYPE_PARAMETER',
  'INVALID_UI_TOKEN',
  'INVALID_USING_SYNTAX',
  'INVALID_WAREHOUSE_PATH',
  'LAKE_CORRUPTED',
  'LAKE_FILE_ALREADY_EXISTS',
  'LAKE_FILE_NOT_FOUND',
  'LAKE_FILE_PARSE_FAILED',
  'LAKE_FILE_READ_FAILED',
  'LAKE_FILE_WRITE_FAILED',
  'LAKE_NOT_FOUND',
  'LAKE_NOT_OPEN',
  'LAKE_PROCESS_MISMATCH',
  'LOCAL_ENGINE_NOT_FOUND',
  'LOCAL_ENGINE_PROCESS_FAILED',
  'LOCAL_POSTGRES_NOT_FOUND',
  'LOCAL_POSTGRES_SETUP_FAILED',
  'MALFORMED_CONNECTION_STRING_TLS',
  'MALFORMED_CURSOR_FILE',
  'MALFORMED_DURATION',
  'MALFORMED_PIPELINE_STATEMENT',
  'MALFORMED_POINT',
  'MALFORMED_UI_REQUEST',
  'MERGE_CARDINALITY_VIOLATION',
  'MERGE_CHECK_REFUSED',
  'MERGE_DELETION_VECTOR_CONFLICT',
  'MERGE_FILE_CONFLICT',
  'MERGE_NAMESPACE_CONFLICT',
  'MERGE_NAMESPACE_VIOLATION',
  'MERGE_TABLE_DEFINITION_CONFLICT',
  'MERGE_TABLE_DROP_CONFLICT',
  'MERGE_TABLE_NAME_CONFLICT',
  'MERGE_TABLE_VIOLATION',
  'MISSING_COLUMN_DEFAULT',
  'MISSING_CSV_HEADER',
  'MISSING_ENGINE_VARIABLE',
  'MISSING_ICEBERG_SERVER_STOP_CREDENTIAL',
  'MISSING_PIPELINE_STATEMENT',
  'MISSING_REGISTER_SOURCE',
  'MISSING_REGISTER_TABLE',
  'MISSING_RETENTION_CRITERION',
  'MISSING_ROW_KEY',
  'MISSING_ROW_POSITION_COLUMNS',
  'MISSING_STATEMENT',
  'MISSING_TABLE_LIST',
  'MISSING_TABLE_LOCATION',
  'MISSING_VIEWFS_FALLBACK',
  'MISSING_WAREHOUSE',
  'NAMESPACE_NOT_EMPTY',
  'NAMESPACE_STATE_MISMATCH',
  'NAME_MAPPING_NOT_FOUND',
  'NOTEBOOK_START_FAILED',
  'NOTEBOOK_UNAVAILABLE',
  'NOT_NULL_VIOLATION',
  'NUMERIC_OVERFLOW',
  'PARENT_REF_NOT_FOUND',
  'PARQUET_READ_FAILED',
  'PARQUET_WRITE_FAILED',
  'PARTITION_FIELD_ALREADY_EXISTS',
  'PARTITION_FIELD_NOT_FOUND',
  'PERMISSION_DENIED',
  'PIPELINE_ALREADY_EXISTS',
  'PIPELINE_ENGINE_FAILED',
  'PIPELINE_HOST_MISMATCH',
  'PIPELINE_LOCK_NOT_AVAILABLE',
  'PIPELINE_NOT_FOUND',
  'PIPELINE_RECORD_WRITE_FAILED',
  'PIPELINE_RUNNER_COMMAND_FAILED',
  'PIPELINE_RUNNER_NOT_FOUND',
  'PIPELINE_RUNNER_START_FAILED',
  'PIPELINE_RUNNER_STOP_FAILED',
  'PIPELINE_TARGET_NOT_EMPTY',
  'PLAN_VERSION_MISMATCH',
  'POINT_EXPIRED',
  'POSTGRES_BINARY_RUN_FAILED',
  'POSTGRES_BINARY_VERSION_MISMATCH',
  'POSTGRES_CONNECTION_LOST',
  'POSTGRES_CONNECTION_STRING_PARSE_FAILED',
  'POSTGRES_CONNECT_FAILED',
  'POSTGRES_ERROR',
  'POSTGRES_POOL_TIMEOUT',
  'POSTGRES_SERIALIZATION_FAILED',
  'POSTGRES_TLS_SETUP_FAILED',
  'PREPARED_STATEMENT_NOT_FOUND',
  'PROTOCOL_VERSION_MISMATCH',
  'PYTHON_EXCEPTION_BUILD_FAILED',
  'PYTHON_LIBRARY_NOT_INSTALLED',
  'REF_ALREADY_EXISTS',
  'REF_DROP_NOT_CONFIRMED',
  'REF_NOT_FOUND',
  'REF_READ_ONLY',
  'REF_START_NOT_RETAINED',
  'REGISTER_FILES_NOT_FOUND',
  'REGISTER_PARTITION_CONFLICT',
  'REMOTE_PATH_ALREADY_EXISTS',
  'REMOTE_PATH_CREDENTIAL_UNRESOLVED',
  'REMOTE_PATH_IN_USE',
  'REMOTE_PATH_NOT_FOUND',
  'REMOTE_PATH_OVERLAP',
  'REMOTE_PATH_READ_ONLY',
  'RESOURCES_EXHAUSTED',
  'RETENTION_OUT_OF_RANGE',
  'ROW_KEY_VIOLATION',
  'ROW_POSITION_OUT_OF_RANGE',
  'SCHEMA_NOT_FOUND',
  'SCHEMA_TABLES_NOT_REGISTERED',
  'SEQUENCE_OUT_OF_RANGE',
  'SESSION_OPTION_NOT_FOUND',
  'SESSION_POINT_READ_ONLY',
  'STALE_COMMIT_FILE',
  'STALE_IDEMPOTENCY_VERSION',
  'STATEMENT_FILE_READ_FAILED',
  'STORAGE_LISTING_FILE_NOT_FOUND',
  'STORAGE_LIST_FAILED',
  'STORAGE_OBJECT_NOT_FOUND',
  'STORAGE_PATH_PARSE_FAILED',
  'STORAGE_READ_FAILED',
  'STORAGE_WRITE_FAILED',
  'TABLE_ALREADY_EXISTS',
  'TABLE_NOT_FOUND',
  'TABLE_SNAPSHOT_CONFLICT',
  'TABLE_SNAPSHOT_NOT_FOUND',
  'TIMESTAMP_OUT_OF_RANGE',
  'TIME_NOT_STABLE',
  'UI_ACCESS_DENIED',
  'UI_CREDENTIAL_READ_FAILED',
  'UI_LAKE_NOT_CONFIGURED',
  'UI_PORT_IN_USE',
  'UI_QUERY_PARSE_FAILED',
  'UI_ROUTE_NOT_FOUND',
  'UI_START_FAILED',
  'UNEXPECTED_CONNECTION_STRING_CREDENTIAL',
  'UNEXPECTED_ENGINE_OPTION',
  'UNEXPECTED_ENGINE_URL_PART',
  'UNKNOWN_CONDITION',
  'UNSUPPORTED_ARROW_TYPE',
  'UNSUPPORTED_CHANGE_FEED_COLUMN_CHANGE',
  'UNSUPPORTED_CHANGE_FEED_ON_CHILD_BRANCH',
  'UNSUPPORTED_CREATE_CATALOG',
  'UNSUPPORTED_DISTRIBUTED_ROW_POSITIONS',
  'UNSUPPORTED_ENGINE_POINT',
  'UNSUPPORTED_ENGINE_STORAGE',
  'UNSUPPORTED_FORK',
  'UNSUPPORTED_FORMAT_VERSION',
  'UNSUPPORTED_INSERT_REPLACE',
  'UNSUPPORTED_MULTIPLE_STATEMENTS',
  'UNSUPPORTED_ORC_LAYOUT',
  'UNSUPPORTED_PARTITIONED_WRITE_ON_CREATE',
  'UNSUPPORTED_PARTITION_SOURCE_TYPE',
  'UNSUPPORTED_PIPELINE_COLUMN_TYPE',
  'UNSUPPORTED_PIPELINE_ON_LOCAL_POSTGRES',
  'UNSUPPORTED_PIPELINE_PARALLELISM_CHANGE',
  'UNSUPPORTED_PIPELINE_RUNNER_PLATFORM',
  'UNSUPPORTED_PIPELINE_STATEMENT',
  'UNSUPPORTED_PROJECTED_PARTITION_TYPE',
  'UNSUPPORTED_REGISTER_PARTITION',
  'UNSUPPORTED_SQL_FEATURE',
  'UNSUPPORTED_STREAMING_SELECT',
  'UNSUPPORTED_TABLE_CLAUSE',
  'UNSUPPORTED_TYPE',
  'UNSUPPORTED_WAREHOUSE_SCHEME',
  'UNSUPPORTED_WRITER_VERSION',
  'URL_PARSE_FAILED',
  'WAREHOUSE_NOT_CONFIGURED',
  'WAREHOUSE_PATH_MISMATCH',
  'WAREHOUSE_PROBE_FAILED',
  'WRITER_COLUMNS_MISMATCH',
  'WRITER_COLUMN_NOT_FOUND',
  'WRITER_INPUT_READ_FAILED',
  'WRITER_NOT_OPEN',
  'WRITE_COLUMNS_MISMATCH',
]);
