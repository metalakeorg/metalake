# Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.
# Boundary: python (medium language, direction outbound, control both_ours, fidelity lossless).
# Standard: python-excepcion. Discriminator: clase.

"""One class per condition of the catalog, each extending the class of its kind."""

from __future__ import annotations

from typing import ClassVar

from metalake._base import ConflictError, MetaLakeError, UnknownOutcomeError, UsageError


class AmbiguousChangeFeedStart(UsageError):
    """AMBIGUOUS_CHANGE_FEED_START: ambiguous change feed start: table <table>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "AMBIGUOUS_CHANGE_FEED_START"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class AmbiguousPostgresCredential(MetaLakeError):
    """AMBIGUOUS_POSTGRES_CREDENTIAL: ambiguous postgres credential <credential>

    SQLSTATE 28000 · failed · never retried · HTTP 500.
    Subconditions: CONNECTION_STRING_CREDENTIAL.
    """

    name: ClassVar[str] = "AMBIGUOUS_POSTGRES_CREDENTIAL"
    sqlstate: ClassVar[str] = "28000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class AmbiguousReference(UsageError):
    """AMBIGUOUS_REFERENCE: ambiguous reference[, column <column>][: <cause>]

    SQLSTATE 42702 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "AMBIGUOUS_REFERENCE"
    sqlstate: ClassVar[str] = "42702"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class AmbiguousTimePoint(UsageError):
    """AMBIGUOUS_TIME_POINT: ambiguous time point: ref <ref>

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "AMBIGUOUS_TIME_POINT"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class ArrowBatchBuildFailed(MetaLakeError):
    """ARROW_BATCH_BUILD_FAILED: arrow batch build failed: <cause>

    SQLSTATE XX001 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "ARROW_BATCH_BUILD_FAILED"
    sqlstate: ClassVar[str] = "XX001"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class ArrowCastFailed(MetaLakeError):
    """ARROW_CAST_FAILED: arrow cast failed: field <field>[, value <value>][, type <type>][: <cause>]

    SQLSTATE XX001 · failed · never retried · HTTP 500 · boundary.
    Subconditions: PARTITION_VALUE_TYPE, DEFAULT_TYPE, UNSUPPORTED_DEFAULT_TYPE, REQUIRED_MISSING, OVERFLOW.
    """

    name: ClassVar[str] = "ARROW_CAST_FAILED"
    sqlstate: ClassVar[str] = "XX001"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class ArrowReadFailed(MetaLakeError):
    """ARROW_READ_FAILED: arrow read failed: <cause>

    SQLSTATE XX001 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "ARROW_READ_FAILED"
    sqlstate: ClassVar[str] = "XX001"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class ArrowWriteFailed(MetaLakeError):
    """ARROW_WRITE_FAILED: arrow write failed[, field <field>]: <cause>

    SQLSTATE XX001 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "ARROW_WRITE_FAILED"
    sqlstate: ClassVar[str] = "XX001"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class ArroyoChangeUnknown(UsageError):
    """ARROYO_CHANGE_UNKNOWN: arroyo change <change> unknown[, seq <seq>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "ARROYO_CHANGE_UNKNOWN"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class ArtifactChecksumMismatch(MetaLakeError):
    """ARTIFACT_CHECKSUM_MISMATCH: artifact <artifact> checksum mismatch: value <value>, expected <expected>[, url <url>]

    SQLSTATE 58M04 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "ARTIFACT_CHECKSUM_MISMATCH"
    sqlstate: ClassVar[str] = "58M04"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class ArtifactClientBuildFailed(MetaLakeError):
    """ARTIFACT_CLIENT_BUILD_FAILED: artifact client build failed: <cause>

    SQLSTATE 58030 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "ARTIFACT_CLIENT_BUILD_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class ArtifactDownloadFailed(MetaLakeError):
    """ARTIFACT_DOWNLOAD_FAILED: artifact <artifact> download failed[, url <url>]: <cause>

    SQLSTATE 58030 · failed · retry the call · HTTP 500.
    """

    name: ClassVar[str] = "ARTIFACT_DOWNLOAD_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "call"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class BallistaStartFailed(MetaLakeError):
    """BALLISTA_START_FAILED: ballista start failed: <cause>

    SQLSTATE 58000 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "BALLISTA_START_FAILED"
    sqlstate: ClassVar[str] = "58000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class BinaryNotFound(MetaLakeError):
    """BINARY_NOT_FOUND: binary <binary> not found[, variable <variable>]

    SQLSTATE 42704 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "BINARY_NOT_FOUND"
    sqlstate: ClassVar[str] = "42704"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class BuildFeatureNotEnabled(MetaLakeError):
    """BUILD_FEATURE_NOT_ENABLED: build feature <feature> not enabled[, path <path>][, credential <credential>]

    SQLSTATE 0A000 · failed · never retried · HTTP 500.
    Subconditions: HDFS, DISTRIBUTED, CLOUD_CREDENTIAL.
    """

    name: ClassVar[str] = "BUILD_FEATURE_NOT_ENABLED"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class CannotChangeColumnType(UsageError):
    """CANNOT_CHANGE_COLUMN_TYPE: cannot change column <column> type: to <to>, engine type <engine_type>[, from <from>]

    SQLSTATE 42804 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "CANNOT_CHANGE_COLUMN_TYPE"
    sqlstate: ClassVar[str] = "42804"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("TYP-3",)


class CannotCommitToRef(UsageError):
    """CANNOT_COMMIT_TO_REF: cannot commit to ref <ref>

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "CANNOT_COMMIT_TO_REF"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("CMT-4",)


class CannotDropPartitionSourceColumn(UsageError):
    """CANNOT_DROP_PARTITION_SOURCE_COLUMN: cannot drop partition source column <column>: partition spec <partition_spec>

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "CANNOT_DROP_PARTITION_SOURCE_COLUMN"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class CannotDropRef(UsageError):
    """CANNOT_DROP_REF: cannot drop ref <ref>

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "CANNOT_DROP_REF"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("BR-3",)


class CannotDropSessionRef(UsageError):
    """CANNOT_DROP_SESSION_REF: cannot drop session ref <ref>

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "CANNOT_DROP_SESSION_REF"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class CannotMergePartialCommit(ConflictError):
    """CANNOT_MERGE_PARTIAL_COMMIT: cannot merge partial commit <commit>[, seq <seq>]

    SQLSTATE 55000 · conflict · never retried · HTTP 409.
    """

    name: ClassVar[str] = "CANNOT_MERGE_PARTIAL_COMMIT"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("MRG-7",)


class CannotMergeRef(UsageError):
    """CANNOT_MERGE_REF: cannot merge ref <ref>[, branch <branch>][, parent <parent>][, path <path>]

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    Subconditions: NO_PARENT, PARENT_NOT_MERGEABLE, NOT_CHILD_BRANCH.
    """

    name: ClassVar[str] = "CANNOT_MERGE_REF"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("MRG-1",)


class CannotMoveToPointWithEngines(UsageError):
    """CANNOT_MOVE_TO_POINT_WITH_ENGINES: cannot move to point with engines: ref <ref>

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "CANNOT_MOVE_TO_POINT_WITH_ENGINES"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class CannotRegisterRejectedFiles(UsageError):
    """CANNOT_REGISTER_REJECTED_FILES: cannot register rejected files: count <count>, file <file>[, problems <problems>]

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "CANNOT_REGISTER_REJECTED_FILES"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class CannotSendCredentialToUnverifiedPostgres(MetaLakeError):
    """CANNOT_SEND_CREDENTIAL_TO_UNVERIFIED_POSTGRES: cannot send credential <credential> to unverified postgres

    SQLSTATE 28000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "CANNOT_SEND_CREDENTIAL_TO_UNVERIFIED_POSTGRES"
    sqlstate: ClassVar[str] = "28000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class CannotSendCredentialUnencrypted(UsageError):
    """CANNOT_SEND_CREDENTIAL_UNENCRYPTED: cannot send credential unencrypted: engine <engine>[, engine type <engine_type>]

    SQLSTATE 55006 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "CANNOT_SEND_CREDENTIAL_UNENCRYPTED"
    sqlstate: ClassVar[str] = "55006"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class CannotSetColumnNotNull(UsageError):
    """CANNOT_SET_COLUMN_NOT_NULL: cannot set column <column> not null

    SQLSTATE 23502 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "CANNOT_SET_COLUMN_NOT_NULL"
    sqlstate: ClassVar[str] = "23502"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class CannotUseCloudCredentialOnLocalPostgres(UsageError):
    """CANNOT_USE_CLOUD_CREDENTIAL_ON_LOCAL_POSTGRES: cannot use cloud credential on local postgres: credential <credential>, lake <lake>

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "CANNOT_USE_CLOUD_CREDENTIAL_ON_LOCAL_POSTGRES"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class CannotWritePipelineSource(UsageError):
    """CANNOT_WRITE_PIPELINE_SOURCE: cannot write pipeline source: table <table>

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "CANNOT_WRITE_PIPELINE_SOURCE"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class CatalogAlreadyExists(UsageError):
    """CATALOG_ALREADY_EXISTS: catalog <catalog> already exists[, ref <ref>]

    SQLSTATE 42P04 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "CATALOG_ALREADY_EXISTS"
    sqlstate: ClassVar[str] = "42P04"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class CatalogNotEmpty(UsageError):
    """CATALOG_NOT_EMPTY: catalog <catalog> not empty

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "CATALOG_NOT_EMPTY"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class CatalogNotFound(UsageError):
    """CATALOG_NOT_FOUND: catalog <catalog> not found[, ref <ref>]

    SQLSTATE 3D000 · usage · never retried · HTTP 404.
    """

    name: ClassVar[str] = "CATALOG_NOT_FOUND"
    sqlstate: ClassVar[str] = "3D000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"


class CertificateCopyFailed(MetaLakeError):
    """CERTIFICATE_COPY_FAILED: certificate copy failed: path <path>: <cause>

    SQLSTATE 58030 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "CERTIFICATE_COPY_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class CertificateNotFound(MetaLakeError):
    """CERTIFICATE_NOT_FOUND: certificate <certificate> not found[, file <file>][: <cause>]

    SQLSTATE 08001 · failed · never retried · HTTP 500.
    Subconditions: SYSTEM_ROOTS, ROOT_FILE, NO_CERTIFICATE.
    """

    name: ClassVar[str] = "CERTIFICATE_NOT_FOUND"
    sqlstate: ClassVar[str] = "08001"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class ChangeFeedRowsNotAvailable(UsageError):
    """CHANGE_FEED_ROWS_NOT_AVAILABLE: change feed rows not available: row <row>

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "CHANGE_FEED_ROWS_NOT_AVAILABLE"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class CliOutputWriteFailed(MetaLakeError):
    """CLI_OUTPUT_WRITE_FAILED: cli output write failed: <cause>

    SQLSTATE 58030 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "CLI_OUTPUT_WRITE_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class CloudCredentialFailed(MetaLakeError):
    """CLOUD_CREDENTIAL_FAILED: cloud credential failed[, provider <provider>][, part <part>][, host <host>][, url <url>][, path <path>][, value <value>][, status <status>][, variable <variable>][: <cause>]

    SQLSTATE 28000 · failed · retry the call · HTTP 503 · boundary.
    Subconditions: LOCATION, MALFORMED_ANSWER, NOT_CONFIGURED, OWN_CREDENTIAL, SERVICE_ACCOUNT_KEY, TOKEN_SERVICE_REFUSED, TOKEN_SERVICE_UNREACHABLE.
    """

    name: ClassVar[str] = "CLOUD_CREDENTIAL_FAILED"
    sqlstate: ClassVar[str] = "28000"
    retry: ClassVar[str] = "call"
    http: ClassVar[int] = 503
    class_: ClassVar[str] = "boundary"


class ColumnAlreadyExists(UsageError):
    """COLUMN_ALREADY_EXISTS: column <column> already exists: table <table>[, to <to>]

    SQLSTATE 42701 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "COLUMN_ALREADY_EXISTS"
    sqlstate: ClassVar[str] = "42701"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class ColumnNotFound(UsageError):
    """COLUMN_NOT_FOUND: column <column> not found[, table <table>][, usage <usage>][, path <path>]

    SQLSTATE 42703 · usage · never retried · HTTP 404.
    Subconditions: FIELD_ID.
    """

    name: ClassVar[str] = "COLUMN_NOT_FOUND"
    sqlstate: ClassVar[str] = "42703"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"


class ColumnTypeMismatch(UsageError):
    """COLUMN_TYPE_MISMATCH: column <column> type mismatch: given type <given_type>, expected type <expected_type>[: <cause>]

    SQLSTATE 42804 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "COLUMN_TYPE_MISMATCH"
    sqlstate: ClassVar[str] = "42804"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class CommitTimeNotTracked(MetaLakeError):
    """COMMIT_TIME_NOT_TRACKED: commit time not tracked: postgres <postgres>[, seq <seq>]

    SQLSTATE 0A000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "COMMIT_TIME_NOT_TRACKED"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("TT-1",)


class ConcurrentFileAdd(ConflictError):
    """CONCURRENT_FILE_ADD: concurrent file <file> add[, path <path>]

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    """

    name: ClassVar[str] = "CONCURRENT_FILE_ADD"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("CMT-9",)


class ConcurrentFileRemove(ConflictError):
    """CONCURRENT_FILE_REMOVE: concurrent file <file> remove[, table <table>]

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    """

    name: ClassVar[str] = "CONCURRENT_FILE_REMOVE"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("CMT-7",)


class ConcurrentResultRead(ConflictError):
    """CONCURRENT_RESULT_READ: concurrent result read[, row <row>]

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    """

    name: ClassVar[str] = "CONCURRENT_RESULT_READ"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class ConcurrentTableDrop(ConflictError):
    """CONCURRENT_TABLE_DROP: concurrent table <table> drop[, ref <ref>]

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    """

    name: ClassVar[str] = "CONCURRENT_TABLE_DROP"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("CMT-7",)


class CursorFileReadFailed(MetaLakeError):
    """CURSOR_FILE_READ_FAILED: cursor file read failed: file <file>: <cause>

    SQLSTATE 58030 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "CURSOR_FILE_READ_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class CursorFileWriteFailed(MetaLakeError):
    """CURSOR_FILE_WRITE_FAILED: cursor file write failed: file <file>: <cause>

    SQLSTATE 58030 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "CURSOR_FILE_WRITE_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class DatafusionError(MetaLakeError):
    """DATAFUSION_ERROR: datafusion error: <cause>

    SQLSTATE XX000 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "DATAFUSION_ERROR"
    sqlstate: ClassVar[str] = "XX000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class DeletionVectorConflict(ConflictError):
    """DELETION_VECTOR_CONFLICT: deletion vector conflict: file <file>

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    """

    name: ClassVar[str] = "DELETION_VECTOR_CONFLICT"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("DV-4",)


class DeletionVectorCorrupted(MetaLakeError):
    """DELETION_VECTOR_CORRUPTED: deletion vector corrupted

    SQLSTATE XX001 · failed · never retried · HTTP 500 · internal.
    Subconditions: MALFORMED_CONTENT.
    """

    name: ClassVar[str] = "DELETION_VECTOR_CORRUPTED"
    sqlstate: ClassVar[str] = "XX001"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "internal"


class DeletionVectorIntentExpired(ConflictError):
    """DELETION_VECTOR_INTENT_EXPIRED: deletion vector <deletion_vector> intent expired

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    """

    name: ClassVar[str] = "DELETION_VECTOR_INTENT_EXPIRED"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("RET-7",)


class DependentRefNotFound(UsageError):
    """DEPENDENT_REF_NOT_FOUND: dependent ref <ref> not found[, table <table>]

    SQLSTATE 42704 · usage · retry the call · HTTP 404.
    """

    name: ClassVar[str] = "DEPENDENT_REF_NOT_FOUND"
    sqlstate: ClassVar[str] = "42704"
    retry: ClassVar[str] = "call"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"


class DuplicatePartitionField(UsageError):
    """DUPLICATE_PARTITION_FIELD: duplicate partition field <partition_field>: field <field>[, column <column>]

    SQLSTATE 42710 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "DUPLICATE_PARTITION_FIELD"
    sqlstate: ClassVar[str] = "42710"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class DuplicateTimeTransform(UsageError):
    """DUPLICATE_TIME_TRANSFORM: duplicate time transform: partition field <partition_field>, column <column>[, expected <expected>]

    SQLSTATE 42P16 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "DUPLICATE_TIME_TRANSFORM"
    sqlstate: ClassVar[str] = "42P16"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class EmptyMergeSelection(UsageError):
    """EMPTY_MERGE_SELECTION: empty merge selection

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "EMPTY_MERGE_SELECTION"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("MRG-6",)


class EngineAccessDenied(MetaLakeError):
    """ENGINE_ACCESS_DENIED: engine <engine> access denied: url <url>[, engine type <engine_type>][, status <status>][: <cause>]

    SQLSTATE 28000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "ENGINE_ACCESS_DENIED"
    sqlstate: ClassVar[str] = "28000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class EngineAlreadyExists(UsageError):
    """ENGINE_ALREADY_EXISTS: engine <engine> already exists

    SQLSTATE 42710 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "ENGINE_ALREADY_EXISTS"
    sqlstate: ClassVar[str] = "42710"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class EngineCheckFailed(MetaLakeError):
    """ENGINE_CHECK_FAILED: engine <engine> check failed[, option <option>][: <cause>]

    SQLSTATE 58M01 · failed · never retried · HTTP 500.
    Subconditions: LAKE_NOT_CHECKED.
    """

    name: ClassVar[str] = "ENGINE_CHECK_FAILED"
    sqlstate: ClassVar[str] = "58M01"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class EngineCredentialNotFound(MetaLakeError):
    """ENGINE_CREDENTIAL_NOT_FOUND: engine <engine> credential not found: variable <variable>

    SQLSTATE F0000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "ENGINE_CREDENTIAL_NOT_FOUND"
    sqlstate: ClassVar[str] = "F0000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class EngineLakeNotConfigured(MetaLakeError):
    """ENGINE_LAKE_NOT_CONFIGURED: engine <engine> lake not configured

    SQLSTATE F0000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "ENGINE_LAKE_NOT_CONFIGURED"
    sqlstate: ClassVar[str] = "F0000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class EngineNotFound(UsageError):
    """ENGINE_NOT_FOUND: engine <engine> not found[, engines <engines>]

    SQLSTATE 42704 · usage · never retried · HTTP 404.
    Subconditions: USING.
    """

    name: ClassVar[str] = "ENGINE_NOT_FOUND"
    sqlstate: ClassVar[str] = "42704"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"


class EngineRefMismatch(UsageError):
    """ENGINE_REF_MISMATCH: engine ref <ref> mismatch: engine <engine>, value <value>, expected <expected>

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "ENGINE_REF_MISMATCH"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class EngineSessionExpired(UnknownOutcomeError):
    """ENGINE_SESSION_EXPIRED: engine <engine> session expired: url <url>[, engine type <engine_type>]

    SQLSTATE 08003 · unknown · retry the call · HTTP 503.
    """

    name: ClassVar[str] = "ENGINE_SESSION_EXPIRED"
    sqlstate: ClassVar[str] = "08003"
    retry: ClassVar[str] = "call"
    http: ClassVar[int] = 503
    class_: ClassVar[str] = "condition"


class EngineStatementFailed(MetaLakeError):
    """ENGINE_STATEMENT_FAILED: engine statement failed[, engine <engine>][, url <url>][, status <status>][, class <error_class>][, engine sqlstate <engine_sqlstate>]: <cause>

    SQLSTATE 58M01 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "ENGINE_STATEMENT_FAILED"
    sqlstate: ClassVar[str] = "58M01"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class EngineTlsSetupFailed(MetaLakeError):
    """ENGINE_TLS_SETUP_FAILED: engine tls setup failed[, url <url>]: <cause>

    SQLSTATE 08006 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "ENGINE_TLS_SETUP_FAILED"
    sqlstate: ClassVar[str] = "08006"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class EngineUnavailable(UnknownOutcomeError):
    """ENGINE_UNAVAILABLE: engine <engine> unavailable: url <url>[, engine type <engine_type>][, count <count>][: <cause>]

    SQLSTATE 08006 · unknown · retry the call · HTTP 503.
    Subconditions: CONNECTION_FAILED, BUSY, TIMEOUT, TRUNCATED_RESPONSE.
    """

    name: ClassVar[str] = "ENGINE_UNAVAILABLE"
    sqlstate: ClassVar[str] = "08006"
    retry: ClassVar[str] = "call"
    http: ClassVar[int] = 503
    class_: ClassVar[str] = "condition"


class EpochFileNotFound(MetaLakeError):
    """EPOCH_FILE_NOT_FOUND: epoch file not found: path <path>

    SQLSTATE 58P01 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "EPOCH_FILE_NOT_FOUND"
    sqlstate: ClassVar[str] = "58P01"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class FieldConflict(ConflictError):
    """FIELD_CONFLICT: field <field> conflict[, table <table>]

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    Subconditions: NAME_ALREADY_EXISTS, NOT_VISIBLE.
    """

    name: ClassVar[str] = "FIELD_CONFLICT"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("CMT-7",)


class FieldParentNotFound(UsageError):
    """FIELD_PARENT_NOT_FOUND: field <field> parent not found: table <table>[, type <type>][, known <known>]

    SQLSTATE 42703 · usage · never retried · HTTP 404.
    """

    name: ClassVar[str] = "FIELD_PARENT_NOT_FOUND"
    sqlstate: ClassVar[str] = "42703"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("TYP-2",)


class FieldTypeConflict(ConflictError):
    """FIELD_TYPE_CONFLICT: field <field> type conflict: type <type>[, from <from>][, to <to>]

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    """

    name: ClassVar[str] = "FIELD_TYPE_CONFLICT"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("TYP-3",)


class FileFormatInvalid(UsageError):
    """FILE_FORMAT_INVALID: file format invalid[, path <path>][: <cause>]

    SQLSTATE 22P04 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "FILE_FORMAT_INVALID"
    sqlstate: ClassVar[str] = "22P04"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class FilterValueTypeMismatch(UsageError):
    """FILTER_VALUE_TYPE_MISMATCH: filter value type mismatch: value <value>, column <column>, type <type>, expected <expected>

    SQLSTATE 42804 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "FILTER_VALUE_TYPE_MISMATCH"
    sqlstate: ClassVar[str] = "42804"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class FunctionNotFound(UsageError):
    """FUNCTION_NOT_FOUND: function not found[, function <function>][: <cause>]

    SQLSTATE 42883 · usage · never retried · HTTP 404.
    """

    name: ClassVar[str] = "FUNCTION_NOT_FOUND"
    sqlstate: ClassVar[str] = "42883"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"


class HistoryLimitOutOfRange(UsageError):
    """HISTORY_LIMIT_OUT_OF_RANGE: history limit out of range: value <value>, max <max>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "HISTORY_LIMIT_OUT_OF_RANGE"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class HomeDirectoryNotFound(MetaLakeError):
    """HOME_DIRECTORY_NOT_FOUND: home directory not found: variable <variable>

    SQLSTATE 42704 · failed · never retried · HTTP 500.
    Subconditions: PIPELINE, BINARY.
    """

    name: ClassVar[str] = "HOME_DIRECTORY_NOT_FOUND"
    sqlstate: ClassVar[str] = "42704"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class IcebergAccessDenied(UsageError):
    """ICEBERG_ACCESS_DENIED: iceberg access denied

    SQLSTATE 42501 · usage · never retried · HTTP 403.
    Subconditions: CREDENTIALS_REFUSED, SESSION_REFUSED, UNKNOWN_TOKEN.
    """

    name: ClassVar[str] = "ICEBERG_ACCESS_DENIED"
    sqlstate: ClassVar[str] = "42501"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 403
    class_: ClassVar[str] = "condition"


class IcebergCommitConflict(ConflictError):
    """ICEBERG_COMMIT_CONFLICT: iceberg commit conflict: <reason>

    SQLSTATE 40001 · conflict · never retried · HTTP 409.
    """

    name: ClassVar[str] = "ICEBERG_COMMIT_CONFLICT"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class IcebergRefReadOnly(UsageError):
    """ICEBERG_REF_READ_ONLY: iceberg ref <ref> read only

    SQLSTATE 25006 · usage · never retried · HTTP 403.
    """

    name: ClassVar[str] = "ICEBERG_REF_READ_ONLY"
    sqlstate: ClassVar[str] = "25006"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 403
    class_: ClassVar[str] = "condition"


class IcebergRequestInvalid(UsageError):
    """ICEBERG_REQUEST_INVALID: iceberg request invalid[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: COLUMN_MOVED, CREATE_REMOVES_FILES, DUPLICATE_COLUMN, EVOLUTION_WITH_SNAPSHOT, MADE_REQUIRED, MALFORMED, MANY_REFS, MISSING_PART, NEW_COLUMN_NOT_LAST, NOT_ALONE, NOT_FOUND, NO_TABLE_CHANGE, ONLY_AT_CREATE, ONLY_THROUGH_METALAKE, PARTITION_OVER_NEW_COLUMN, SENT_TWICE, SERVER_PROPERTY, SET_AND_REMOVED, SNAPSHOTS_NOT_CHAINED, UNASSERTED_REF, UNSUPPORTED, WITHOUT_COMPANION, WRONG_TARGET.
    """

    name: ClassVar[str] = "ICEBERG_REQUEST_INVALID"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class IcebergRouteNotFound(UsageError):
    """ICEBERG_ROUTE_NOT_FOUND: iceberg route not found: path <path>

    SQLSTATE 58P01 · usage · never retried · HTTP 404.
    """

    name: ClassVar[str] = "ICEBERG_ROUTE_NOT_FOUND"
    sqlstate: ClassVar[str] = "58P01"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"


class IcebergServerNotStopped(UsageError):
    """ICEBERG_SERVER_NOT_STOPPED: iceberg server <server> not stopped: url <url>[, wait <wait>]

    SQLSTATE 55006 · usage · retry the call · HTTP 409.
    """

    name: ClassVar[str] = "ICEBERG_SERVER_NOT_STOPPED"
    sqlstate: ClassVar[str] = "55006"
    retry: ClassVar[str] = "call"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class IcebergServerRefUpdateFailed(MetaLakeError):
    """ICEBERG_SERVER_REF_UPDATE_FAILED: iceberg server ref update failed: ref <ref>, status <status>, pipeline <pipeline>[, session <session>]: <cause>

    SQLSTATE 08006 · failed · never retried · HTTP 500.
    Subconditions: NO_RESPONSE.
    """

    name: ClassVar[str] = "ICEBERG_SERVER_REF_UPDATE_FAILED"
    sqlstate: ClassVar[str] = "08006"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class IcebergServerStartFailed(MetaLakeError):
    """ICEBERG_SERVER_START_FAILED: iceberg server start failed[, exit code <exit_code>][, log <log>][, wait <wait>][, files <files>]: <cause>

    SQLSTATE 08001 · failed · never retried · HTTP 500.
    Subconditions: SPAWN_FAILED, EXITED, TIMEOUT.
    """

    name: ClassVar[str] = "ICEBERG_SERVER_START_FAILED"
    sqlstate: ClassVar[str] = "08001"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class IdempotencyKeyTaken(ConflictError):
    """IDEMPOTENCY_KEY_TAKEN: idempotency key <key> taken: table <table>

    SQLSTATE 40001 · conflict · never retried · HTTP 409.
    """

    name: ClassVar[str] = "IDEMPOTENCY_KEY_TAKEN"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class IdempotencyVersionMismatch(UsageError):
    """IDEMPOTENCY_VERSION_MISMATCH: idempotency version mismatch: value <value>[, expected <expected>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: MISSING_VERSION, UNEXPECTED_VERSION.
    """

    name: ClassVar[str] = "IDEMPOTENCY_VERSION_MISMATCH"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class IngestInputReadFailed(MetaLakeError):
    """INGEST_INPUT_READ_FAILED: ingest input read failed: <cause>

    SQLSTATE 58030 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "INGEST_INPUT_READ_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class InternalErrorClient(MetaLakeError):
    """INTERNAL_ERROR_CLIENT: internal error (client)

    SQLSTATE XX000 · failed · never retried · HTTP 500 · internal.
    Subconditions: MISSING_ARTIFACT_CHECKSUM, INVALID_ICEBERG_SERVER_URL, STATE_FILE_SERIALIZE_FAILED, EMPTY_LAUNCH_COMMAND, RUNTIME_START_FAILED, UNEXPECTED_WRITE_RESPONSE, JSON_OUTPUT_SERIALIZE_FAILED, ARROW_STREAM_WRITE_FAILED.
    """

    name: ClassVar[str] = "INTERNAL_ERROR_CLIENT"
    sqlstate: ClassVar[str] = "XX000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "internal"


class InternalErrorCommit(MetaLakeError):
    """INTERNAL_ERROR_COMMIT: internal error (commit)

    SQLSTATE XX000 · failed · never retried · HTTP 500 · internal.
    Subconditions: DUPLICATE_TABLE_ID, INVALID_FIELD_ID, INVALID_PARTITION_FIELD_ID, INVALID_STATISTICS, PARTITION_VALUE_STATISTICS_MISMATCH, INVALID_INLINE_FILE, FOOTER_SIZE_MISMATCH, INVALID_OWNED_PREFIX, DELETION_VECTOR_OUT_OF_RANGE, INVALID_ID_CLASS, TABLE_NOT_FOUND.
    """

    name: ClassVar[str] = "INTERNAL_ERROR_COMMIT"
    sqlstate: ClassVar[str] = "XX000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "internal"


class InternalErrorEngine(MetaLakeError):
    """INTERNAL_ERROR_ENGINE: internal error (engine)

    SQLSTATE XX000 · failed · never retried · HTTP 500 · internal.
    Subconditions: MALFORMED_RESPONSE.
    """

    name: ClassVar[str] = "INTERNAL_ERROR_ENGINE"
    sqlstate: ClassVar[str] = "XX000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "internal"


class InternalErrorIcebergServer(MetaLakeError):
    """INTERNAL_ERROR_ICEBERG_SERVER: internal error (iceberg server)

    SQLSTATE XX000 · failed · never retried · HTTP 500 · internal.
    Subconditions: MALFORMED_MANIFEST, DELETE_FILE_WRITE_FAILED, TABLE_METADATA_SERIALIZE_FAILED, PARTITION_SOURCE_NOT_FOUND, PARTITION_VALUE_TYPE_MISMATCH, MISSING_FILE_CONTENT, SNAPSHOT_DEFINITION_NOT_FOUND, REF_UPDATE_FAILED.
    """

    name: ClassVar[str] = "INTERNAL_ERROR_ICEBERG_SERVER"
    sqlstate: ClassVar[str] = "XX000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "internal"


class InternalErrorLake(MetaLakeError):
    """INTERNAL_ERROR_LAKE: internal error (lake)

    SQLSTATE XX000 · failed · never retried · HTTP 500 · internal.
    Subconditions: MALFORMED_PARTITION_FIELD, PARTITION_SOURCE_NOT_FOUND, MISSING_NESTED_FIELD, MALFORMED_COMMIT_CHANGE, COMMIT_TIME_OUT_OF_RANGE, TABLE_SNAPSHOT_NOT_FOUND, TABLE_DEFINITION_NOT_FOUND, NEW_REF_NOT_FOUND, MALFORMED_TABLE_DEFINITION.
    """

    name: ClassVar[str] = "INTERNAL_ERROR_LAKE"
    sqlstate: ClassVar[str] = "XX000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "internal"


class InternalErrorPipeline(MetaLakeError):
    """INTERNAL_ERROR_PIPELINE: internal error (pipeline)

    SQLSTATE XX000 · failed · never retried · HTTP 500 · internal.
    Subconditions: RECORD_SERIALIZE_FAILED, MALFORMED_RECORD, CONNECTOR_ROLE_MISMATCH.
    """

    name: ClassVar[str] = "INTERNAL_ERROR_PIPELINE"
    sqlstate: ClassVar[str] = "XX000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "internal"


class InternalErrorPlan(MetaLakeError):
    """INTERNAL_ERROR_PLAN: internal error (plan)

    SQLSTATE XX000 · failed · never retried · HTTP 500 · internal.
    Subconditions: MALFORMED_GENERATED_NAME, DECODE_FAILED, ENCODE_FAILED, INVALID_NODE_INPUTS, MERGE_COLUMNS_ENCODE_FAILED, UNEXPECTED_SCAN, MISSING_FILE_TASK, TABLE_COLUMNS_MISMATCH, MALFORMED_PARTITION_VALUE, GENERATED_STATEMENT_MISMATCH.
    """

    name: ClassVar[str] = "INTERNAL_ERROR_PLAN"
    sqlstate: ClassVar[str] = "XX000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "internal"


class InternalErrorRead(MetaLakeError):
    """INTERNAL_ERROR_READ: internal error (read)

    SQLSTATE XX000 · failed · never retried · HTTP 500 · internal.
    Subconditions: MISSING_ROW_POSITION_COLUMN, MISSING_DELETION_VECTOR_CONTENT, DELETION_VECTOR_SIZE_MISMATCH, MISSING_FILE_CONTENT, MISSING_FILE_TASK.
    """

    name: ClassVar[str] = "INTERNAL_ERROR_READ"
    sqlstate: ClassVar[str] = "XX000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "internal"


class InternalErrorTask(MetaLakeError):
    """INTERNAL_ERROR_TASK: internal error (task)

    SQLSTATE XX000 · failed · never retried · HTTP 500 · internal.
    Subconditions: ENGINE_OR_PIPELINE, CLIENT, BACKGROUND.
    """

    name: ClassVar[str] = "INTERNAL_ERROR_TASK"
    sqlstate: ClassVar[str] = "XX000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "internal"


class InternalErrorWrite(MetaLakeError):
    """INTERNAL_ERROR_WRITE: internal error (write)

    SQLSTATE XX000 · failed · never retried · HTTP 500 · internal.
    Subconditions: COLUMN_TYPE_MISMATCH, PARTITION_TRANSFORM_TYPE_MISMATCH, MALFORMED_FOOTER, MALFORMED_REGISTERED_FOOTER, INVALID_STATISTICS_VALUE.
    """

    name: ClassVar[str] = "INTERNAL_ERROR_WRITE"
    sqlstate: ClassVar[str] = "XX000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "internal"


class InvalidArgumentValue(UsageError):
    """INVALID_ARGUMENT_VALUE: invalid argument value[, function <function>][, value <value>][: <cause>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_ARGUMENT_VALUE"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidArrowMapType(UsageError):
    """INVALID_ARROW_MAP_TYPE: invalid arrow map type <type>: column <column>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_ARROW_MAP_TYPE"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidArtifactPath(MetaLakeError):
    """INVALID_ARTIFACT_PATH: invalid artifact path <path>: <cause>

    SQLSTATE F0000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "INVALID_ARTIFACT_PATH"
    sqlstate: ClassVar[str] = "F0000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class InvalidCatalogName(UsageError):
    """INVALID_CATALOG_NAME: invalid catalog <catalog> name[, namespace <namespace>]

    SQLSTATE 42602 · usage · never retried · HTTP 400.
    Subconditions: IN_SCHEMA_NAME.
    """

    name: ClassVar[str] = "INVALID_CATALOG_NAME"
    sqlstate: ClassVar[str] = "42602"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidChangeFeedArguments(UsageError):
    """INVALID_CHANGE_FEED_ARGUMENTS: invalid change feed arguments: statement <statement>[, function <function>][, argument <argument>][, value <value>][, count <count>][, expected <expected>][: <cause>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: NOT_LITERALS, NOT_A_SEQUENCE, ARGUMENT_COUNT, TABLE_NOT_STRING.
    """

    name: ClassVar[str] = "INVALID_CHANGE_FEED_ARGUMENTS"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidChangeFeedRange(UsageError):
    """INVALID_CHANGE_FEED_RANGE: invalid change feed range: table <table>, after <after>, until <until>[, path <path>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: PYTHON.
    """

    name: ClassVar[str] = "INVALID_CHANGE_FEED_RANGE"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidChangeFeedStart(UsageError):
    """INVALID_CHANGE_FEED_START: invalid change feed start: table <table>[, value <value>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: AMBIGUOUS, UNSUPPORTED_VALUE.
    """

    name: ClassVar[str] = "INVALID_CHANGE_FEED_START"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidClauseSyntax(UsageError):
    """INVALID_CLAUSE_SYNTAX: invalid clause syntax: statement <statement>[, clause <clause>][, found <found>][, count <count>][, value <value>][: <cause>]

    SQLSTATE 42601 · usage · never retried · HTTP 400.
    Subconditions: MISSING_NAME, EXPECTED_INTEGER, EXPECTED_STRING, TRAILING_TEXT.
    """

    name: ClassVar[str] = "INVALID_CLAUSE_SYNTAX"
    sqlstate: ClassVar[str] = "42601"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidCliArguments(UsageError):
    """INVALID_CLI_ARGUMENTS: invalid cli arguments[, argument <argument>][: <cause>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_CLI_ARGUMENTS"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidClusterKey(UsageError):
    """INVALID_CLUSTER_KEY: invalid cluster key <cluster_key>

    SQLSTATE 42P16 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_CLUSTER_KEY"
    sqlstate: ClassVar[str] = "42P16"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("TBL-5",)


class InvalidColumnDefault(UsageError):
    """INVALID_COLUMN_DEFAULT: invalid column <column> default[, type <type>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: NOT_CONSTANT, UNSUPPORTED_TYPE.
    """

    name: ClassVar[str] = "INVALID_COLUMN_DEFAULT"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidCommitSummary(UsageError):
    """INVALID_COMMIT_SUMMARY: invalid commit summary[, commit <commit>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_COMMIT_SUMMARY"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("CMT-12",)


class InvalidConfiguration(UsageError):
    """INVALID_CONFIGURATION: invalid configuration[, option <option>][, value <value>][: <cause>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_CONFIGURATION"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidConnectionString(MetaLakeError):
    """INVALID_CONNECTION_STRING: invalid connection string <connection_string>[, part <part>][, value <value>]

    SQLSTATE F0000 · failed · never retried · HTTP 500.
    Subconditions: MISSING_PART, MALFORMED, INVALID_SSLMODE.
    """

    name: ClassVar[str] = "INVALID_CONNECTION_STRING"
    sqlstate: ClassVar[str] = "F0000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class InvalidConnectorColumns(UsageError):
    """INVALID_CONNECTOR_COLUMNS: invalid connector columns[, column <column>][, table <table>][: <cause>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: MISSING_COLUMNS, UNEXPECTED_FORMAT, COLUMNS_MISMATCH.
    """

    name: ClassVar[str] = "INVALID_CONNECTOR_COLUMNS"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidConnectorOption(UsageError):
    """INVALID_CONNECTOR_OPTION: invalid connector option <option>[, value <value>][, expected <expected>][: <cause>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: INVALID_ROLE, MALFORMED_TIME, INTENT_TTL_OUT_OF_RANGE, UNSUPPORTED_VALUE.
    """

    name: ClassVar[str] = "INVALID_CONNECTOR_OPTION"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidCredentialMethod(MetaLakeError):
    """INVALID_CREDENTIAL_METHOD: invalid credential <credential> method: value <value>[, known <known>]

    SQLSTATE 42602 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "INVALID_CREDENTIAL_METHOD"
    sqlstate: ClassVar[str] = "42602"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class InvalidDeleteFilter(UsageError):
    """INVALID_DELETE_FILTER: invalid delete filter: statement <statement>[, value <value>][: <cause>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: MALFORMED, NOT_SINGLE_DELETE.
    """

    name: ClassVar[str] = "INVALID_DELETE_FILTER"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidDuration(UsageError):
    """INVALID_DURATION: invalid duration: table <table>[, argument <argument>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_DURATION"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidEngineCatalogName(UsageError):
    """INVALID_ENGINE_CATALOG_NAME: invalid engine catalog <catalog> name

    SQLSTATE 42602 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_ENGINE_CATALOG_NAME"
    sqlstate: ClassVar[str] = "42602"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidEngineCredential(UsageError):
    """INVALID_ENGINE_CREDENTIAL: invalid engine <engine> credential[, engine type <engine_type>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: AMBIGUOUS, MISSING_USER.
    """

    name: ClassVar[str] = "INVALID_ENGINE_CREDENTIAL"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidEngineHeaderValue(MetaLakeError):
    """INVALID_ENGINE_HEADER_VALUE: invalid engine <engine> header value[, header <header>][, value <value>][, key <key>]

    SQLSTATE F0000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "INVALID_ENGINE_HEADER_VALUE"
    sqlstate: ClassVar[str] = "F0000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class InvalidEngineIcebergServerUrl(UsageError):
    """INVALID_ENGINE_ICEBERG_SERVER_URL: invalid engine iceberg server <server> url: url <url>[: <cause>]

    SQLSTATE 22P02 · usage · never retried · HTTP 400.
    Subconditions: MALFORMED, UNSUPPORTED_SCHEME.
    """

    name: ClassVar[str] = "INVALID_ENGINE_ICEBERG_SERVER_URL"
    sqlstate: ClassVar[str] = "22P02"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidEngineName(UsageError):
    """INVALID_ENGINE_NAME: invalid engine <engine> name

    SQLSTATE 42602 · usage · never retried · HTTP 400.
    Subconditions: RESERVED, MALFORMED.
    """

    name: ClassVar[str] = "INVALID_ENGINE_NAME"
    sqlstate: ClassVar[str] = "42602"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidEngineOptionValue(UsageError):
    """INVALID_ENGINE_OPTION_VALUE: invalid engine <engine> option value[, field <field>][, value <value>][, variable <variable>]

    SQLSTATE 42602 · usage · never retried · HTTP 400.
    Subconditions: UNSUPPORTED_VALUE, INVALID_VARIABLE_NAME.
    """

    name: ClassVar[str] = "INVALID_ENGINE_OPTION_VALUE"
    sqlstate: ClassVar[str] = "42602"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidEngineType(UsageError):
    """INVALID_ENGINE_TYPE: invalid engine type <engine_type>: known <known>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_ENGINE_TYPE"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidEngineUrl(UsageError):
    """INVALID_ENGINE_URL: invalid engine <engine> url[, engine type <engine_type>][, url <url>][, value <value>][, part <part>][: <cause>]

    SQLSTATE 22P02 · usage · never retried · HTTP 400.
    Subconditions: MALFORMED, UNSUPPORTED_SCHEME, MISSING_HOST, UNSUPPORTED_PARAMETER.
    """

    name: ClassVar[str] = "INVALID_ENGINE_URL"
    sqlstate: ClassVar[str] = "22P02"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidEngineVariable(MetaLakeError):
    """INVALID_ENGINE_VARIABLE: invalid engine <engine> variable[, variable <variable>][, value <value>][: <cause>]

    SQLSTATE F0000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "INVALID_ENGINE_VARIABLE"
    sqlstate: ClassVar[str] = "F0000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class InvalidFieldType(UsageError):
    """INVALID_FIELD_TYPE: invalid field <field> type: type <type>

    SQLSTATE 42P16 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_FIELD_TYPE"
    sqlstate: ClassVar[str] = "42P16"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("TYP-1",)


class InvalidFunctionArguments(UsageError):
    """INVALID_FUNCTION_ARGUMENTS: invalid function arguments[, function <function>][: <cause>]

    SQLSTATE 42883 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_FUNCTION_ARGUMENTS"
    sqlstate: ClassVar[str] = "42883"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidIcebergServerUrl(UsageError):
    """INVALID_ICEBERG_SERVER_URL: invalid iceberg server <server> url: url <url>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_ICEBERG_SERVER_URL"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidIdempotencyVersion(UsageError):
    """INVALID_IDEMPOTENCY_VERSION: invalid idempotency version[, commit <commit>][, value <value>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_IDEMPOTENCY_VERSION"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("CMT-5",)


class InvalidIdempotencyVersionColumn(UsageError):
    """INVALID_IDEMPOTENCY_VERSION_COLUMN: invalid idempotency version column <column>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: TYPE_MISMATCH, NULLS.
    """

    name: ClassVar[str] = "INVALID_IDEMPOTENCY_VERSION_COLUMN"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidLakeFile(MetaLakeError):
    """INVALID_LAKE_FILE: invalid lake file <lake_file>[, file <file>]

    SQLSTATE F0000 · failed · never retried · HTTP 500.
    Subconditions: AMBIGUOUS_POSTGRES, MALFORMED_ENGINES.
    """

    name: ClassVar[str] = "INVALID_LAKE_FILE"
    sqlstate: ClassVar[str] = "F0000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class InvalidLakePath(UsageError):
    """INVALID_LAKE_PATH: invalid lake path <path>[, catalog <catalog>]

    SQLSTATE 42602 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_LAKE_PATH"
    sqlstate: ClassVar[str] = "42602"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidMaintenanceScope(UsageError):
    """INVALID_MAINTENANCE_SCOPE: invalid maintenance scope[, table <table>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: UNSUPPORTED_TASK, MISSING_TABLE.
    """

    name: ClassVar[str] = "INVALID_MAINTENANCE_SCOPE"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidMaintenanceTask(UsageError):
    """INVALID_MAINTENANCE_TASK: invalid maintenance task <task>: known <known>

    SQLSTATE 42602 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_MAINTENANCE_TASK"
    sqlstate: ClassVar[str] = "42602"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidNamespace(UsageError):
    """INVALID_NAMESPACE: invalid namespace <namespace>

    SQLSTATE 42602 · usage · never retried · HTTP 400.
    Subconditions: DUPLICATE, EMPTY_PART, UNCLOSED_QUOTE, TEXT_AFTER_QUOTE, QUOTE_IN_LEVEL.
    """

    name: ClassVar[str] = "INVALID_NAMESPACE"
    sqlstate: ClassVar[str] = "42602"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("NS-1",)


class InvalidNameMapping(UsageError):
    """INVALID_NAME_MAPPING: invalid name mapping: table <table>: <cause>

    SQLSTATE 42602 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_NAME_MAPPING"
    sqlstate: ClassVar[str] = "42602"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidNewTableId(UsageError):
    """INVALID_NEW_TABLE_ID: invalid new table <table> id

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_NEW_TABLE_ID"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidOrcArguments(UsageError):
    """INVALID_ORC_ARGUMENTS: invalid orc arguments: statement <statement>

    SQLSTATE 42883 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_ORC_ARGUMENTS"
    sqlstate: ClassVar[str] = "42883"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidParquetFile(UsageError):
    """INVALID_PARQUET_FILE: invalid parquet file: path <path>[, size <size>][, footer <footer>][: <cause>]

    SQLSTATE 22P04 · usage · never retried · HTTP 400.
    Subconditions: TOO_SMALL, NO_FOOTER, FOOTER_TOO_LARGE, MALFORMED_FOOTER, UNSUPPORTED_SCHEMA.
    """

    name: ClassVar[str] = "INVALID_PARQUET_FILE"
    sqlstate: ClassVar[str] = "22P04"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidPartitionField(UsageError):
    """INVALID_PARTITION_FIELD: invalid partition field[, partition field <partition_field>][, column <column>][, type <type>][, partition spec <partition_spec>]

    SQLSTATE 42P16 · usage · never retried · HTTP 400.
    Subconditions: SOURCE_NOT_PRIMITIVE, TRANSFORM_TYPE_MISMATCH.
    """

    name: ClassVar[str] = "INVALID_PARTITION_FIELD"
    sqlstate: ClassVar[str] = "42P16"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("TBL-3",)


class InvalidPartitionFieldSyntax(UsageError):
    """INVALID_PARTITION_FIELD_SYNTAX: invalid partition field syntax[, partition field <partition_field>][, part <part>][, found <found>][, expected <expected>][, function <function>][: <cause>]

    SQLSTATE 42602 · usage · never retried · HTTP 400.
    Subconditions: EXPECTED_NAME.
    """

    name: ClassVar[str] = "INVALID_PARTITION_FIELD_SYNTAX"
    sqlstate: ClassVar[str] = "42602"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidPartitionTransform(UsageError):
    """INVALID_PARTITION_TRANSFORM: invalid partition transform: partition field <partition_field>[, value <value>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_PARTITION_TRANSFORM"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidPipelineName(UsageError):
    """INVALID_PIPELINE_NAME: invalid pipeline <pipeline> name

    SQLSTATE 42602 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_PIPELINE_NAME"
    sqlstate: ClassVar[str] = "42602"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidPipelineOption(UsageError):
    """INVALID_PIPELINE_OPTION: invalid pipeline <pipeline> option[, option <option>][, value <value>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: NOT_FOUND, INVALID_VALUE.
    """

    name: ClassVar[str] = "INVALID_PIPELINE_OPTION"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidQuery(UsageError):
    """INVALID_QUERY: invalid query[: <cause>]

    SQLSTATE 42000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_QUERY"
    sqlstate: ClassVar[str] = "42000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidRefName(UsageError):
    """INVALID_REF_NAME: invalid ref <ref> name

    SQLSTATE 42602 · usage · never retried · HTTP 400.
    Subconditions: CORE.
    """

    name: ClassVar[str] = "INVALID_REF_NAME"
    sqlstate: ClassVar[str] = "42602"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("BR-4",)


class InvalidRefStart(UsageError):
    """INVALID_REF_START: invalid ref <ref> start[, point <point>][, from <from>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_REF_START"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidRegisterFieldId(UsageError):
    """INVALID_REGISTER_FIELD_ID: invalid register field id: column <column>, value <value>[, expected <expected>][, path <path>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: COLUMN_CONFLICT, ID_CONFLICT, NAME_MISMATCH.
    """

    name: ClassVar[str] = "INVALID_REGISTER_FIELD_ID"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("ENG-3",)


class InvalidRegisterPartitionField(UsageError):
    """INVALID_REGISTER_PARTITION_FIELD: invalid register partition field <partition_field>[, column <column>][, type <type>][, value <value>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: MALFORMED, DEPTH_MISMATCH, UNSUPPORTED_TYPE.
    """

    name: ClassVar[str] = "INVALID_REGISTER_PARTITION_FIELD"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidRegisterSchemaSource(UsageError):
    """INVALID_REGISTER_SCHEMA_SOURCE: invalid register schema <schema> source: value <value>[, path <path>][, expected <expected>][: <cause>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: FILES_AT_ROOT, PARTITIONED, HIVE_DATABASE.
    """

    name: ClassVar[str] = "INVALID_REGISTER_SCHEMA_SOURCE"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidRegisterSyntax(UsageError):
    """INVALID_REGISTER_SYNTAX: invalid register syntax: statement <statement>[, clause <clause>]

    SQLSTATE 42601 · usage · never retried · HTTP 400.
    Subconditions: UNEXPECTED_CLAUSE, DUPLICATE_CLAUSE, MISSING_FROM.
    """

    name: ClassVar[str] = "INVALID_REGISTER_SYNTAX"
    sqlstate: ClassVar[str] = "42601"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidRemotePathUrl(UsageError):
    """INVALID_REMOTE_PATH_URL: invalid remote path <remote_path> url: url <url>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_REMOTE_PATH_URL"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("RP-1",)


class InvalidReplaceCommit(UsageError):
    """INVALID_REPLACE_COMMIT: invalid replace commit[, commit <commit>][, table <table>][, expected <expected>][, value <value>][, problems <problems>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: UNEXPECTED_CHANGES, ROW_COUNT_MISMATCH.
    """

    name: ClassVar[str] = "INVALID_REPLACE_COMMIT"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("CMT-11",)


class InvalidRetentionScope(UsageError):
    """INVALID_RETENTION_SCOPE: invalid retention scope[, retention <retention>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: MISSING_CRITERION, MISSING_REF.
    """

    name: ClassVar[str] = "INVALID_RETENTION_SCOPE"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidSessionOptionValue(UsageError):
    """INVALID_SESSION_OPTION_VALUE: invalid session option <option> value: value <value>[: <cause>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: UNSUPPORTED_VALUE, VERSION_OUT_OF_RANGE.
    """

    name: ClassVar[str] = "INVALID_SESSION_OPTION_VALUE"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidSortOrder(UsageError):
    """INVALID_SORT_ORDER: invalid sort order <sort_order>[, field <field>]

    SQLSTATE 42P16 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_SORT_ORDER"
    sqlstate: ClassVar[str] = "42P16"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("TBL-4",)


class InvalidStatementParameter(UsageError):
    """INVALID_STATEMENT_PARAMETER: invalid statement parameter[, value <value>][: <cause>]

    SQLSTATE 42P02 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_STATEMENT_PARAMETER"
    sqlstate: ClassVar[str] = "42P02"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidStatementSyntax(UsageError):
    """INVALID_STATEMENT_SYNTAX: invalid statement syntax[, statement <statement>][, clause <clause>][, expected <expected>][, kind <kind>][, key <key>][: <cause>]

    SQLSTATE 42601 · usage · never retried · HTTP 400.
    Subconditions: PIPELINE, PIPELINE_VERB, PIPELINE_OPTIONS, MISSING_OPTION_VALUE.
    """

    name: ClassVar[str] = "INVALID_STATEMENT_SYNTAX"
    sqlstate: ClassVar[str] = "42601"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidTablePath(UsageError):
    """INVALID_TABLE_PATH: invalid table path <path>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_TABLE_PATH"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidTypeParameter(UsageError):
    """INVALID_TYPE_PARAMETER: invalid type <type> parameter: value <value>

    SQLSTATE 42804 · usage · never retried · HTTP 400.
    Subconditions: DECIMAL_PRECISION, FIXED_LENGTH.
    """

    name: ClassVar[str] = "INVALID_TYPE_PARAMETER"
    sqlstate: ClassVar[str] = "42804"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidUiToken(UsageError):
    """INVALID_UI_TOKEN: invalid ui token[, count <count>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: TOO_SHORT, INVALID_CHARACTERS.
    """

    name: ClassVar[str] = "INVALID_UI_TOKEN"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidUsingSyntax(UsageError):
    """INVALID_USING_SYNTAX: invalid using syntax: statement <statement>

    SQLSTATE 42601 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_USING_SYNTAX"
    sqlstate: ClassVar[str] = "42601"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class InvalidWarehousePath(UsageError):
    """INVALID_WAREHOUSE_PATH: invalid warehouse path <path>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_WAREHOUSE_PATH"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class LakeCorrupted(MetaLakeError):
    """LAKE_CORRUPTED: lake corrupted

    SQLSTATE XX001 · failed · never retried · HTTP 500 · internal.
    Subconditions: REF_PARENT_CYCLE.
    """

    name: ClassVar[str] = "LAKE_CORRUPTED"
    sqlstate: ClassVar[str] = "XX001"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "internal"


class LakeFileAlreadyExists(UsageError):
    """LAKE_FILE_ALREADY_EXISTS: lake file <lake_file> already exists: file <file>

    SQLSTATE 42710 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "LAKE_FILE_ALREADY_EXISTS"
    sqlstate: ClassVar[str] = "42710"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class LakeFileNotFound(UsageError):
    """LAKE_FILE_NOT_FOUND: lake file <lake_file> not found

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "LAKE_FILE_NOT_FOUND"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class LakeFileParseFailed(MetaLakeError):
    """LAKE_FILE_PARSE_FAILED: lake file parse failed: file <file>: <cause>

    SQLSTATE 58000 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "LAKE_FILE_PARSE_FAILED"
    sqlstate: ClassVar[str] = "58000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class LakeFileReadFailed(MetaLakeError):
    """LAKE_FILE_READ_FAILED: lake file read failed: file <file>: <cause>

    SQLSTATE 58030 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "LAKE_FILE_READ_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class LakeFileWriteFailed(MetaLakeError):
    """LAKE_FILE_WRITE_FAILED: lake file write failed[, file <file>]: <cause>

    SQLSTATE 58030 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "LAKE_FILE_WRITE_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class LakeNotFound(MetaLakeError):
    """LAKE_NOT_FOUND: lake <lake> not found[, path <path>]

    SQLSTATE 58P01 · failed · never retried · HTTP 500.
    Subconditions: SEARCH, AT_PATH.
    """

    name: ClassVar[str] = "LAKE_NOT_FOUND"
    sqlstate: ClassVar[str] = "58P01"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class LakeNotOpen(UsageError):
    """LAKE_NOT_OPEN: lake <lake> not open[, object <object>]

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "LAKE_NOT_OPEN"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class LakeProcessMismatch(UsageError):
    """LAKE_PROCESS_MISMATCH: lake process mismatch: value <value>, expected <expected>[, object <object>]

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "LAKE_PROCESS_MISMATCH"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class LocalEngineNotFound(MetaLakeError):
    """LOCAL_ENGINE_NOT_FOUND: local engine <engine> not found

    SQLSTATE 42704 · failed · never retried · HTTP 500.
    Subconditions: PYTHON_NOT_FOUND, PACKAGE_NOT_FOUND.
    """

    name: ClassVar[str] = "LOCAL_ENGINE_NOT_FOUND"
    sqlstate: ClassVar[str] = "42704"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class LocalEngineProcessFailed(MetaLakeError):
    """LOCAL_ENGINE_PROCESS_FAILED: local engine <engine> process failed: <cause>

    SQLSTATE 58M02 · failed · retry the call · HTTP 500.
    """

    name: ClassVar[str] = "LOCAL_ENGINE_PROCESS_FAILED"
    sqlstate: ClassVar[str] = "58M02"
    retry: ClassVar[str] = "call"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class LocalPostgresNotFound(UsageError):
    """LOCAL_POSTGRES_NOT_FOUND: local postgres not found[, lake <lake>]

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "LOCAL_POSTGRES_NOT_FOUND"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class LocalPostgresSetupFailed(MetaLakeError):
    """LOCAL_POSTGRES_SETUP_FAILED: local postgres setup failed[, lake <lake>]: <cause>

    SQLSTATE 58030 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "LOCAL_POSTGRES_SETUP_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class MalformedConnectionStringTls(MetaLakeError):
    """MALFORMED_CONNECTION_STRING_TLS: malformed connection string tls[, value <value>]: <cause>

    SQLSTATE 22P02 · failed · never retried · HTTP 500.
    Subconditions: CATALOG.
    """

    name: ClassVar[str] = "MALFORMED_CONNECTION_STRING_TLS"
    sqlstate: ClassVar[str] = "22P02"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class MalformedCursorFile(UsageError):
    """MALFORMED_CURSOR_FILE: malformed cursor file: path <path>, value <value>

    SQLSTATE 22P02 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "MALFORMED_CURSOR_FILE"
    sqlstate: ClassVar[str] = "22P02"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class MalformedDuration(UsageError):
    """MALFORMED_DURATION: malformed duration: value <value>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "MALFORMED_DURATION"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class MalformedPipelineStatement(UsageError):
    """MALFORMED_PIPELINE_STATEMENT: malformed pipeline statement: value <value>: <cause>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "MALFORMED_PIPELINE_STATEMENT"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class MalformedPoint(UsageError):
    """MALFORMED_POINT: malformed point: value <value>[, point <point>][: <cause>]

    SQLSTATE 22007 · usage · never retried · HTTP 400.
    Subconditions: REF_POINT, CHANGE_FEED_START.
    """

    name: ClassVar[str] = "MALFORMED_POINT"
    sqlstate: ClassVar[str] = "22007"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class MalformedUiRequest(UsageError):
    """MALFORMED_UI_REQUEST: malformed ui request: value <value>: <cause>

    SQLSTATE 22032 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "MALFORMED_UI_REQUEST"
    sqlstate: ClassVar[str] = "22032"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class MergeCardinalityViolation(ConflictError):
    """MERGE_CARDINALITY_VIOLATION: merge cardinality violation: table <table>

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    """

    name: ClassVar[str] = "MERGE_CARDINALITY_VIOLATION"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class MergeCheckRefused(ConflictError):
    """MERGE_CHECK_REFUSED: merge check refused: rule <rule>, reason <reason>

    SQLSTATE 40001 · conflict · never retried · HTTP 409.
    """

    name: ClassVar[str] = "MERGE_CHECK_REFUSED"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class MergeDeletionVectorConflict(ConflictError):
    """MERGE_DELETION_VECTOR_CONFLICT: merge deletion vector <deletion_vector> conflict[, scope <scope>]

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    Subconditions: MISSING_MERGED_VECTOR, INCOMPLETE_MERGED_VECTOR, RETRIES_EXHAUSTED.
    """

    name: ClassVar[str] = "MERGE_DELETION_VECTOR_CONFLICT"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("MRG-5", "MRG-8")


class MergeFileConflict(ConflictError):
    """MERGE_FILE_CONFLICT: merge file <file> conflict[, scope <scope>]

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    Subconditions: REMOVED_ON_BOTH_SIDES, REMOVED_AND_DELETED.
    """

    name: ClassVar[str] = "MERGE_FILE_CONFLICT"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("MRG-2", "MRG-5", "MRG-8")


class MergeNamespaceConflict(ConflictError):
    """MERGE_NAMESPACE_CONFLICT: merge namespace conflict: schema <schema>[, scope <scope>]

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    """

    name: ClassVar[str] = "MERGE_NAMESPACE_CONFLICT"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("MRG-3", "MRG-8")


class MergeNamespaceViolation(UsageError):
    """MERGE_NAMESPACE_VIOLATION: merge namespace violation: schema <schema>[, problems <problems>][, scope <scope>][, seq <seq>][, table <table>]

    SQLSTATE 23000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "MERGE_NAMESPACE_VIOLATION"
    sqlstate: ClassVar[str] = "23000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("MRG-8", "NS-2")


class MergeTableDefinitionConflict(ConflictError):
    """MERGE_TABLE_DEFINITION_CONFLICT: merge table <table> definition conflict[, part <part>][, scope <scope>]

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    """

    name: ClassVar[str] = "MERGE_TABLE_DEFINITION_CONFLICT"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("MRG-3", "MRG-8")


class MergeTableDropConflict(ConflictError):
    """MERGE_TABLE_DROP_CONFLICT: merge table <table> drop conflict[, path <path>][, parent <parent>]

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    """

    name: ClassVar[str] = "MERGE_TABLE_DROP_CONFLICT"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("MRG-1",)


class MergeTableNameConflict(ConflictError):
    """MERGE_TABLE_NAME_CONFLICT: merge table <table> name conflict[, scope <scope>]

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    """

    name: ClassVar[str] = "MERGE_TABLE_NAME_CONFLICT"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("MRG-3", "MRG-8")


class MergeTableViolation(ConflictError):
    """MERGE_TABLE_VIOLATION: merge table <table> violation: problems <problems>[, scope <scope>]

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    """

    name: ClassVar[str] = "MERGE_TABLE_VIOLATION"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("MRG-3", "MRG-8")


class MissingColumnDefault(UsageError):
    """MISSING_COLUMN_DEFAULT: missing column default: table <table>[, column <column>][, type <type>]

    SQLSTATE 23502 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "MISSING_COLUMN_DEFAULT"
    sqlstate: ClassVar[str] = "23502"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("TYP-5",)


class MissingCsvHeader(UsageError):
    """MISSING_CSV_HEADER: missing csv header: table <table>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "MISSING_CSV_HEADER"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class MissingEngineVariable(MetaLakeError):
    """MISSING_ENGINE_VARIABLE: missing engine <engine> variable[, variable <variable>][, usage <usage>]

    SQLSTATE F0000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "MISSING_ENGINE_VARIABLE"
    sqlstate: ClassVar[str] = "F0000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class MissingIcebergServerStopCredential(MetaLakeError):
    """MISSING_ICEBERG_SERVER_STOP_CREDENTIAL: missing iceberg server <server> stop credential[, variable <variable>]

    SQLSTATE F0000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "MISSING_ICEBERG_SERVER_STOP_CREDENTIAL"
    sqlstate: ClassVar[str] = "F0000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class MissingPipelineStatement(UsageError):
    """MISSING_PIPELINE_STATEMENT: missing pipeline <pipeline> statement

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "MISSING_PIPELINE_STATEMENT"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class MissingRegisterSource(UsageError):
    """MISSING_REGISTER_SOURCE: missing register source: table <table>, ref <ref>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: TABLE_NOT_FOUND, NO_SOURCE.
    """

    name: ClassVar[str] = "MISSING_REGISTER_SOURCE"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class MissingRegisterTable(UsageError):
    """MISSING_REGISTER_TABLE: missing register table[, ref <ref>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "MISSING_REGISTER_TABLE"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class MissingRetentionCriterion(UsageError):
    """MISSING_RETENTION_CRITERION: missing retention criterion: ref <ref>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "MISSING_RETENTION_CRITERION"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class MissingRowKey(UsageError):
    """MISSING_ROW_KEY: missing row key: table <table>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "MISSING_ROW_KEY"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class MissingRowPositionColumns(UsageError):
    """MISSING_ROW_POSITION_COLUMNS: missing row position columns: table <table>[, column <column>]

    SQLSTATE 42704 · usage · never retried · HTTP 404.
    """

    name: ClassVar[str] = "MISSING_ROW_POSITION_COLUMNS"
    sqlstate: ClassVar[str] = "42704"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"


class MissingStatement(UsageError):
    """MISSING_STATEMENT: missing statement

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: EMPTY_TEXT, NO_SOURCE.
    """

    name: ClassVar[str] = "MISSING_STATEMENT"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class MissingTableList(UsageError):
    """MISSING_TABLE_LIST: missing table list: ref <ref>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "MISSING_TABLE_LIST"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class MissingTableLocation(UsageError):
    """MISSING_TABLE_LOCATION: missing table location: ref <ref>[, table <table>]

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "MISSING_TABLE_LOCATION"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class MissingViewfsFallback(MetaLakeError):
    """MISSING_VIEWFS_FALLBACK: missing viewfs fallback: path <path>, value <value>, storage <storage>

    SQLSTATE F0000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "MISSING_VIEWFS_FALLBACK"
    sqlstate: ClassVar[str] = "F0000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class MissingWarehouse(UsageError):
    """MISSING_WAREHOUSE: missing warehouse[, lake <lake>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "MISSING_WAREHOUSE"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class NamespaceNotEmpty(UsageError):
    """NAMESPACE_NOT_EMPTY: namespace not empty: schema <schema>

    SQLSTATE 2BP01 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "NAMESPACE_NOT_EMPTY"
    sqlstate: ClassVar[str] = "2BP01"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("NS-3",)


class NamespaceStateMismatch(UsageError):
    """NAMESPACE_STATE_MISMATCH: namespace <namespace> state mismatch: value <value>, expected <expected>[, table <table>]

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    Subconditions: ALREADY_EXISTS, NOT_FOUND, DROPPED.
    """

    name: ClassVar[str] = "NAMESPACE_STATE_MISMATCH"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("NS-2",)


class NameMappingNotFound(UsageError):
    """NAME_MAPPING_NOT_FOUND: name mapping not found: table <table>, ref <ref>

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "NAME_MAPPING_NOT_FOUND"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class NotebookStartFailed(MetaLakeError):
    """NOTEBOOK_START_FAILED: notebook start failed[, exit code <exit_code>][, wait <wait>][, path <path>][: <cause>]

    SQLSTATE 58000 · failed · never retried · HTTP 500 · boundary.
    Subconditions: PYTHON_NOT_FOUND, SPAWN_FAILED, UI_ENDING, EXITED, TIMEOUT.
    """

    name: ClassVar[str] = "NOTEBOOK_START_FAILED"
    sqlstate: ClassVar[str] = "58000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class NotebookUnavailable(UnknownOutcomeError):
    """NOTEBOOK_UNAVAILABLE: notebook unavailable[: <cause>]

    SQLSTATE 08001 · unknown · retry the call · HTTP 503 · boundary.
    Subconditions: NOT_RUNNING, CONNECTION_FAILED, NO_RESPONSE.
    """

    name: ClassVar[str] = "NOTEBOOK_UNAVAILABLE"
    sqlstate: ClassVar[str] = "08001"
    retry: ClassVar[str] = "call"
    http: ClassVar[int] = 503
    class_: ClassVar[str] = "boundary"


class NotNullViolation(UsageError):
    """NOT_NULL_VIOLATION: not null violation: column <column>

    SQLSTATE 23502 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "NOT_NULL_VIOLATION"
    sqlstate: ClassVar[str] = "23502"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class NumericOverflow(UsageError):
    """NUMERIC_OVERFLOW: numeric overflow[, value <value>][, type <type>][: <cause>]

    SQLSTATE 22003 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "NUMERIC_OVERFLOW"
    sqlstate: ClassVar[str] = "22003"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class ParentRefNotFound(UsageError):
    """PARENT_REF_NOT_FOUND: parent ref <ref> not found: parent <parent>

    SQLSTATE 42704 · usage · never retried · HTTP 404.
    """

    name: ClassVar[str] = "PARENT_REF_NOT_FOUND"
    sqlstate: ClassVar[str] = "42704"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("BR-1",)


class ParquetReadFailed(MetaLakeError):
    """PARQUET_READ_FAILED: parquet read failed: value <value>: <cause>

    SQLSTATE XX001 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "PARQUET_READ_FAILED"
    sqlstate: ClassVar[str] = "XX001"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class ParquetWriteFailed(MetaLakeError):
    """PARQUET_WRITE_FAILED: parquet write failed[, value <value>]: <cause>

    SQLSTATE XX001 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "PARQUET_WRITE_FAILED"
    sqlstate: ClassVar[str] = "XX001"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class PartitionFieldAlreadyExists(UsageError):
    """PARTITION_FIELD_ALREADY_EXISTS: partition field <partition_field> already exists: table <table>

    SQLSTATE 42710 · usage · never retried · HTTP 400.
    Subconditions: PARTITION_FIELD, COLUMN_NAME.
    """

    name: ClassVar[str] = "PARTITION_FIELD_ALREADY_EXISTS"
    sqlstate: ClassVar[str] = "42710"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class PartitionFieldNotFound(UsageError):
    """PARTITION_FIELD_NOT_FOUND: partition field <partition_field> not found: table <table>[, column <column>][, field <field>][: <cause>]

    SQLSTATE 42704 · usage · never retried · HTTP 404.
    """

    name: ClassVar[str] = "PARTITION_FIELD_NOT_FOUND"
    sqlstate: ClassVar[str] = "42704"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"


class PermissionDenied(UsageError):
    """PERMISSION_DENIED: permission denied[: <cause>]

    SQLSTATE 42501 · usage · never retried · HTTP 403.
    """

    name: ClassVar[str] = "PERMISSION_DENIED"
    sqlstate: ClassVar[str] = "42501"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 403
    class_: ClassVar[str] = "condition"


class PipelineAlreadyExists(UsageError):
    """PIPELINE_ALREADY_EXISTS: pipeline <pipeline> already exists

    SQLSTATE 42710 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "PIPELINE_ALREADY_EXISTS"
    sqlstate: ClassVar[str] = "42710"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class PipelineEngineFailed(MetaLakeError):
    """PIPELINE_ENGINE_FAILED: pipeline engine failed[, part <part>][, column <column>][, type <type>][: <cause>]

    SQLSTATE 58M05 · failed · never retried · HTTP 500 · boundary.
    Subconditions: CONTROLLER_GONE, MISSING_COLUMN, NO_START_TIME, UNEXPECTED_SCHEMA.
    """

    name: ClassVar[str] = "PIPELINE_ENGINE_FAILED"
    sqlstate: ClassVar[str] = "58M05"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class PipelineHostMismatch(UsageError):
    """PIPELINE_HOST_MISMATCH: pipeline <pipeline> host mismatch: host <host>, expected <expected>

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "PIPELINE_HOST_MISMATCH"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class PipelineLockNotAvailable(UsageError):
    """PIPELINE_LOCK_NOT_AVAILABLE: pipeline <pipeline> lock not available[, host <host>][: <cause>]

    SQLSTATE 55P03 · usage · retry the call · HTTP 409.
    """

    name: ClassVar[str] = "PIPELINE_LOCK_NOT_AVAILABLE"
    sqlstate: ClassVar[str] = "55P03"
    retry: ClassVar[str] = "call"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class PipelineNotFound(UsageError):
    """PIPELINE_NOT_FOUND: pipeline <pipeline> not found

    SQLSTATE 42704 · usage · never retried · HTTP 404.
    """

    name: ClassVar[str] = "PIPELINE_NOT_FOUND"
    sqlstate: ClassVar[str] = "42704"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"


class PipelineRecordWriteFailed(MetaLakeError):
    """PIPELINE_RECORD_WRITE_FAILED: pipeline <pipeline> record write failed: <cause>

    SQLSTATE 58030 · failed · retry the call · HTTP 500.
    """

    name: ClassVar[str] = "PIPELINE_RECORD_WRITE_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "call"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class PipelineRunnerCommandFailed(MetaLakeError):
    """PIPELINE_RUNNER_COMMAND_FAILED: pipeline runner command failed[, action <action>]: <cause>

    SQLSTATE 58030 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "PIPELINE_RUNNER_COMMAND_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class PipelineRunnerNotFound(MetaLakeError):
    """PIPELINE_RUNNER_NOT_FOUND: pipeline <pipeline> runner not found[, variable <variable>]

    SQLSTATE 42704 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "PIPELINE_RUNNER_NOT_FOUND"
    sqlstate: ClassVar[str] = "42704"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class PipelineRunnerStartFailed(MetaLakeError):
    """PIPELINE_RUNNER_START_FAILED: pipeline runner start failed[, binary <binary>]: <cause>

    SQLSTATE 58M03 · failed · never retried · HTTP 500.
    Subconditions: PROCESS, CONTAINER, CONTAINER_COMMAND, CONTAINER_EXITED.
    """

    name: ClassVar[str] = "PIPELINE_RUNNER_START_FAILED"
    sqlstate: ClassVar[str] = "58M03"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class PipelineRunnerStopFailed(MetaLakeError):
    """PIPELINE_RUNNER_STOP_FAILED: pipeline runner stop failed: <cause>

    SQLSTATE 58M03 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "PIPELINE_RUNNER_STOP_FAILED"
    sqlstate: ClassVar[str] = "58M03"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class PipelineTargetNotEmpty(UsageError):
    """PIPELINE_TARGET_NOT_EMPTY: pipeline target not empty: table <table>, path <path>

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "PIPELINE_TARGET_NOT_EMPTY"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class PlanVersionMismatch(MetaLakeError):
    """PLAN_VERSION_MISMATCH: plan version mismatch: value <value>, expected <expected>

    SQLSTATE 0A000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "PLAN_VERSION_MISMATCH"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class PointExpired(UsageError):
    """POINT_EXPIRED: point expired: ref <ref>[, point <point>][, table <table>][, position <position>][, expected <expected>][, after <after>][, until <until>][, seq <seq>]

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    Subconditions: TIME_TRAVEL, CURSOR, CHANGE_FEED_RANGE.
    """

    name: ClassVar[str] = "POINT_EXPIRED"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("CHG-2", "CHG-3", "TT-3")


class PostgresBinaryRunFailed(MetaLakeError):
    """POSTGRES_BINARY_RUN_FAILED: postgres binary run failed[, exit code <exit_code>][, wait <wait>][: <cause>]

    SQLSTATE 58030 · failed · never retried · HTTP 500 · boundary.
    Subconditions: TIMEOUT, EXITED, MALFORMED_PID_FILE.
    """

    name: ClassVar[str] = "POSTGRES_BINARY_RUN_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class PostgresBinaryVersionMismatch(MetaLakeError):
    """POSTGRES_BINARY_VERSION_MISMATCH: postgres binary version mismatch: path <path>, found <found>, expected <expected>

    SQLSTATE 0A000 · failed · never retried · HTTP 500.
    Subconditions: OTHER_MAJOR, UNREADABLE.
    """

    name: ClassVar[str] = "POSTGRES_BINARY_VERSION_MISMATCH"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class PostgresConnectionLost(UnknownOutcomeError):
    """POSTGRES_CONNECTION_LOST: postgres connection lost: <cause>

    SQLSTATE 08006 · unknown · never retried · HTTP 503 · boundary.
    """

    name: ClassVar[str] = "POSTGRES_CONNECTION_LOST"
    sqlstate: ClassVar[str] = "08006"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 503
    class_: ClassVar[str] = "boundary"


class PostgresConnectionStringParseFailed(MetaLakeError):
    """POSTGRES_CONNECTION_STRING_PARSE_FAILED: postgres connection string parse failed: <cause>

    SQLSTATE F0000 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "POSTGRES_CONNECTION_STRING_PARSE_FAILED"
    sqlstate: ClassVar[str] = "F0000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class PostgresConnectFailed(MetaLakeError):
    """POSTGRES_CONNECT_FAILED: postgres connect failed: <cause>

    SQLSTATE 08006 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "POSTGRES_CONNECT_FAILED"
    sqlstate: ClassVar[str] = "08006"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class PostgresError(MetaLakeError):
    """POSTGRES_ERROR: postgres error <postgres_sqlstate>[, rule <rule>]: <cause>

    SQLSTATE 58M06 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "POSTGRES_ERROR"
    sqlstate: ClassVar[str] = "58M06"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class PostgresPoolTimeout(UnknownOutcomeError):
    """POSTGRES_POOL_TIMEOUT: postgres <postgres> pool timeout: max <max>, wait <wait>

    SQLSTATE 08006 · unknown · retry the call · HTTP 503.
    """

    name: ClassVar[str] = "POSTGRES_POOL_TIMEOUT"
    sqlstate: ClassVar[str] = "08006"
    retry: ClassVar[str] = "call"
    http: ClassVar[int] = 503
    class_: ClassVar[str] = "condition"


class PostgresSerializationFailed(ConflictError):
    """POSTGRES_SERIALIZATION_FAILED: postgres serialization failed <postgres_sqlstate>[, rule <rule>]: <cause>

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409 · boundary.
    """

    name: ClassVar[str] = "POSTGRES_SERIALIZATION_FAILED"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "boundary"


class PostgresTlsSetupFailed(MetaLakeError):
    """POSTGRES_TLS_SETUP_FAILED: postgres tls setup failed: <cause>

    SQLSTATE 08006 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "POSTGRES_TLS_SETUP_FAILED"
    sqlstate: ClassVar[str] = "08006"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class PreparedStatementNotFound(UsageError):
    """PREPARED_STATEMENT_NOT_FOUND: prepared statement not found[, value <value>][: <cause>]

    SQLSTATE 26000 · usage · never retried · HTTP 404.
    """

    name: ClassVar[str] = "PREPARED_STATEMENT_NOT_FOUND"
    sqlstate: ClassVar[str] = "26000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"


class ProtocolVersionMismatch(MetaLakeError):
    """PROTOCOL_VERSION_MISMATCH: protocol version mismatch: action <action>, value <value>[, protocol version <protocol_version>]

    SQLSTATE 0A000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "PROTOCOL_VERSION_MISMATCH"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("LAY-3",)


class PythonExceptionBuildFailed(MetaLakeError):
    """PYTHON_EXCEPTION_BUILD_FAILED: python exception build failed: <cause>

    SQLSTATE 58000 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "PYTHON_EXCEPTION_BUILD_FAILED"
    sqlstate: ClassVar[str] = "58000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class PythonLibraryNotInstalled(MetaLakeError):
    """PYTHON_LIBRARY_NOT_INSTALLED: python library <library> not installed[, operation <operation>][, extra <extra>][, expected <expected>][, value <value>]

    SQLSTATE 0A000 · failed · never retried · HTTP 500.
    Subconditions: MISSING, TOO_OLD.
    """

    name: ClassVar[str] = "PYTHON_LIBRARY_NOT_INSTALLED"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class RefAlreadyExists(UsageError):
    """REF_ALREADY_EXISTS: ref already exists[, ref <ref>][, kind <kind>][: <cause>]

    SQLSTATE 42710 · usage · never retried · HTTP 409.
    Subconditions: DELETED.
    """

    name: ClassVar[str] = "REF_ALREADY_EXISTS"
    sqlstate: ClassVar[str] = "42710"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class RefDropNotConfirmed(UsageError):
    """REF_DROP_NOT_CONFIRMED: ref <ref> drop not confirmed[, kind <kind>]

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    Subconditions: SQL, CLI.
    """

    name: ClassVar[str] = "REF_DROP_NOT_CONFIRMED"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class RefNotFound(UsageError):
    """REF_NOT_FOUND: ref <ref> not found[, kind <kind>][, from <from>]

    SQLSTATE 42704 · usage · never retried · HTTP 404.
    Subconditions: ICEBERG_SERVER, SESSION.
    """

    name: ClassVar[str] = "REF_NOT_FOUND"
    sqlstate: ClassVar[str] = "42704"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"


class RefReadOnly(UsageError):
    """REF_READ_ONLY: ref <ref> read only[, kind <kind>]

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    Subconditions: TAG, PAST_POINT.
    """

    name: ClassVar[str] = "REF_READ_ONLY"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class RefStartNotRetained(UsageError):
    """REF_START_NOT_RETAINED: ref <ref> start not retained: point <point>, parent <parent>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "REF_START_NOT_RETAINED"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("RET-6",)


class RegisterFilesNotFound(MetaLakeError):
    """REGISTER_FILES_NOT_FOUND: register files not found: path <path>

    SQLSTATE 58P01 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "REGISTER_FILES_NOT_FOUND"
    sqlstate: ClassVar[str] = "58P01"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class RegisterPartitionConflict(ConflictError):
    """REGISTER_PARTITION_CONFLICT: register partition conflict: table <table>, expected <expected>, value <value>, partition field <partition_field>

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    """

    name: ClassVar[str] = "REGISTER_PARTITION_CONFLICT"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class RemotePathAlreadyExists(UsageError):
    """REMOTE_PATH_ALREADY_EXISTS: remote path <remote_path> already exists[, url <url>]

    SQLSTATE 42710 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "REMOTE_PATH_ALREADY_EXISTS"
    sqlstate: ClassVar[str] = "42710"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("RP-1",)


class RemotePathCredentialUnresolved(MetaLakeError):
    """REMOTE_PATH_CREDENTIAL_UNRESOLVED: remote path credential <credential> unresolved: url <url>[: <cause>]

    SQLSTATE 28000 · failed · never retried · HTTP 500.
    Subconditions: NOT_FOUND, FAILED.
    """

    name: ClassVar[str] = "REMOTE_PATH_CREDENTIAL_UNRESOLVED"
    sqlstate: ClassVar[str] = "28000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class RemotePathInUse(UsageError):
    """REMOTE_PATH_IN_USE: remote path <remote_path> in use: url <url>[, path <path>]

    SQLSTATE 2BP01 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "REMOTE_PATH_IN_USE"
    sqlstate: ClassVar[str] = "2BP01"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("RP-5",)


class RemotePathNotFound(UsageError):
    """REMOTE_PATH_NOT_FOUND: remote path <remote_path> not found

    SQLSTATE 42704 · usage · never retried · HTTP 404.
    """

    name: ClassVar[str] = "REMOTE_PATH_NOT_FOUND"
    sqlstate: ClassVar[str] = "42704"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("RP-5",)


class RemotePathOverlap(UsageError):
    """REMOTE_PATH_OVERLAP: remote path <remote_path> overlap: url <url>, prefix <prefix>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: REMOTE_PATH, WAREHOUSE, TABLE_LOCATION.
    """

    name: ClassVar[str] = "REMOTE_PATH_OVERLAP"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("RP-2",)


class RemotePathReadOnly(UsageError):
    """REMOTE_PATH_READ_ONLY: remote path read only: url <url>

    SQLSTATE 25006 · usage · never retried · HTTP 403.
    """

    name: ClassVar[str] = "REMOTE_PATH_READ_ONLY"
    sqlstate: ClassVar[str] = "25006"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 403
    class_: ClassVar[str] = "condition"


class ResourcesExhausted(MetaLakeError):
    """RESOURCES_EXHAUSTED: resources exhausted[: <cause>]

    SQLSTATE 53000 · failed · retry the call · HTTP 503.
    """

    name: ClassVar[str] = "RESOURCES_EXHAUSTED"
    sqlstate: ClassVar[str] = "53000"
    retry: ClassVar[str] = "call"
    http: ClassVar[int] = 503
    class_: ClassVar[str] = "condition"


class RetentionOutOfRange(UsageError):
    """RETENTION_OUT_OF_RANGE: retention out of range: value <value>, expected <expected>, count <count>[, kind <kind>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "RETENTION_OUT_OF_RANGE"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class RowKeyViolation(UsageError):
    """ROW_KEY_VIOLATION: row <row> key violation[, key <key>][, ref <ref>]

    SQLSTATE 23000 · usage · never retried · HTTP 400.
    Subconditions: NULLS, DUPLICATES.
    """

    name: ClassVar[str] = "ROW_KEY_VIOLATION"
    sqlstate: ClassVar[str] = "23000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class RowPositionOutOfRange(UsageError):
    """ROW_POSITION_OUT_OF_RANGE: row position out of range: max <max>, row position <row_position>[, file <file>][, path <path>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    Subconditions: NEGATIVE.
    """

    name: ClassVar[str] = "ROW_POSITION_OUT_OF_RANGE"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class SchemaNotFound(UsageError):
    """SCHEMA_NOT_FOUND: schema <schema> not found[, ref <ref>]

    SQLSTATE 3F000 · usage · never retried · HTTP 404.
    """

    name: ClassVar[str] = "SCHEMA_NOT_FOUND"
    sqlstate: ClassVar[str] = "3F000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"


class SchemaTablesNotRegistered(UsageError):
    """SCHEMA_TABLES_NOT_REGISTERED: schema <schema> tables not registered: count <count>, tables <tables>[, total <total>]

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "SCHEMA_TABLES_NOT_REGISTERED"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class SequenceOutOfRange(UsageError):
    """SEQUENCE_OUT_OF_RANGE: sequence out of range: table <table>, seq <seq>, stable <stable>, value <value>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "SEQUENCE_OUT_OF_RANGE"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class SessionOptionNotFound(UsageError):
    """SESSION_OPTION_NOT_FOUND: session option <option> not found

    SQLSTATE 42704 · usage · never retried · HTTP 404.
    """

    name: ClassVar[str] = "SESSION_OPTION_NOT_FOUND"
    sqlstate: ClassVar[str] = "42704"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"


class SessionPointReadOnly(UsageError):
    """SESSION_POINT_READ_ONLY: session <session> point read only: operation <operation>, ref <ref>

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "SESSION_POINT_READ_ONLY"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class StaleCommitFile(UsageError):
    """STALE_COMMIT_FILE: stale commit file[, value <value>][, expected <expected>][, path <path>][, expires at <expires_at>]

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    Subconditions: INTENT_EXPIRED, QUEUED_FOR_DELETION.
    """

    name: ClassVar[str] = "STALE_COMMIT_FILE"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("RET-7", "RET-8")


class StaleIdempotencyVersion(UsageError):
    """STALE_IDEMPOTENCY_VERSION: stale idempotency version: value <value>, highest <highest>[, column <column>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "STALE_IDEMPOTENCY_VERSION"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class StatementFileReadFailed(MetaLakeError):
    """STATEMENT_FILE_READ_FAILED: statement file read failed: file <file>: <cause>

    SQLSTATE 58030 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "STATEMENT_FILE_READ_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class StorageListingFileNotFound(MetaLakeError):
    """STORAGE_LISTING_FILE_NOT_FOUND: storage listing file not found: path <path>, prefixes <prefixes>

    SQLSTATE 58P01 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "STORAGE_LISTING_FILE_NOT_FOUND"
    sqlstate: ClassVar[str] = "58P01"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class StorageListFailed(MetaLakeError):
    """STORAGE_LIST_FAILED: storage list failed: <cause>

    SQLSTATE 58030 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "STORAGE_LIST_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class StorageObjectNotFound(MetaLakeError):
    """STORAGE_OBJECT_NOT_FOUND: storage object not found: path <path>

    SQLSTATE 58P01 · failed · never retried · HTTP 404 · boundary.
    """

    name: ClassVar[str] = "STORAGE_OBJECT_NOT_FOUND"
    sqlstate: ClassVar[str] = "58P01"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "boundary"


class StoragePathParseFailed(MetaLakeError):
    """STORAGE_PATH_PARSE_FAILED: storage path parse failed: url <url>: <cause>

    SQLSTATE 58030 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "STORAGE_PATH_PARSE_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class StorageReadFailed(MetaLakeError):
    """STORAGE_READ_FAILED: storage read failed[, path <path>]: <cause>

    SQLSTATE 58030 · failed · retry the call · HTTP 503 · boundary.
    """

    name: ClassVar[str] = "STORAGE_READ_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "call"
    http: ClassVar[int] = 503
    class_: ClassVar[str] = "boundary"


class StorageWriteFailed(MetaLakeError):
    """STORAGE_WRITE_FAILED: storage write failed[, path <path>]: <cause>

    SQLSTATE 58030 · failed · retry the call · HTTP 503 · boundary.
    """

    name: ClassVar[str] = "STORAGE_WRITE_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "call"
    http: ClassVar[int] = 503
    class_: ClassVar[str] = "boundary"


class TableAlreadyExists(UsageError):
    """TABLE_ALREADY_EXISTS: table <table> already exists[, ref <ref>][, operation <operation>]

    SQLSTATE 42P07 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "TABLE_ALREADY_EXISTS"
    sqlstate: ClassVar[str] = "42P07"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("TBL-1",)


class TableNotFound(UsageError):
    """TABLE_NOT_FOUND: table <table> not found[, ref <ref>][, namespace <namespace>][, pipeline <pipeline>][, seq <seq>][, tables <tables>]

    SQLSTATE 42P01 · usage · never retried · HTTP 404.
    Subconditions: AT_SEQUENCE, IN_ANY_BRANCH, AT_STATEMENT_START, IN_TABLE_LIST.
    """

    name: ClassVar[str] = "TABLE_NOT_FOUND"
    sqlstate: ClassVar[str] = "42P01"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"


class TableSnapshotConflict(ConflictError):
    """TABLE_SNAPSHOT_CONFLICT: table <table> snapshot conflict

    SQLSTATE 40001 · conflict · retry the transaction · HTTP 409.
    """

    name: ClassVar[str] = "TABLE_SNAPSHOT_CONFLICT"
    sqlstate: ClassVar[str] = "40001"
    retry: ClassVar[str] = "transaction"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("CMT-6",)


class TableSnapshotNotFound(UsageError):
    """TABLE_SNAPSHOT_NOT_FOUND: table <table> snapshot not found: ref <ref>[, point <point>][, seq <seq>][, time <time>]

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    Subconditions: NO_SNAPSHOT, BEFORE_CREATION.
    """

    name: ClassVar[str] = "TABLE_SNAPSHOT_NOT_FOUND"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class TimestampOutOfRange(UsageError):
    """TIMESTAMP_OUT_OF_RANGE: timestamp out of range: seq <seq>

    SQLSTATE 22008 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "TIMESTAMP_OUT_OF_RANGE"
    sqlstate: ClassVar[str] = "22008"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class TimeNotStable(UsageError):
    """TIME_NOT_STABLE: time <time> not stable[, ref <ref>]

    SQLSTATE 55M01 · usage · retry the call · HTTP 409.
    """

    name: ClassVar[str] = "TIME_NOT_STABLE"
    sqlstate: ClassVar[str] = "55M01"
    retry: ClassVar[str] = "call"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("TT-3",)


class UiAccessDenied(UsageError):
    """UI_ACCESS_DENIED: ui <ui> access denied[, host <host>]

    SQLSTATE 28000 · usage · never retried · HTTP 403.
    Subconditions: UNEXPECTED_HOST, MISSING_CREDENTIAL, ORIGIN.
    """

    name: ClassVar[str] = "UI_ACCESS_DENIED"
    sqlstate: ClassVar[str] = "28000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 403
    class_: ClassVar[str] = "condition"


class UiCredentialReadFailed(MetaLakeError):
    """UI_CREDENTIAL_READ_FAILED: ui credential read failed: <cause>

    SQLSTATE 58000 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "UI_CREDENTIAL_READ_FAILED"
    sqlstate: ClassVar[str] = "58000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class UiLakeNotConfigured(UsageError):
    """UI_LAKE_NOT_CONFIGURED: ui lake <lake> not configured

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "UI_LAKE_NOT_CONFIGURED"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class UiPortInUse(UsageError):
    """UI_PORT_IN_USE: ui <ui> port in use: port <port>

    SQLSTATE 55006 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "UI_PORT_IN_USE"
    sqlstate: ClassVar[str] = "55006"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class UiQueryParseFailed(UsageError):
    """UI_QUERY_PARSE_FAILED: ui query parse failed: <cause>

    SQLSTATE 58000 · usage · never retried · HTTP 400 · boundary.
    """

    name: ClassVar[str] = "UI_QUERY_PARSE_FAILED"
    sqlstate: ClassVar[str] = "58000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "boundary"


class UiRouteNotFound(UsageError):
    """UI_ROUTE_NOT_FOUND: ui route not found: path <path>

    SQLSTATE 58P01 · usage · never retried · HTTP 404.
    """

    name: ClassVar[str] = "UI_ROUTE_NOT_FOUND"
    sqlstate: ClassVar[str] = "58P01"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"


class UiStartFailed(MetaLakeError):
    """UI_START_FAILED: ui start failed: <cause>

    SQLSTATE 58030 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "UI_START_FAILED"
    sqlstate: ClassVar[str] = "58030"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class UnexpectedConnectionStringCredential(UsageError):
    """UNEXPECTED_CONNECTION_STRING_CREDENTIAL: unexpected connection string credential: value <value>

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "UNEXPECTED_CONNECTION_STRING_CREDENTIAL"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class UnexpectedEngineOption(UsageError):
    """UNEXPECTED_ENGINE_OPTION: unexpected engine option: value <value>[, engine type <engine_type>][, field <field>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNEXPECTED_ENGINE_OPTION"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnexpectedEngineUrlPart(UsageError):
    """UNEXPECTED_ENGINE_URL_PART: unexpected engine url part: value <value>[, engine type <engine_type>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNEXPECTED_ENGINE_URL_PART"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnknownCondition(MetaLakeError):
    """UNKNOWN_CONDITION: unknown condition <condition_name>[: <cause>]

    SQLSTATE 58M07 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "UNKNOWN_CONDITION"
    sqlstate: ClassVar[str] = "58M07"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class UnsupportedArrowType(UsageError):
    """UNSUPPORTED_ARROW_TYPE: unsupported arrow type <type>[, column <column>][, value <value>][: <cause>]

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_ARROW_TYPE"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedChangeFeedColumnChange(UsageError):
    """UNSUPPORTED_CHANGE_FEED_COLUMN_CHANGE: unsupported change feed column change: table <table>[, seq <seq>][, path <path>][, position <position>][, problems <problems>]

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    Subconditions: CSV_OUTPUT, NOT_ADDITIVE.
    """

    name: ClassVar[str] = "UNSUPPORTED_CHANGE_FEED_COLUMN_CHANGE"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedChangeFeedOnChildBranch(UsageError):
    """UNSUPPORTED_CHANGE_FEED_ON_CHILD_BRANCH: unsupported change feed on child branch: ref <ref>

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_CHANGE_FEED_ON_CHILD_BRANCH"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedCreateCatalog(UsageError):
    """UNSUPPORTED_CREATE_CATALOG: unsupported create catalog <catalog>

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_CREATE_CATALOG"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedDistributedRowPositions(UsageError):
    """UNSUPPORTED_DISTRIBUTED_ROW_POSITIONS: unsupported distributed row positions[, statement <statement>]

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_DISTRIBUTED_ROW_POSITIONS"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedEnginePoint(UsageError):
    """UNSUPPORTED_ENGINE_POINT: unsupported engine point: engine <engine>, ref <ref>

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_ENGINE_POINT"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedEngineStorage(UsageError):
    """UNSUPPORTED_ENGINE_STORAGE: unsupported engine <engine> storage: warehouse <warehouse>

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_ENGINE_STORAGE"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedFork(UsageError):
    """UNSUPPORTED_FORK: unsupported fork[, lake <lake>]

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_FORK"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedFormatVersion(MetaLakeError):
    """UNSUPPORTED_FORMAT_VERSION: unsupported format version: catalog <catalog>[, format version <format_version>][, known <known>][, value <value>]

    SQLSTATE 0A000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "UNSUPPORTED_FORMAT_VERSION"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("LAY-3",)


class UnsupportedInsertReplace(UsageError):
    """UNSUPPORTED_INSERT_REPLACE: unsupported insert replace: operation <operation>, table <table>

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_INSERT_REPLACE"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedMultipleStatements(UsageError):
    """UNSUPPORTED_MULTIPLE_STATEMENTS: unsupported multiple statements: count <count>

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_MULTIPLE_STATEMENTS"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedOrcLayout(UsageError):
    """UNSUPPORTED_ORC_LAYOUT: unsupported orc layout: path <path>

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    Subconditions: HIVE_ACID, SUBDIRECTORIES.
    """

    name: ClassVar[str] = "UNSUPPORTED_ORC_LAYOUT"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedPartitionedWriteOnCreate(UsageError):
    """UNSUPPORTED_PARTITIONED_WRITE_ON_CREATE: unsupported partitioned write on create: table <table>

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_PARTITIONED_WRITE_ON_CREATE"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedPartitionSourceType(UsageError):
    """UNSUPPORTED_PARTITION_SOURCE_TYPE: unsupported partition source type: partition field <partition_field>, column <column>, type <type>

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_PARTITION_SOURCE_TYPE"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedPipelineColumnType(UsageError):
    """UNSUPPORTED_PIPELINE_COLUMN_TYPE: unsupported pipeline column <column> type: path <path>[, table <table>]: <cause>

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_PIPELINE_COLUMN_TYPE"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedPipelineOnLocalPostgres(MetaLakeError):
    """UNSUPPORTED_PIPELINE_ON_LOCAL_POSTGRES: unsupported pipeline <pipeline> on local postgres[, variable <variable>]

    SQLSTATE 0A000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "UNSUPPORTED_PIPELINE_ON_LOCAL_POSTGRES"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class UnsupportedPipelineParallelismChange(UsageError):
    """UNSUPPORTED_PIPELINE_PARALLELISM_CHANGE: unsupported pipeline parallelism change: table <table>, value <value>, expected <expected>

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_PIPELINE_PARALLELISM_CHANGE"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedPipelineRunnerPlatform(MetaLakeError):
    """UNSUPPORTED_PIPELINE_RUNNER_PLATFORM: unsupported pipeline <pipeline> runner platform[, variable <variable>]

    SQLSTATE 0A000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "UNSUPPORTED_PIPELINE_RUNNER_PLATFORM"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class UnsupportedPipelineStatement(UsageError):
    """UNSUPPORTED_PIPELINE_STATEMENT: unsupported pipeline statement <statement>[: <cause>]

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    Subconditions: NOT_INSERT, TABLE_DECLARATION, MISSING_TARGET_TABLE.
    """

    name: ClassVar[str] = "UNSUPPORTED_PIPELINE_STATEMENT"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedProjectedPartitionType(UsageError):
    """UNSUPPORTED_PROJECTED_PARTITION_TYPE: unsupported projected partition type: partition field <partition_field>, value <value>[, type <type>]

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_PROJECTED_PARTITION_TYPE"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedRegisterPartition(UsageError):
    """UNSUPPORTED_REGISTER_PARTITION: unsupported register partition: table <table>, field <field>, partition field <partition_field>

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_REGISTER_PARTITION"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedSqlFeature(UsageError):
    """UNSUPPORTED_SQL_FEATURE: unsupported sql feature[, feature <feature>][: <cause>]

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_SQL_FEATURE"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedStreamingSelect(UsageError):
    """UNSUPPORTED_STREAMING_SELECT: unsupported streaming select: url <url>, statement <statement>

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_STREAMING_SELECT"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedTableClause(UsageError):
    """UNSUPPORTED_TABLE_CLAUSE: unsupported table <table> clause[, clause <clause>]

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_TABLE_CLAUSE"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedType(UsageError):
    """UNSUPPORTED_TYPE: unsupported type <type>: value <value>

    SQLSTATE 0A000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "UNSUPPORTED_TYPE"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class UnsupportedWarehouseScheme(MetaLakeError):
    """UNSUPPORTED_WAREHOUSE_SCHEME: unsupported warehouse <warehouse> scheme: value <value>

    SQLSTATE 0A000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "UNSUPPORTED_WAREHOUSE_SCHEME"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class UnsupportedWriterVersion(MetaLakeError):
    """UNSUPPORTED_WRITER_VERSION: unsupported writer version: catalog <catalog>[, writer version <writer_version>][, value <value>]

    SQLSTATE 0A000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "UNSUPPORTED_WRITER_VERSION"
    sqlstate: ClassVar[str] = "0A000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ("LAY-5",)


class UrlParseFailed(MetaLakeError):
    """URL_PARSE_FAILED: url parse failed[, path <path>][, url <url>][, warehouse <warehouse>]: <cause>

    SQLSTATE 58000 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "URL_PARSE_FAILED"
    sqlstate: ClassVar[str] = "58000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class WarehouseNotConfigured(MetaLakeError):
    """WAREHOUSE_NOT_CONFIGURED: warehouse not configured: catalog <catalog>

    SQLSTATE 55000 · failed · never retried · HTTP 500.
    Subconditions: DISTRIBUTED_ENGINE.
    """

    name: ClassVar[str] = "WAREHOUSE_NOT_CONFIGURED"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class WarehousePathMismatch(UsageError):
    """WAREHOUSE_PATH_MISMATCH: warehouse path mismatch: value <value>, expected <expected>[, url <url>][, warehouse <warehouse>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "WAREHOUSE_PATH_MISMATCH"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class WarehouseProbeFailed(MetaLakeError):
    """WAREHOUSE_PROBE_FAILED: warehouse <warehouse> probe failed: <cause>

    SQLSTATE 28000 · failed · never retried · HTTP 500.
    """

    name: ClassVar[str] = "WAREHOUSE_PROBE_FAILED"
    sqlstate: ClassVar[str] = "28000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"


class WriterColumnsMismatch(UsageError):
    """WRITER_COLUMNS_MISMATCH: writer columns mismatch: value <value>, expected <expected>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "WRITER_COLUMNS_MISMATCH"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class WriterColumnNotFound(UsageError):
    """WRITER_COLUMN_NOT_FOUND: writer column <column> not found: table <table>

    SQLSTATE 42703 · usage · never retried · HTTP 404.
    """

    name: ClassVar[str] = "WRITER_COLUMN_NOT_FOUND"
    sqlstate: ClassVar[str] = "42703"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 404
    class_: ClassVar[str] = "condition"


class WriterInputReadFailed(UsageError):
    """WRITER_INPUT_READ_FAILED: writer input read failed: count <count>: <cause>

    SQLSTATE 38000 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "WRITER_INPUT_READ_FAILED"
    sqlstate: ClassVar[str] = "38000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


class WriterNotOpen(UsageError):
    """WRITER_NOT_OPEN: writer not open: table <table>

    SQLSTATE 55000 · usage · never retried · HTTP 409.
    """

    name: ClassVar[str] = "WRITER_NOT_OPEN"
    sqlstate: ClassVar[str] = "55000"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 409
    class_: ClassVar[str] = "condition"


class WriteColumnsMismatch(UsageError):
    """WRITE_COLUMNS_MISMATCH: write columns mismatch: value <value>, expected <expected>[, table <table>]

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "WRITE_COLUMNS_MISMATCH"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
    class_: ClassVar[str] = "condition"


CONDITIONS: dict[str, type[MetaLakeError]] = {
    "AMBIGUOUS_CHANGE_FEED_START": AmbiguousChangeFeedStart,
    "AMBIGUOUS_POSTGRES_CREDENTIAL": AmbiguousPostgresCredential,
    "AMBIGUOUS_REFERENCE": AmbiguousReference,
    "AMBIGUOUS_TIME_POINT": AmbiguousTimePoint,
    "ARROW_BATCH_BUILD_FAILED": ArrowBatchBuildFailed,
    "ARROW_CAST_FAILED": ArrowCastFailed,
    "ARROW_READ_FAILED": ArrowReadFailed,
    "ARROW_WRITE_FAILED": ArrowWriteFailed,
    "ARROYO_CHANGE_UNKNOWN": ArroyoChangeUnknown,
    "ARTIFACT_CHECKSUM_MISMATCH": ArtifactChecksumMismatch,
    "ARTIFACT_CLIENT_BUILD_FAILED": ArtifactClientBuildFailed,
    "ARTIFACT_DOWNLOAD_FAILED": ArtifactDownloadFailed,
    "BALLISTA_START_FAILED": BallistaStartFailed,
    "BINARY_NOT_FOUND": BinaryNotFound,
    "BUILD_FEATURE_NOT_ENABLED": BuildFeatureNotEnabled,
    "CANNOT_CHANGE_COLUMN_TYPE": CannotChangeColumnType,
    "CANNOT_COMMIT_TO_REF": CannotCommitToRef,
    "CANNOT_DROP_PARTITION_SOURCE_COLUMN": CannotDropPartitionSourceColumn,
    "CANNOT_DROP_REF": CannotDropRef,
    "CANNOT_DROP_SESSION_REF": CannotDropSessionRef,
    "CANNOT_MERGE_PARTIAL_COMMIT": CannotMergePartialCommit,
    "CANNOT_MERGE_REF": CannotMergeRef,
    "CANNOT_MOVE_TO_POINT_WITH_ENGINES": CannotMoveToPointWithEngines,
    "CANNOT_REGISTER_REJECTED_FILES": CannotRegisterRejectedFiles,
    "CANNOT_SEND_CREDENTIAL_TO_UNVERIFIED_POSTGRES": CannotSendCredentialToUnverifiedPostgres,
    "CANNOT_SEND_CREDENTIAL_UNENCRYPTED": CannotSendCredentialUnencrypted,
    "CANNOT_SET_COLUMN_NOT_NULL": CannotSetColumnNotNull,
    "CANNOT_USE_CLOUD_CREDENTIAL_ON_LOCAL_POSTGRES": CannotUseCloudCredentialOnLocalPostgres,
    "CANNOT_WRITE_PIPELINE_SOURCE": CannotWritePipelineSource,
    "CATALOG_ALREADY_EXISTS": CatalogAlreadyExists,
    "CATALOG_NOT_EMPTY": CatalogNotEmpty,
    "CATALOG_NOT_FOUND": CatalogNotFound,
    "CERTIFICATE_COPY_FAILED": CertificateCopyFailed,
    "CERTIFICATE_NOT_FOUND": CertificateNotFound,
    "CHANGE_FEED_ROWS_NOT_AVAILABLE": ChangeFeedRowsNotAvailable,
    "CLI_OUTPUT_WRITE_FAILED": CliOutputWriteFailed,
    "CLOUD_CREDENTIAL_FAILED": CloudCredentialFailed,
    "COLUMN_ALREADY_EXISTS": ColumnAlreadyExists,
    "COLUMN_NOT_FOUND": ColumnNotFound,
    "COLUMN_TYPE_MISMATCH": ColumnTypeMismatch,
    "COMMIT_TIME_NOT_TRACKED": CommitTimeNotTracked,
    "CONCURRENT_FILE_ADD": ConcurrentFileAdd,
    "CONCURRENT_FILE_REMOVE": ConcurrentFileRemove,
    "CONCURRENT_RESULT_READ": ConcurrentResultRead,
    "CONCURRENT_TABLE_DROP": ConcurrentTableDrop,
    "CURSOR_FILE_READ_FAILED": CursorFileReadFailed,
    "CURSOR_FILE_WRITE_FAILED": CursorFileWriteFailed,
    "DATAFUSION_ERROR": DatafusionError,
    "DELETION_VECTOR_CONFLICT": DeletionVectorConflict,
    "DELETION_VECTOR_CORRUPTED": DeletionVectorCorrupted,
    "DELETION_VECTOR_INTENT_EXPIRED": DeletionVectorIntentExpired,
    "DEPENDENT_REF_NOT_FOUND": DependentRefNotFound,
    "DUPLICATE_PARTITION_FIELD": DuplicatePartitionField,
    "DUPLICATE_TIME_TRANSFORM": DuplicateTimeTransform,
    "EMPTY_MERGE_SELECTION": EmptyMergeSelection,
    "ENGINE_ACCESS_DENIED": EngineAccessDenied,
    "ENGINE_ALREADY_EXISTS": EngineAlreadyExists,
    "ENGINE_CHECK_FAILED": EngineCheckFailed,
    "ENGINE_CREDENTIAL_NOT_FOUND": EngineCredentialNotFound,
    "ENGINE_LAKE_NOT_CONFIGURED": EngineLakeNotConfigured,
    "ENGINE_NOT_FOUND": EngineNotFound,
    "ENGINE_REF_MISMATCH": EngineRefMismatch,
    "ENGINE_SESSION_EXPIRED": EngineSessionExpired,
    "ENGINE_STATEMENT_FAILED": EngineStatementFailed,
    "ENGINE_TLS_SETUP_FAILED": EngineTlsSetupFailed,
    "ENGINE_UNAVAILABLE": EngineUnavailable,
    "EPOCH_FILE_NOT_FOUND": EpochFileNotFound,
    "FIELD_CONFLICT": FieldConflict,
    "FIELD_PARENT_NOT_FOUND": FieldParentNotFound,
    "FIELD_TYPE_CONFLICT": FieldTypeConflict,
    "FILE_FORMAT_INVALID": FileFormatInvalid,
    "FILTER_VALUE_TYPE_MISMATCH": FilterValueTypeMismatch,
    "FUNCTION_NOT_FOUND": FunctionNotFound,
    "HISTORY_LIMIT_OUT_OF_RANGE": HistoryLimitOutOfRange,
    "HOME_DIRECTORY_NOT_FOUND": HomeDirectoryNotFound,
    "ICEBERG_ACCESS_DENIED": IcebergAccessDenied,
    "ICEBERG_COMMIT_CONFLICT": IcebergCommitConflict,
    "ICEBERG_REF_READ_ONLY": IcebergRefReadOnly,
    "ICEBERG_REQUEST_INVALID": IcebergRequestInvalid,
    "ICEBERG_ROUTE_NOT_FOUND": IcebergRouteNotFound,
    "ICEBERG_SERVER_NOT_STOPPED": IcebergServerNotStopped,
    "ICEBERG_SERVER_REF_UPDATE_FAILED": IcebergServerRefUpdateFailed,
    "ICEBERG_SERVER_START_FAILED": IcebergServerStartFailed,
    "IDEMPOTENCY_KEY_TAKEN": IdempotencyKeyTaken,
    "IDEMPOTENCY_VERSION_MISMATCH": IdempotencyVersionMismatch,
    "INGEST_INPUT_READ_FAILED": IngestInputReadFailed,
    "INTERNAL_ERROR_CLIENT": InternalErrorClient,
    "INTERNAL_ERROR_COMMIT": InternalErrorCommit,
    "INTERNAL_ERROR_ENGINE": InternalErrorEngine,
    "INTERNAL_ERROR_ICEBERG_SERVER": InternalErrorIcebergServer,
    "INTERNAL_ERROR_LAKE": InternalErrorLake,
    "INTERNAL_ERROR_PIPELINE": InternalErrorPipeline,
    "INTERNAL_ERROR_PLAN": InternalErrorPlan,
    "INTERNAL_ERROR_READ": InternalErrorRead,
    "INTERNAL_ERROR_TASK": InternalErrorTask,
    "INTERNAL_ERROR_WRITE": InternalErrorWrite,
    "INVALID_ARGUMENT_VALUE": InvalidArgumentValue,
    "INVALID_ARROW_MAP_TYPE": InvalidArrowMapType,
    "INVALID_ARTIFACT_PATH": InvalidArtifactPath,
    "INVALID_CATALOG_NAME": InvalidCatalogName,
    "INVALID_CHANGE_FEED_ARGUMENTS": InvalidChangeFeedArguments,
    "INVALID_CHANGE_FEED_RANGE": InvalidChangeFeedRange,
    "INVALID_CHANGE_FEED_START": InvalidChangeFeedStart,
    "INVALID_CLAUSE_SYNTAX": InvalidClauseSyntax,
    "INVALID_CLI_ARGUMENTS": InvalidCliArguments,
    "INVALID_CLUSTER_KEY": InvalidClusterKey,
    "INVALID_COLUMN_DEFAULT": InvalidColumnDefault,
    "INVALID_COMMIT_SUMMARY": InvalidCommitSummary,
    "INVALID_CONFIGURATION": InvalidConfiguration,
    "INVALID_CONNECTION_STRING": InvalidConnectionString,
    "INVALID_CONNECTOR_COLUMNS": InvalidConnectorColumns,
    "INVALID_CONNECTOR_OPTION": InvalidConnectorOption,
    "INVALID_CREDENTIAL_METHOD": InvalidCredentialMethod,
    "INVALID_DELETE_FILTER": InvalidDeleteFilter,
    "INVALID_DURATION": InvalidDuration,
    "INVALID_ENGINE_CATALOG_NAME": InvalidEngineCatalogName,
    "INVALID_ENGINE_CREDENTIAL": InvalidEngineCredential,
    "INVALID_ENGINE_HEADER_VALUE": InvalidEngineHeaderValue,
    "INVALID_ENGINE_ICEBERG_SERVER_URL": InvalidEngineIcebergServerUrl,
    "INVALID_ENGINE_NAME": InvalidEngineName,
    "INVALID_ENGINE_OPTION_VALUE": InvalidEngineOptionValue,
    "INVALID_ENGINE_TYPE": InvalidEngineType,
    "INVALID_ENGINE_URL": InvalidEngineUrl,
    "INVALID_ENGINE_VARIABLE": InvalidEngineVariable,
    "INVALID_FIELD_TYPE": InvalidFieldType,
    "INVALID_FUNCTION_ARGUMENTS": InvalidFunctionArguments,
    "INVALID_ICEBERG_SERVER_URL": InvalidIcebergServerUrl,
    "INVALID_IDEMPOTENCY_VERSION": InvalidIdempotencyVersion,
    "INVALID_IDEMPOTENCY_VERSION_COLUMN": InvalidIdempotencyVersionColumn,
    "INVALID_LAKE_FILE": InvalidLakeFile,
    "INVALID_LAKE_PATH": InvalidLakePath,
    "INVALID_MAINTENANCE_SCOPE": InvalidMaintenanceScope,
    "INVALID_MAINTENANCE_TASK": InvalidMaintenanceTask,
    "INVALID_NAMESPACE": InvalidNamespace,
    "INVALID_NAME_MAPPING": InvalidNameMapping,
    "INVALID_NEW_TABLE_ID": InvalidNewTableId,
    "INVALID_ORC_ARGUMENTS": InvalidOrcArguments,
    "INVALID_PARQUET_FILE": InvalidParquetFile,
    "INVALID_PARTITION_FIELD": InvalidPartitionField,
    "INVALID_PARTITION_FIELD_SYNTAX": InvalidPartitionFieldSyntax,
    "INVALID_PARTITION_TRANSFORM": InvalidPartitionTransform,
    "INVALID_PIPELINE_NAME": InvalidPipelineName,
    "INVALID_PIPELINE_OPTION": InvalidPipelineOption,
    "INVALID_QUERY": InvalidQuery,
    "INVALID_REF_NAME": InvalidRefName,
    "INVALID_REF_START": InvalidRefStart,
    "INVALID_REGISTER_FIELD_ID": InvalidRegisterFieldId,
    "INVALID_REGISTER_PARTITION_FIELD": InvalidRegisterPartitionField,
    "INVALID_REGISTER_SCHEMA_SOURCE": InvalidRegisterSchemaSource,
    "INVALID_REGISTER_SYNTAX": InvalidRegisterSyntax,
    "INVALID_REMOTE_PATH_URL": InvalidRemotePathUrl,
    "INVALID_REPLACE_COMMIT": InvalidReplaceCommit,
    "INVALID_RETENTION_SCOPE": InvalidRetentionScope,
    "INVALID_SESSION_OPTION_VALUE": InvalidSessionOptionValue,
    "INVALID_SORT_ORDER": InvalidSortOrder,
    "INVALID_STATEMENT_PARAMETER": InvalidStatementParameter,
    "INVALID_STATEMENT_SYNTAX": InvalidStatementSyntax,
    "INVALID_TABLE_PATH": InvalidTablePath,
    "INVALID_TYPE_PARAMETER": InvalidTypeParameter,
    "INVALID_UI_TOKEN": InvalidUiToken,
    "INVALID_USING_SYNTAX": InvalidUsingSyntax,
    "INVALID_WAREHOUSE_PATH": InvalidWarehousePath,
    "LAKE_CORRUPTED": LakeCorrupted,
    "LAKE_FILE_ALREADY_EXISTS": LakeFileAlreadyExists,
    "LAKE_FILE_NOT_FOUND": LakeFileNotFound,
    "LAKE_FILE_PARSE_FAILED": LakeFileParseFailed,
    "LAKE_FILE_READ_FAILED": LakeFileReadFailed,
    "LAKE_FILE_WRITE_FAILED": LakeFileWriteFailed,
    "LAKE_NOT_FOUND": LakeNotFound,
    "LAKE_NOT_OPEN": LakeNotOpen,
    "LAKE_PROCESS_MISMATCH": LakeProcessMismatch,
    "LOCAL_ENGINE_NOT_FOUND": LocalEngineNotFound,
    "LOCAL_ENGINE_PROCESS_FAILED": LocalEngineProcessFailed,
    "LOCAL_POSTGRES_NOT_FOUND": LocalPostgresNotFound,
    "LOCAL_POSTGRES_SETUP_FAILED": LocalPostgresSetupFailed,
    "MALFORMED_CONNECTION_STRING_TLS": MalformedConnectionStringTls,
    "MALFORMED_CURSOR_FILE": MalformedCursorFile,
    "MALFORMED_DURATION": MalformedDuration,
    "MALFORMED_PIPELINE_STATEMENT": MalformedPipelineStatement,
    "MALFORMED_POINT": MalformedPoint,
    "MALFORMED_UI_REQUEST": MalformedUiRequest,
    "MERGE_CARDINALITY_VIOLATION": MergeCardinalityViolation,
    "MERGE_CHECK_REFUSED": MergeCheckRefused,
    "MERGE_DELETION_VECTOR_CONFLICT": MergeDeletionVectorConflict,
    "MERGE_FILE_CONFLICT": MergeFileConflict,
    "MERGE_NAMESPACE_CONFLICT": MergeNamespaceConflict,
    "MERGE_NAMESPACE_VIOLATION": MergeNamespaceViolation,
    "MERGE_TABLE_DEFINITION_CONFLICT": MergeTableDefinitionConflict,
    "MERGE_TABLE_DROP_CONFLICT": MergeTableDropConflict,
    "MERGE_TABLE_NAME_CONFLICT": MergeTableNameConflict,
    "MERGE_TABLE_VIOLATION": MergeTableViolation,
    "MISSING_COLUMN_DEFAULT": MissingColumnDefault,
    "MISSING_CSV_HEADER": MissingCsvHeader,
    "MISSING_ENGINE_VARIABLE": MissingEngineVariable,
    "MISSING_ICEBERG_SERVER_STOP_CREDENTIAL": MissingIcebergServerStopCredential,
    "MISSING_PIPELINE_STATEMENT": MissingPipelineStatement,
    "MISSING_REGISTER_SOURCE": MissingRegisterSource,
    "MISSING_REGISTER_TABLE": MissingRegisterTable,
    "MISSING_RETENTION_CRITERION": MissingRetentionCriterion,
    "MISSING_ROW_KEY": MissingRowKey,
    "MISSING_ROW_POSITION_COLUMNS": MissingRowPositionColumns,
    "MISSING_STATEMENT": MissingStatement,
    "MISSING_TABLE_LIST": MissingTableList,
    "MISSING_TABLE_LOCATION": MissingTableLocation,
    "MISSING_VIEWFS_FALLBACK": MissingViewfsFallback,
    "MISSING_WAREHOUSE": MissingWarehouse,
    "NAMESPACE_NOT_EMPTY": NamespaceNotEmpty,
    "NAMESPACE_STATE_MISMATCH": NamespaceStateMismatch,
    "NAME_MAPPING_NOT_FOUND": NameMappingNotFound,
    "NOTEBOOK_START_FAILED": NotebookStartFailed,
    "NOTEBOOK_UNAVAILABLE": NotebookUnavailable,
    "NOT_NULL_VIOLATION": NotNullViolation,
    "NUMERIC_OVERFLOW": NumericOverflow,
    "PARENT_REF_NOT_FOUND": ParentRefNotFound,
    "PARQUET_READ_FAILED": ParquetReadFailed,
    "PARQUET_WRITE_FAILED": ParquetWriteFailed,
    "PARTITION_FIELD_ALREADY_EXISTS": PartitionFieldAlreadyExists,
    "PARTITION_FIELD_NOT_FOUND": PartitionFieldNotFound,
    "PERMISSION_DENIED": PermissionDenied,
    "PIPELINE_ALREADY_EXISTS": PipelineAlreadyExists,
    "PIPELINE_ENGINE_FAILED": PipelineEngineFailed,
    "PIPELINE_HOST_MISMATCH": PipelineHostMismatch,
    "PIPELINE_LOCK_NOT_AVAILABLE": PipelineLockNotAvailable,
    "PIPELINE_NOT_FOUND": PipelineNotFound,
    "PIPELINE_RECORD_WRITE_FAILED": PipelineRecordWriteFailed,
    "PIPELINE_RUNNER_COMMAND_FAILED": PipelineRunnerCommandFailed,
    "PIPELINE_RUNNER_NOT_FOUND": PipelineRunnerNotFound,
    "PIPELINE_RUNNER_START_FAILED": PipelineRunnerStartFailed,
    "PIPELINE_RUNNER_STOP_FAILED": PipelineRunnerStopFailed,
    "PIPELINE_TARGET_NOT_EMPTY": PipelineTargetNotEmpty,
    "PLAN_VERSION_MISMATCH": PlanVersionMismatch,
    "POINT_EXPIRED": PointExpired,
    "POSTGRES_BINARY_RUN_FAILED": PostgresBinaryRunFailed,
    "POSTGRES_BINARY_VERSION_MISMATCH": PostgresBinaryVersionMismatch,
    "POSTGRES_CONNECTION_LOST": PostgresConnectionLost,
    "POSTGRES_CONNECTION_STRING_PARSE_FAILED": PostgresConnectionStringParseFailed,
    "POSTGRES_CONNECT_FAILED": PostgresConnectFailed,
    "POSTGRES_ERROR": PostgresError,
    "POSTGRES_POOL_TIMEOUT": PostgresPoolTimeout,
    "POSTGRES_SERIALIZATION_FAILED": PostgresSerializationFailed,
    "POSTGRES_TLS_SETUP_FAILED": PostgresTlsSetupFailed,
    "PREPARED_STATEMENT_NOT_FOUND": PreparedStatementNotFound,
    "PROTOCOL_VERSION_MISMATCH": ProtocolVersionMismatch,
    "PYTHON_EXCEPTION_BUILD_FAILED": PythonExceptionBuildFailed,
    "PYTHON_LIBRARY_NOT_INSTALLED": PythonLibraryNotInstalled,
    "REF_ALREADY_EXISTS": RefAlreadyExists,
    "REF_DROP_NOT_CONFIRMED": RefDropNotConfirmed,
    "REF_NOT_FOUND": RefNotFound,
    "REF_READ_ONLY": RefReadOnly,
    "REF_START_NOT_RETAINED": RefStartNotRetained,
    "REGISTER_FILES_NOT_FOUND": RegisterFilesNotFound,
    "REGISTER_PARTITION_CONFLICT": RegisterPartitionConflict,
    "REMOTE_PATH_ALREADY_EXISTS": RemotePathAlreadyExists,
    "REMOTE_PATH_CREDENTIAL_UNRESOLVED": RemotePathCredentialUnresolved,
    "REMOTE_PATH_IN_USE": RemotePathInUse,
    "REMOTE_PATH_NOT_FOUND": RemotePathNotFound,
    "REMOTE_PATH_OVERLAP": RemotePathOverlap,
    "REMOTE_PATH_READ_ONLY": RemotePathReadOnly,
    "RESOURCES_EXHAUSTED": ResourcesExhausted,
    "RETENTION_OUT_OF_RANGE": RetentionOutOfRange,
    "ROW_KEY_VIOLATION": RowKeyViolation,
    "ROW_POSITION_OUT_OF_RANGE": RowPositionOutOfRange,
    "SCHEMA_NOT_FOUND": SchemaNotFound,
    "SCHEMA_TABLES_NOT_REGISTERED": SchemaTablesNotRegistered,
    "SEQUENCE_OUT_OF_RANGE": SequenceOutOfRange,
    "SESSION_OPTION_NOT_FOUND": SessionOptionNotFound,
    "SESSION_POINT_READ_ONLY": SessionPointReadOnly,
    "STALE_COMMIT_FILE": StaleCommitFile,
    "STALE_IDEMPOTENCY_VERSION": StaleIdempotencyVersion,
    "STATEMENT_FILE_READ_FAILED": StatementFileReadFailed,
    "STORAGE_LISTING_FILE_NOT_FOUND": StorageListingFileNotFound,
    "STORAGE_LIST_FAILED": StorageListFailed,
    "STORAGE_OBJECT_NOT_FOUND": StorageObjectNotFound,
    "STORAGE_PATH_PARSE_FAILED": StoragePathParseFailed,
    "STORAGE_READ_FAILED": StorageReadFailed,
    "STORAGE_WRITE_FAILED": StorageWriteFailed,
    "TABLE_ALREADY_EXISTS": TableAlreadyExists,
    "TABLE_NOT_FOUND": TableNotFound,
    "TABLE_SNAPSHOT_CONFLICT": TableSnapshotConflict,
    "TABLE_SNAPSHOT_NOT_FOUND": TableSnapshotNotFound,
    "TIMESTAMP_OUT_OF_RANGE": TimestampOutOfRange,
    "TIME_NOT_STABLE": TimeNotStable,
    "UI_ACCESS_DENIED": UiAccessDenied,
    "UI_CREDENTIAL_READ_FAILED": UiCredentialReadFailed,
    "UI_LAKE_NOT_CONFIGURED": UiLakeNotConfigured,
    "UI_PORT_IN_USE": UiPortInUse,
    "UI_QUERY_PARSE_FAILED": UiQueryParseFailed,
    "UI_ROUTE_NOT_FOUND": UiRouteNotFound,
    "UI_START_FAILED": UiStartFailed,
    "UNEXPECTED_CONNECTION_STRING_CREDENTIAL": UnexpectedConnectionStringCredential,
    "UNEXPECTED_ENGINE_OPTION": UnexpectedEngineOption,
    "UNEXPECTED_ENGINE_URL_PART": UnexpectedEngineUrlPart,
    "UNKNOWN_CONDITION": UnknownCondition,
    "UNSUPPORTED_ARROW_TYPE": UnsupportedArrowType,
    "UNSUPPORTED_CHANGE_FEED_COLUMN_CHANGE": UnsupportedChangeFeedColumnChange,
    "UNSUPPORTED_CHANGE_FEED_ON_CHILD_BRANCH": UnsupportedChangeFeedOnChildBranch,
    "UNSUPPORTED_CREATE_CATALOG": UnsupportedCreateCatalog,
    "UNSUPPORTED_DISTRIBUTED_ROW_POSITIONS": UnsupportedDistributedRowPositions,
    "UNSUPPORTED_ENGINE_POINT": UnsupportedEnginePoint,
    "UNSUPPORTED_ENGINE_STORAGE": UnsupportedEngineStorage,
    "UNSUPPORTED_FORK": UnsupportedFork,
    "UNSUPPORTED_FORMAT_VERSION": UnsupportedFormatVersion,
    "UNSUPPORTED_INSERT_REPLACE": UnsupportedInsertReplace,
    "UNSUPPORTED_MULTIPLE_STATEMENTS": UnsupportedMultipleStatements,
    "UNSUPPORTED_ORC_LAYOUT": UnsupportedOrcLayout,
    "UNSUPPORTED_PARTITIONED_WRITE_ON_CREATE": UnsupportedPartitionedWriteOnCreate,
    "UNSUPPORTED_PARTITION_SOURCE_TYPE": UnsupportedPartitionSourceType,
    "UNSUPPORTED_PIPELINE_COLUMN_TYPE": UnsupportedPipelineColumnType,
    "UNSUPPORTED_PIPELINE_ON_LOCAL_POSTGRES": UnsupportedPipelineOnLocalPostgres,
    "UNSUPPORTED_PIPELINE_PARALLELISM_CHANGE": UnsupportedPipelineParallelismChange,
    "UNSUPPORTED_PIPELINE_RUNNER_PLATFORM": UnsupportedPipelineRunnerPlatform,
    "UNSUPPORTED_PIPELINE_STATEMENT": UnsupportedPipelineStatement,
    "UNSUPPORTED_PROJECTED_PARTITION_TYPE": UnsupportedProjectedPartitionType,
    "UNSUPPORTED_REGISTER_PARTITION": UnsupportedRegisterPartition,
    "UNSUPPORTED_SQL_FEATURE": UnsupportedSqlFeature,
    "UNSUPPORTED_STREAMING_SELECT": UnsupportedStreamingSelect,
    "UNSUPPORTED_TABLE_CLAUSE": UnsupportedTableClause,
    "UNSUPPORTED_TYPE": UnsupportedType,
    "UNSUPPORTED_WAREHOUSE_SCHEME": UnsupportedWarehouseScheme,
    "UNSUPPORTED_WRITER_VERSION": UnsupportedWriterVersion,
    "URL_PARSE_FAILED": UrlParseFailed,
    "WAREHOUSE_NOT_CONFIGURED": WarehouseNotConfigured,
    "WAREHOUSE_PATH_MISMATCH": WarehousePathMismatch,
    "WAREHOUSE_PROBE_FAILED": WarehouseProbeFailed,
    "WRITER_COLUMNS_MISMATCH": WriterColumnsMismatch,
    "WRITER_COLUMN_NOT_FOUND": WriterColumnNotFound,
    "WRITER_INPUT_READ_FAILED": WriterInputReadFailed,
    "WRITER_NOT_OPEN": WriterNotOpen,
    "WRITE_COLUMNS_MISMATCH": WriteColumnsMismatch,
}
"""Every condition's class, by name."""

__all__ = [
    "AmbiguousChangeFeedStart",
    "AmbiguousPostgresCredential",
    "AmbiguousReference",
    "AmbiguousTimePoint",
    "ArrowBatchBuildFailed",
    "ArrowCastFailed",
    "ArrowReadFailed",
    "ArrowWriteFailed",
    "ArroyoChangeUnknown",
    "ArtifactChecksumMismatch",
    "ArtifactClientBuildFailed",
    "ArtifactDownloadFailed",
    "BallistaStartFailed",
    "BinaryNotFound",
    "BuildFeatureNotEnabled",
    "CONDITIONS",
    "CannotChangeColumnType",
    "CannotCommitToRef",
    "CannotDropPartitionSourceColumn",
    "CannotDropRef",
    "CannotDropSessionRef",
    "CannotMergePartialCommit",
    "CannotMergeRef",
    "CannotMoveToPointWithEngines",
    "CannotRegisterRejectedFiles",
    "CannotSendCredentialToUnverifiedPostgres",
    "CannotSendCredentialUnencrypted",
    "CannotSetColumnNotNull",
    "CannotUseCloudCredentialOnLocalPostgres",
    "CannotWritePipelineSource",
    "CatalogAlreadyExists",
    "CatalogNotEmpty",
    "CatalogNotFound",
    "CertificateCopyFailed",
    "CertificateNotFound",
    "ChangeFeedRowsNotAvailable",
    "CliOutputWriteFailed",
    "CloudCredentialFailed",
    "ColumnAlreadyExists",
    "ColumnNotFound",
    "ColumnTypeMismatch",
    "CommitTimeNotTracked",
    "ConcurrentFileAdd",
    "ConcurrentFileRemove",
    "ConcurrentResultRead",
    "ConcurrentTableDrop",
    "CursorFileReadFailed",
    "CursorFileWriteFailed",
    "DatafusionError",
    "DeletionVectorConflict",
    "DeletionVectorCorrupted",
    "DeletionVectorIntentExpired",
    "DependentRefNotFound",
    "DuplicatePartitionField",
    "DuplicateTimeTransform",
    "EmptyMergeSelection",
    "EngineAccessDenied",
    "EngineAlreadyExists",
    "EngineCheckFailed",
    "EngineCredentialNotFound",
    "EngineLakeNotConfigured",
    "EngineNotFound",
    "EngineRefMismatch",
    "EngineSessionExpired",
    "EngineStatementFailed",
    "EngineTlsSetupFailed",
    "EngineUnavailable",
    "EpochFileNotFound",
    "FieldConflict",
    "FieldParentNotFound",
    "FieldTypeConflict",
    "FileFormatInvalid",
    "FilterValueTypeMismatch",
    "FunctionNotFound",
    "HistoryLimitOutOfRange",
    "HomeDirectoryNotFound",
    "IcebergAccessDenied",
    "IcebergCommitConflict",
    "IcebergRefReadOnly",
    "IcebergRequestInvalid",
    "IcebergRouteNotFound",
    "IcebergServerNotStopped",
    "IcebergServerRefUpdateFailed",
    "IcebergServerStartFailed",
    "IdempotencyKeyTaken",
    "IdempotencyVersionMismatch",
    "IngestInputReadFailed",
    "InternalErrorClient",
    "InternalErrorCommit",
    "InternalErrorEngine",
    "InternalErrorIcebergServer",
    "InternalErrorLake",
    "InternalErrorPipeline",
    "InternalErrorPlan",
    "InternalErrorRead",
    "InternalErrorTask",
    "InternalErrorWrite",
    "InvalidArgumentValue",
    "InvalidArrowMapType",
    "InvalidArtifactPath",
    "InvalidCatalogName",
    "InvalidChangeFeedArguments",
    "InvalidChangeFeedRange",
    "InvalidChangeFeedStart",
    "InvalidClauseSyntax",
    "InvalidCliArguments",
    "InvalidClusterKey",
    "InvalidColumnDefault",
    "InvalidCommitSummary",
    "InvalidConfiguration",
    "InvalidConnectionString",
    "InvalidConnectorColumns",
    "InvalidConnectorOption",
    "InvalidCredentialMethod",
    "InvalidDeleteFilter",
    "InvalidDuration",
    "InvalidEngineCatalogName",
    "InvalidEngineCredential",
    "InvalidEngineHeaderValue",
    "InvalidEngineIcebergServerUrl",
    "InvalidEngineName",
    "InvalidEngineOptionValue",
    "InvalidEngineType",
    "InvalidEngineUrl",
    "InvalidEngineVariable",
    "InvalidFieldType",
    "InvalidFunctionArguments",
    "InvalidIcebergServerUrl",
    "InvalidIdempotencyVersion",
    "InvalidIdempotencyVersionColumn",
    "InvalidLakeFile",
    "InvalidLakePath",
    "InvalidMaintenanceScope",
    "InvalidMaintenanceTask",
    "InvalidNameMapping",
    "InvalidNamespace",
    "InvalidNewTableId",
    "InvalidOrcArguments",
    "InvalidParquetFile",
    "InvalidPartitionField",
    "InvalidPartitionFieldSyntax",
    "InvalidPartitionTransform",
    "InvalidPipelineName",
    "InvalidPipelineOption",
    "InvalidQuery",
    "InvalidRefName",
    "InvalidRefStart",
    "InvalidRegisterFieldId",
    "InvalidRegisterPartitionField",
    "InvalidRegisterSchemaSource",
    "InvalidRegisterSyntax",
    "InvalidRemotePathUrl",
    "InvalidReplaceCommit",
    "InvalidRetentionScope",
    "InvalidSessionOptionValue",
    "InvalidSortOrder",
    "InvalidStatementParameter",
    "InvalidStatementSyntax",
    "InvalidTablePath",
    "InvalidTypeParameter",
    "InvalidUiToken",
    "InvalidUsingSyntax",
    "InvalidWarehousePath",
    "LakeCorrupted",
    "LakeFileAlreadyExists",
    "LakeFileNotFound",
    "LakeFileParseFailed",
    "LakeFileReadFailed",
    "LakeFileWriteFailed",
    "LakeNotFound",
    "LakeNotOpen",
    "LakeProcessMismatch",
    "LocalEngineNotFound",
    "LocalEngineProcessFailed",
    "LocalPostgresNotFound",
    "LocalPostgresSetupFailed",
    "MalformedConnectionStringTls",
    "MalformedCursorFile",
    "MalformedDuration",
    "MalformedPipelineStatement",
    "MalformedPoint",
    "MalformedUiRequest",
    "MergeCardinalityViolation",
    "MergeCheckRefused",
    "MergeDeletionVectorConflict",
    "MergeFileConflict",
    "MergeNamespaceConflict",
    "MergeNamespaceViolation",
    "MergeTableDefinitionConflict",
    "MergeTableDropConflict",
    "MergeTableNameConflict",
    "MergeTableViolation",
    "MissingColumnDefault",
    "MissingCsvHeader",
    "MissingEngineVariable",
    "MissingIcebergServerStopCredential",
    "MissingPipelineStatement",
    "MissingRegisterSource",
    "MissingRegisterTable",
    "MissingRetentionCriterion",
    "MissingRowKey",
    "MissingRowPositionColumns",
    "MissingStatement",
    "MissingTableList",
    "MissingTableLocation",
    "MissingViewfsFallback",
    "MissingWarehouse",
    "NameMappingNotFound",
    "NamespaceNotEmpty",
    "NamespaceStateMismatch",
    "NotNullViolation",
    "NotebookStartFailed",
    "NotebookUnavailable",
    "NumericOverflow",
    "ParentRefNotFound",
    "ParquetReadFailed",
    "ParquetWriteFailed",
    "PartitionFieldAlreadyExists",
    "PartitionFieldNotFound",
    "PermissionDenied",
    "PipelineAlreadyExists",
    "PipelineEngineFailed",
    "PipelineHostMismatch",
    "PipelineLockNotAvailable",
    "PipelineNotFound",
    "PipelineRecordWriteFailed",
    "PipelineRunnerCommandFailed",
    "PipelineRunnerNotFound",
    "PipelineRunnerStartFailed",
    "PipelineRunnerStopFailed",
    "PipelineTargetNotEmpty",
    "PlanVersionMismatch",
    "PointExpired",
    "PostgresBinaryRunFailed",
    "PostgresBinaryVersionMismatch",
    "PostgresConnectFailed",
    "PostgresConnectionLost",
    "PostgresConnectionStringParseFailed",
    "PostgresError",
    "PostgresPoolTimeout",
    "PostgresSerializationFailed",
    "PostgresTlsSetupFailed",
    "PreparedStatementNotFound",
    "ProtocolVersionMismatch",
    "PythonExceptionBuildFailed",
    "PythonLibraryNotInstalled",
    "RefAlreadyExists",
    "RefDropNotConfirmed",
    "RefNotFound",
    "RefReadOnly",
    "RefStartNotRetained",
    "RegisterFilesNotFound",
    "RegisterPartitionConflict",
    "RemotePathAlreadyExists",
    "RemotePathCredentialUnresolved",
    "RemotePathInUse",
    "RemotePathNotFound",
    "RemotePathOverlap",
    "RemotePathReadOnly",
    "ResourcesExhausted",
    "RetentionOutOfRange",
    "RowKeyViolation",
    "RowPositionOutOfRange",
    "SchemaNotFound",
    "SchemaTablesNotRegistered",
    "SequenceOutOfRange",
    "SessionOptionNotFound",
    "SessionPointReadOnly",
    "StaleCommitFile",
    "StaleIdempotencyVersion",
    "StatementFileReadFailed",
    "StorageListFailed",
    "StorageListingFileNotFound",
    "StorageObjectNotFound",
    "StoragePathParseFailed",
    "StorageReadFailed",
    "StorageWriteFailed",
    "TableAlreadyExists",
    "TableNotFound",
    "TableSnapshotConflict",
    "TableSnapshotNotFound",
    "TimeNotStable",
    "TimestampOutOfRange",
    "UiAccessDenied",
    "UiCredentialReadFailed",
    "UiLakeNotConfigured",
    "UiPortInUse",
    "UiQueryParseFailed",
    "UiRouteNotFound",
    "UiStartFailed",
    "UnexpectedConnectionStringCredential",
    "UnexpectedEngineOption",
    "UnexpectedEngineUrlPart",
    "UnknownCondition",
    "UnsupportedArrowType",
    "UnsupportedChangeFeedColumnChange",
    "UnsupportedChangeFeedOnChildBranch",
    "UnsupportedCreateCatalog",
    "UnsupportedDistributedRowPositions",
    "UnsupportedEnginePoint",
    "UnsupportedEngineStorage",
    "UnsupportedFork",
    "UnsupportedFormatVersion",
    "UnsupportedInsertReplace",
    "UnsupportedMultipleStatements",
    "UnsupportedOrcLayout",
    "UnsupportedPartitionSourceType",
    "UnsupportedPartitionedWriteOnCreate",
    "UnsupportedPipelineColumnType",
    "UnsupportedPipelineOnLocalPostgres",
    "UnsupportedPipelineParallelismChange",
    "UnsupportedPipelineRunnerPlatform",
    "UnsupportedPipelineStatement",
    "UnsupportedProjectedPartitionType",
    "UnsupportedRegisterPartition",
    "UnsupportedSqlFeature",
    "UnsupportedStreamingSelect",
    "UnsupportedTableClause",
    "UnsupportedType",
    "UnsupportedWarehouseScheme",
    "UnsupportedWriterVersion",
    "UrlParseFailed",
    "WarehouseNotConfigured",
    "WarehousePathMismatch",
    "WarehouseProbeFailed",
    "WriteColumnsMismatch",
    "WriterColumnNotFound",
    "WriterColumnsMismatch",
    "WriterInputReadFailed",
    "WriterNotOpen",
]
