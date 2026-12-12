# Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.
# Boundary: python (medium language, direction outbound, control both_ours, fidelity lossless).
# Standard: python-excepcion. Discriminator: clase.

"""One class per condition of the catalog, each extending the class of its kind."""

from __future__ import annotations

from typing import ClassVar

from metalake._base import ConflictError, MetaLakeError, UnknownOutcomeError, UsageError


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


class InvalidEngineType(UsageError):
    """INVALID_ENGINE_TYPE: invalid engine type <engine_type>: known <known>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "INVALID_ENGINE_TYPE"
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


class ParquetReadFailed(MetaLakeError):
    """PARQUET_READ_FAILED: parquet read failed: value <value>: <cause>

    SQLSTATE XX001 · failed · never retried · HTTP 500 · boundary.
    """

    name: ClassVar[str] = "PARQUET_READ_FAILED"
    sqlstate: ClassVar[str] = "XX001"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "boundary"


class SequenceOutOfRange(UsageError):
    """SEQUENCE_OUT_OF_RANGE: sequence out of range: table <table>, seq <seq>, stable <stable>, value <value>

    SQLSTATE 22023 · usage · never retried · HTTP 400.
    """

    name: ClassVar[str] = "SEQUENCE_OUT_OF_RANGE"
    sqlstate: ClassVar[str] = "22023"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 400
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


CONDITIONS: dict[str, type[MetaLakeError]] = {
    "BUILD_FEATURE_NOT_ENABLED": BuildFeatureNotEnabled,
    "COLUMN_NOT_FOUND": ColumnNotFound,
    "ENGINE_UNAVAILABLE": EngineUnavailable,
    "FIELD_TYPE_CONFLICT": FieldTypeConflict,
    "INTERNAL_ERROR_COMMIT": InternalErrorCommit,
    "INTERNAL_ERROR_ICEBERG_SERVER": InternalErrorIcebergServer,
    "INTERNAL_ERROR_LAKE": InternalErrorLake,
    "INVALID_ENGINE_TYPE": InvalidEngineType,
    "LAKE_CORRUPTED": LakeCorrupted,
    "MISSING_STATEMENT": MissingStatement,
    "PARQUET_READ_FAILED": ParquetReadFailed,
    "SEQUENCE_OUT_OF_RANGE": SequenceOutOfRange,
    "STORAGE_LIST_FAILED": StorageListFailed,
    "TABLE_ALREADY_EXISTS": TableAlreadyExists,
    "TABLE_NOT_FOUND": TableNotFound,
    "TABLE_SNAPSHOT_CONFLICT": TableSnapshotConflict,
}
"""Every condition's class, by name."""

__all__ = [
    "BuildFeatureNotEnabled",
    "CONDITIONS",
    "ColumnNotFound",
    "EngineUnavailable",
    "FieldTypeConflict",
    "InternalErrorCommit",
    "InternalErrorIcebergServer",
    "InternalErrorLake",
    "InvalidEngineType",
    "LakeCorrupted",
    "MissingStatement",
    "ParquetReadFailed",
    "SequenceOutOfRange",
    "StorageListFailed",
    "TableAlreadyExists",
    "TableNotFound",
    "TableSnapshotConflict",
]
