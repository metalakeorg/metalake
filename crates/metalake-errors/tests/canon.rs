//! What the canon promises, checked on the exemplars: the builder API, the site, the source chain, decoding
//! errors, aliases and the size of `Error`. (The render rule and the round trip are in `vectores.rs`; what must not
//! compile is in the crate's `compile_fail` doctests.)

use std::error::Error as _;

use metalake_errors::{
    BuildFeatureNotEnabled, CATALOG, Cause, Class, ColumnNotFound, Condition, DecodeError, EngineUnavailable, Error,
    FieldTypeConflict, InternalErrorCommit, Kind, LakeCorrupted, MissingStatement, ParquetReadFailed, Raw, Retry,
    TableAlreadyExists, TableNotFound,
};

fn raw(name: &str, params: &[(&str, &str)]) -> Raw {
    Raw {
        name: name.to_owned(),
        params: params.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect(),
    }
}

#[test]
fn builders_render_the_message_and_name_the_condition() {
    let cases: Vec<(Error, &str, &str)> = vec![
        (
            TableAlreadyExists::new("test.default.orders")
                .r#ref("main")
                .operation("create")
                .into(),
            "TABLE_ALREADY_EXISTS",
            "table test.default.orders already exists: ref main, operation create",
        ),
        (
            ColumnNotFound::new("amount")
                .table("test.default.orders")
                .path("s3://lake/t")
                .field_id()
                .into(),
            "COLUMN_NOT_FOUND.FIELD_ID",
            "column amount not found (field id): table test.default.orders, path s3://lake/t",
        ),
        (
            EngineUnavailable::new("spark", "sc://h:15002")
                .count(3)
                .cause(Cause::foreign("refused"))
                .busy()
                .into(),
            "ENGINE_UNAVAILABLE.BUSY",
            "engine spark unavailable (busy): url sc://h:15002, count 3: refused",
        ),
        (
            FieldTypeConflict::new("f", "int").from("long").into(),
            "FIELD_TYPE_CONFLICT",
            "field f type conflict: type int, from long",
        ),
        (
            TableNotFound::new("t")
                .r#ref("main")
                .tables(["a", "b"])
                .in_table_list()
                .into(),
            "TABLE_NOT_FOUND.IN_TABLE_LIST",
            "table t not found (in table list): ref main, tables a, b",
        ),
        (
            BuildFeatureNotEnabled::new("distributed")
                .distributed_with(|s| s.url("http://sched:50050"))
                .into(),
            "BUILD_FEATURE_NOT_ENABLED.DISTRIBUTED",
            "build feature distributed not enabled (distributed): url http://sched:50050",
        ),
        (
            BuildFeatureNotEnabled::new("hdfs").into(),
            "BUILD_FEATURE_NOT_ENABLED",
            "build feature hdfs not enabled",
        ),
        (
            ParquetReadFailed::new("s3://lake/f.parquet", Cause::foreign("bad footer")).into(),
            "PARQUET_READ_FAILED",
            "parquet read failed: value s3://lake/f.parquet: bad footer",
        ),
        (
            InternalErrorCommit::footer_size_mismatch_with(42, 1024_u64, |s| s.file("f")).into(),
            "INTERNAL_ERROR_COMMIT.FOOTER_SIZE_MISMATCH",
            "internal error (commit): footer size mismatch: seq 42, footer 1024, file f",
        ),
        (
            InternalErrorCommit::invalid_statistics().into(),
            "INTERNAL_ERROR_COMMIT.INVALID_STATISTICS",
            "internal error (commit): invalid statistics",
        ),
        (
            LakeCorrupted::ref_parent_cycle(7).into(),
            "LAKE_CORRUPTED.REF_PARENT_CYCLE",
            "lake corrupted (ref parent cycle): seq 7",
        ),
        (
            MissingStatement::new().no_source().into(),
            "MISSING_STATEMENT.NO_SOURCE",
            "missing statement (no source)",
        ),
    ];
    for (e, name, message) in cases {
        assert_eq!(e.name(), name);
        assert_eq!(e.to_string(), message, "{name}");
    }
}

#[test]
fn metadata_comes_from_the_catalog_row() {
    let e: Error = EngineUnavailable::new("spark", "sc://h").into();
    assert_eq!(
        (e.sqlstate(), e.kind(), e.retry(), e.http(), e.class()),
        ("08006", Kind::Unknown, Retry::Call, 503, Class::Condition)
    );
    let e: Error = LakeCorrupted::ref_parent_cycle(1).into();
    assert_eq!((e.sqlstate(), e.class()), ("XX001", Class::Internal));
    assert_eq!(ColumnNotFound::SPEC.aligned, Some("spark:COLUMN_NOT_FOUND"));
    let mut names: Vec<_> = CATALOG.iter().map(|s| s.name).collect();
    let sorted = {
        let mut n = names.clone();
        n.sort_unstable();
        n
    };
    assert_eq!(names, sorted, "the catalog is ordered by name");
    names.dedup();
    assert_eq!(names.len(), CATALOG.len(), "no name twice");
}

#[test]
fn the_site_is_where_the_constructor_was_called() {
    let e = ColumnNotFound::new("c").table("t");
    assert!(e.site().file().ends_with("canon.rs"));
    assert_eq!(e.site().line(), line!() - 2);
    let e = InternalErrorCommit::table_not_found();
    assert!(
        e.site().file().ends_with("canon.rs"),
        "the site of an internal goes through its sub constructor"
    );
}

#[test]
fn a_cause_is_the_source() {
    let io = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset by peer");
    let e: Error = EngineUnavailable::new("spark", "sc://h").cause(Cause::of(io)).into();
    assert_eq!(e.source().map(ToString::to_string).as_deref(), Some("reset by peer"));
    let e: Error = ParquetReadFailed::new("f", Cause::foreign("text only")).into();
    assert!(
        e.source().is_none(),
        "a cause given as text has no error object behind it"
    );
    let e: Error = TableNotFound::new("t").r#ref("main").into();
    assert!(e.source().is_none());
}

#[test]
fn decoding_rejects_what_the_catalog_does_not_have() {
    let cases = [
        (raw("NO_SUCH_CONDITION", &[]), "unknown condition NO_SUCH_CONDITION"),
        (
            raw("COLUMN_NOT_FOUND.NO_SUCH_REASON", &[("column", "c"), ("table", "t")]),
            "COLUMN_NOT_FOUND has no subcondition NO_SUCH_REASON",
        ),
        (
            raw("TABLE_ALREADY_EXISTS.ANY", &[]),
            "TABLE_ALREADY_EXISTS has no subcondition ANY",
        ),
        (
            raw("INTERNAL_ERROR_COMMIT", &[]),
            "INTERNAL_ERROR_COMMIT requires a subcondition",
        ),
        (
            raw("COLUMN_NOT_FOUND", &[("column", "c"), ("table", "t"), ("color", "red")]),
            "COLUMN_NOT_FOUND has no parameter color",
        ),
        (
            raw("COLUMN_NOT_FOUND", &[("table", "t")]),
            "COLUMN_NOT_FOUND requires column",
        ),
        (
            raw("LAKE_CORRUPTED.REF_PARENT_CYCLE", &[("seq", "forty")]),
            "LAKE_CORRUPTED: seq: \"forty\" is not a commit_seq",
        ),
        (
            raw("INVALID_CLUSTER_KEY", &[("cluster_key", "a, b")]),
            "INVALID_CLUSTER_KEY: cluster_key: \"a, b\" is not a list",
        ),
        (
            raw(
                "POSTGRES_POOL_TIMEOUT",
                &[("postgres", "p"), ("max", "4"), ("wait", "1.5h")],
            ),
            "POSTGRES_POOL_TIMEOUT: wait: \"1.5h\" is not a duration",
        ),
        (
            raw(
                "BUILD_FEATURE_NOT_ENABLED.HDFS",
                &[("feature", "hdfs"), ("url", "http://x")],
            ),
            "BUILD_FEATURE_NOT_ENABLED has no parameter url",
        ),
    ];
    for (r, message) in cases {
        let err: DecodeError = Error::decode(&r).expect_err(&r.name);
        assert_eq!(err.to_string(), message);
    }
}

#[test]
fn an_obsolete_name_decodes_as_the_one_that_replaced_it() {
    let e = Error::decode(&raw("INTERNAL_ERROR_LAKE.REF_PARENT_CYCLE", &[("seq", "9")])).unwrap();
    assert_eq!(e.name(), "LAKE_CORRUPTED.REF_PARENT_CYCLE");
    assert_eq!(e, LakeCorrupted::ref_parent_cycle(9).into());
}

#[test]
fn error_is_small_and_thread_safe() {
    fn send_sync_static<T: Send + Sync + 'static>() {}
    send_sync_static::<Error>();
    assert_eq!(
        std::mem::size_of::<Error>(),
        2 * std::mem::size_of::<usize>(),
        "a tag and a box"
    );
    assert_eq!(std::mem::size_of::<Result<(), Error>>(), std::mem::size_of::<Error>());
}
