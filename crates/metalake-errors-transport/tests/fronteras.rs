//! The vectors of the other forms: iceberg-rest, cli, arroyo, postgres, a foreign service, a child process, the
//! DataFusion tunnel, and a library at its point.

#![cfg(feature = "datafusion")]

mod comun;

use std::error::Error as _;
use std::sync::Arc;

use datafusion_common::{Column, DataFusionError, SchemaError};
use metalake_errors::{Cause, EngineUnavailable, PostgresConnectFailed, TableSnapshotConflict};
use metalake_errors_transport::codec::entrada::Inbound;
use metalake_errors_transport::codec::{
    Undecoded, arroyo, cli, datafusion, iceberg_rest, postgres, proceso, servicio, spark,
};
use metalake_errors_transport::report::Report;

fn report(inbound: Inbound) -> Report {
    match inbound {
        Inbound::Report(r) => r,
        Inbound::Gap { gap, .. } => panic!("expected a report, got gap {gap}"),
    }
}

// ── iceberg-rest ────────────────────────────────────────────────────────────────────────────────────────────────

#[test]
fn iceberg_projects_by_object_kind_and_status() {
    let (status, body) = iceberg_rest::project(&comun::sequence_out_of_range());
    assert_eq!(status, 400);
    // Iceberg's ErrorModel: the members are the standard's, their order is not part of it.
    let expected: serde_json::Value = serde_json::from_str(concat!(
        r#"{"error":{"message":"[SEQUENCE_OUT_OF_RANGE] sequence out of range: table demo.t, seq 999999, "#,
        r#"stable 4, value 999999","type":"BadRequestException","code":400,"stack":["REF main"]}}"#
    ))
    .expect("JSON");
    assert_eq!(body, expected);
    assert_eq!(
        iceberg_rest::exception(&comun::table_not_found()),
        "NoSuchTableException"
    );
    assert_eq!(
        iceberg_rest::exception(&Report::new(TableSnapshotConflict::new("demo.t"))),
        "CommitFailedException"
    );
    let unknown = Report::new(EngineUnavailable::new("spark", "sc://spark:15002"));
    assert_eq!(iceberg_rest::exception(&unknown), "CommitStateUnknownException");
}

#[test]
fn iceberg_loss_is_the_contracts() {
    let contract = comun::contract();
    let loss: Vec<&str> = contract["boundary"]["iceberg-rest"]["loss"]
        .as_array()
        .expect("loss")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert_eq!(loss, metalake_errors_transport::generado::iceberg_rest::LOSS);
}

// ── cli ─────────────────────────────────────────────────────────────────────────────────────────────────────────

#[test]
fn cli_exit_and_stderr() {
    let end = cli::project(&comun::chained(), false);
    assert_eq!(end.exit, 1);
    assert_eq!(
        end.stderr,
        concat!(
            "metalake: [STORAGE_LIST_FAILED] storage list failed: the bucket said 503\n",
            "  caused by: [SEQUENCE_OUT_OF_RANGE] sequence out of range: table demo.t, seq 999999, stable 4, value 999999\n",
            "    REF main (crates/metalake-client/src/follow.rs:121)\n"
        )
    );
    assert_eq!(cli::project(&comun::sequence_out_of_range(), false).exit, 2);
    let json = cli::project(&comun::sequence_out_of_range(), true);
    assert_eq!(
        json.stderr,
        metalake_errors_transport::codec::problem::wire(&comun::sequence_out_of_range())
    );
}

// ── arroyo ──────────────────────────────────────────────────────────────────────────────────────────────────────

#[test]
fn arroyo_across_the_process_and_back_from_the_log() {
    let original = comun::chained();
    let connector = arroyo::encode(&original);
    assert_eq!((connector.domain, connector.retry), ("External", "NoRetry"));
    assert!(
        connector
            .error
            .starts_with("storage list failed: the bucket said 503\nmetalake-raw {")
    );
    let log = format!(
        "2026-12-09T10:00:00Z  INFO arroyo: starting\n\u{1b}[31mERROR\u{1b}[0m operator failed: {}\n",
        connector.error.replace('\n', " | ")
    );
    assert_eq!(arroyo::decode(&log), Ok(Inbound::Report(original)));
    assert_eq!(arroyo::encode(&comun::sequence_out_of_range()).domain, "User");
}

#[test]
fn arroyo_without_a_capsule_is_its_own_error() {
    let r = report(arroyo::decode("2026-12-09T10:00:00Z ERROR the controller lost the worker").expect("decodes"));
    assert_eq!(r.condition().name(), "PIPELINE_ENGINE_FAILED");
    assert_eq!(
        r.param("cause").as_deref(),
        Some("2026-12-09T10:00:00Z ERROR the controller lost the worker")
    );
}

#[test]
fn arroyo_leaves_out_whole_what_does_not_fit() {
    let long = "x".repeat(9000);
    let report = Report::new(metalake_errors::StorageListFailed::new(Cause::foreign(long.as_str())));
    let line = arroyo::line(&report);
    assert!(line.len() < 9000 && line.contains(r#""omitted":["detail","params","frames","causes"]"#));
    assert!(matches!(arroyo::decode(&line), Err(Undecoded::Malformed(_))));
}

// ── postgres ────────────────────────────────────────────────────────────────────────────────────────────────────

#[test]
fn postgres_raw_in_detail_comes_back_whole() {
    let inbound = postgres::decode(postgres::Failure::Response {
        sqlstate: "55000",
        message: "cannot drop ref main",
        detail: Some(r#"{"condition": "CANNOT_DROP_REF", "params": {"ref": "main"}}"#),
        constraint: None,
    })
    .expect("decodes");
    let r = report(inbound);
    assert_eq!(
        (r.condition().name(), r.condition().sqlstate()),
        ("CANNOT_DROP_REF".into(), "55000")
    );
    assert_eq!(r.to_string(), "cannot drop ref main");
}

#[test]
fn postgres_own_errors_are_their_reserve_conditions() {
    let inbound = postgres::decode(postgres::Failure::Response {
        sqlstate: "23505",
        message: "duplicate key value violates unique constraint \"ref_name_key\"",
        detail: Some("Key (name)=(dev) already exists."),
        constraint: None,
    })
    .expect("decodes");
    let r = report(inbound);
    assert_eq!(r.condition().name(), "POSTGRES_ERROR");
    assert_eq!(r.param("postgres_sqlstate").as_deref(), Some("23505"));
    let serialization = postgres::decode(postgres::Failure::Response {
        sqlstate: "40001",
        message: "could not serialize access due to concurrent update",
        detail: None,
        constraint: None,
    })
    .expect("decodes");
    let r = report(serialization);
    assert_eq!(r.condition().name(), "POSTGRES_SERIALIZATION_FAILED");
    let refused = report(
        postgres::decode(postgres::Failure::Response {
            sqlstate: "40001",
            message: "metalake conflict: the file was removed",
            detail: Some("CMT-7"),
            constraint: None,
        })
        .expect("decodes"),
    );
    assert_eq!(refused.param("rule").as_deref(), Some("CMT-7"));
    assert_eq!(r.condition().kind(), metalake_errors::Kind::Conflict);
    let closed =
        report(postgres::decode(postgres::Failure::Closed(Cause::foreign("connection closed"))).expect("decodes"));
    assert_eq!(closed.condition().name(), "POSTGRES_CONNECTION_LOST");
}

/// Connecting is the driver failing, not an answer of Postgres: the library form (`lib:tokio_postgres`, G5). The
/// site that connects builds the condition with the driver's error as its cause.
#[test]
fn connecting_is_the_library_form() {
    let refused = std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "error connecting to server");
    let r = Report::new(PostgresConnectFailed::new(Cause::of(refused)));
    assert_eq!(r.to_string(), "postgres connect failed: error connecting to server");
    assert_eq!(r.condition().spec().name, "POSTGRES_CONNECT_FAILED");
}

#[test]
fn postgres_unknown_raw_is_kept() {
    let decoded = postgres::decode(postgres::Failure::Response {
        sqlstate: "55000",
        message: "x",
        detail: Some(r#"{"condition": "CANNOT_DROP_EVERYTHING", "params": {}}"#),
        constraint: None,
    });
    let r = report(decoded.expect("decodes"));
    assert_eq!(r.condition().name(), "UNKNOWN_CONDITION");
    assert_eq!(r.param("condition_name").as_deref(), Some("CANNOT_DROP_EVERYTHING"));
}

// ── a foreign service ───────────────────────────────────────────────────────────────────────────────────────────

#[test]
fn a_foreign_service_by_status() {
    let answer = |status, body| servicio::Answer {
        engine: "trino",
        url: "http://trino:8080/v1/statement",
        status,
        body,
    };
    let denied = report(servicio::decode(&answer(Some(401), "Unauthorized")).expect("decodes"));
    assert_eq!(
        denied.to_string(),
        "engine trino access denied: url http://trino:8080/v1/statement, status 401: Unauthorized"
    );
    let down = report(servicio::decode(&answer(None, "connection refused")).expect("decodes"));
    assert_eq!(down.condition().name(), "ENGINE_UNAVAILABLE");
    let failed = report(
        servicio::decode(&answer(
            Some(200),
            r#"{"id": "q", "error": {"message": "line 1:1: mismatched input", "errorName": "SYNTAX_ERROR"}}"#,
        ))
        .expect("decodes"),
    );
    assert_eq!(
        failed.to_string(),
        "engine statement failed: engine trino, url http://trino:8080/v1/statement, status 200, class SYNTAX_ERROR: line 1:1: mismatched input"
    );
}

// ── a child process ─────────────────────────────────────────────────────────────────────────────────────────────

#[test]
fn a_child_process() {
    let failed = proceso::Run::Failed {
        code: Some(1),
        stderr: "  initdb: error: directory exists\n",
    };
    let r = report(proceso::decode(&failed).expect("decodes"));
    assert_eq!(
        r.to_string(),
        "postgres binary run failed: initdb: error: directory exists"
    );
    let missing = std::io::Error::new(std::io::ErrorKind::NotFound, "program not found");
    let r = report(proceso::decode(&proceso::Run::Unstarted(&missing)).expect("decodes"));
    assert_eq!(r.condition().name(), "POSTGRES_BINARY_RUN_FAILED");
}

// ── the DataFusion tunnel ───────────────────────────────────────────────────────────────────────────────────────

#[test]
fn the_tunnel_gives_back_the_same_report_however_wrapped() {
    let original = comun::sequence_out_of_range();
    let wrappings: [fn(DataFusionError) -> DataFusionError; 4] = [
        |e| e,
        |e| e.context("planning a follow"),
        |e| DataFusionError::Shared(Arc::new(e)),
        |e| DataFusionError::ArrowError(Box::new(arrow_schema::ArrowError::ExternalError(Box::new(e))), None),
    ];
    for wrap in wrappings {
        let error = wrap(datafusion::tunnel(comun::sequence_out_of_range()));
        assert!(Report::downcast(&error).is_some(), "{error}");
        assert_eq!(report(datafusion::decode(error).expect("decodes")), original);
    }
}

/// A report nested where it cannot be moved out keeps its foreign cause: the error object, not only its text.
#[test]
fn a_nested_report_keeps_its_foreign_cause() {
    let io = std::io::Error::new(std::io::ErrorKind::PermissionDenied, "the bucket said no");
    let listed = Report::new(metalake_errors::StorageListFailed::new(Cause::of(io)));
    let nested = DataFusionError::ArrowError(
        Box::new(arrow_schema::ArrowError::ExternalError(Box::new(datafusion::tunnel(
            listed,
        )))),
        None,
    );
    let back = report(datafusion::decode(nested).expect("decodes"));
    let io = back
        .source()
        .and_then(|e| e.downcast_ref::<std::io::Error>())
        .expect("the io::Error, whole");
    assert_eq!(io.kind(), std::io::ErrorKind::PermissionDenied);
}

#[test]
fn datafusions_own_errors() {
    let field = |relation: Option<&str>| {
        DataFusionError::SchemaError(
            Box::new(SchemaError::FieldNotFound {
                field: Box::new(Column::new(relation, "nope")),
                valid_fields: vec![],
            }),
            Box::new(None),
        )
    };
    let r = report(datafusion::decode(field(Some("demo.t"))).expect("decodes"));
    assert_eq!(r.to_string(), "column nope not found: table demo.t");
    // Without a relation, COLUMN_NOT_FOUND leaves its table out: it is optional, and nothing is guessed (CT10).
    let r = report(datafusion::decode(field(None)).expect("decodes"));
    assert_eq!(r.to_string(), "column nope not found");
    let other = DataFusionError::Plan("no plan".into());
    let r = report(datafusion::decode(other).expect("decodes"));
    assert_eq!(r.condition().name(), "DATAFUSION_ERROR");
}

// ── a library, at its point ─────────────────────────────────────────────────────────────────────────────────────

#[test]
fn a_library_enters_once_as_its_condition_with_the_error_as_cause() {
    let report = comun::lake_file_read_failed("/no/such/metalake.toml").expect_err("no such file");
    assert_eq!(report.condition().name(), "LAKE_FILE_READ_FAILED");
    let io = report
        .source()
        .and_then(|e| e.downcast_ref::<std::io::Error>())
        .expect("the io::Error");
    assert_eq!(io.kind(), std::io::ErrorKind::NotFound);
}

// ── the engines and the cloud: Spark Connect, Flink, an engine run here, a credential endpoint ─────────────────

fn spark_failure<'a>(code: i32, class: Option<&'a str>, state: Option<&'a str>) -> spark::Failure<'a> {
    spark::Failure {
        engine: "spark",
        url: "sc://spark:15002",
        code,
        message: "[TABLE_OR_VIEW_NOT_FOUND] The table `nope` cannot be found.",
        error_class: class,
        sql_state: state,
    }
}

#[test]
fn spark_connect_by_code_and_class() {
    let down = report(spark::decode(&spark_failure(14, None, None)).expect("decodes"));
    assert_eq!(down.condition().name(), "ENGINE_UNAVAILABLE");
    let denied = report(spark::decode(&spark_failure(16, None, None)).expect("decodes"));
    assert_eq!(denied.condition().name(), "ENGINE_ACCESS_DENIED");
    let gone = report(spark::decode(&spark_failure(2, Some("INVALID_HANDLE.SESSION_CHANGED"), None)).expect("decodes"));
    assert_eq!(gone.condition().name(), "ENGINE_SESSION_EXPIRED");
    let failed =
        report(spark::decode(&spark_failure(2, Some("TABLE_OR_VIEW_NOT_FOUND"), Some("42P01"))).expect("decodes"));
    assert_eq!(failed.condition().name(), "ENGINE_STATEMENT_FAILED");
    assert_eq!(failed.param("error_class").as_deref(), Some("TABLE_OR_VIEW_NOT_FOUND"));
    assert_eq!(failed.param("engine_sqlstate").as_deref(), Some("42P01"));
    assert_eq!(failed.param("engine").as_deref(), Some("spark"));
}

fn http<'a>(engine: &'a str, status: Option<u16>, body: &'a str) -> servicio::Answer<'a> {
    servicio::Answer {
        engine,
        url: "http://host:8083/v1/sessions",
        status,
        body,
    }
}

#[test]
fn flink_by_status() {
    let down = report(servicio::flink(&http("flink", None, "connection refused")).expect("decodes"));
    assert_eq!(down.condition().name(), "ENGINE_UNAVAILABLE");
    let failed = report(servicio::flink(&http("flink", Some(500), "ValidationException: no table")).expect("decodes"));
    assert_eq!(failed.condition().name(), "ENGINE_STATEMENT_FAILED");
    assert_eq!(failed.param("status").as_deref(), Some("500"));
}

#[test]
fn a_cloud_credential_endpoint() {
    let r = report(servicio::cloud(&http("aws", Some(403), "AccessDenied")).expect("decodes"));
    assert_eq!(r.condition().name(), "CLOUD_CREDENTIAL_FAILED");
    assert_eq!(r.param("status").as_deref(), Some("403"));
    assert_eq!(r.param("cause").as_deref(), Some("AccessDenied"));
}

#[test]
fn an_engine_run_here() {
    let r = report(
        proceso::engine(
            &proceso::Run::Failed {
                code: Some(1),
                stderr: "Catalog Error: Table nope does not exist
",
            },
            "duckdb",
        )
        .expect("decodes"),
    );
    assert_eq!(r.condition().name(), "ENGINE_STATEMENT_FAILED");
    assert_eq!(r.param("engine").as_deref(), Some("duckdb"));
    assert_eq!(
        r.param("cause").as_deref(),
        Some("Catalog Error: Table nope does not exist")
    );
}

// ── the parquet tunnel ──────────────────────────────────────────────────────────────────────────────────────────

#[cfg(feature = "parquet")]
#[test]
fn parquet_tunnels_a_report_and_names_its_own_errors() {
    use metalake_errors_transport::codec::parquet;
    let report = Report::new(EngineUnavailable::new("e", "http://e").cause(Cause::foreign("down")));
    let back = parquet::decode(parquet::tunnel(report.clone()), parquet::Side::Read("f.parquet"));
    assert_eq!(back.condition().name(), "ENGINE_UNAVAILABLE");
    assert_eq!(back.instance(), report.instance());
    let own = ::parquet::errors::ParquetError::General("bad page".into());
    let read = parquet::decode(own, parquet::Side::Read("f.parquet"));
    assert_eq!(read.condition().name(), "PARQUET_READ_FAILED");
    assert_eq!(read.param("value").as_deref(), Some("f.parquet"));
    let own = ::parquet::errors::ParquetError::General("disk full".into());
    let written = parquet::decode(own, parquet::Side::Write(None));
    assert_eq!(written.condition().name(), "PARQUET_WRITE_FAILED");
}
