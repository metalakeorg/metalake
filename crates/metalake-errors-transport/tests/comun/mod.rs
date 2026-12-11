//! What the exemplars' tests share: the representative reports, built with fixed frames and instance so that every
//! wire form is known to the byte.

#![allow(dead_code)]

use metalake_errors::{Cause, CommitSeq, LakeFileReadFailed, SequenceOutOfRange, StorageListFailed, TableNotFound};
use metalake_errors_transport::generado::concept::Concept;
use metalake_errors_transport::report::{Frame, FrameKind, Instance, Report};

/// The instance of every report built here.
pub const INSTANCE: &str = "0123456789abcdef0123456789abcdef";

/// The console's case: `follow t --after 999999`, with the frame the client attaches.
pub fn sequence_out_of_range() -> Report {
    let condition = SequenceOutOfRange::new("demo.t", CommitSeq(999_999), CommitSeq(4), "999999");
    Report::decoded(
        condition.into(),
        vec![Frame::decoded(
            FrameKind::object(Concept::Ref, "main"),
            "crates/metalake-client/src/follow.rs".into(),
            121,
        )],
        None,
        Instance::parse(INSTANCE).expect("an instance"),
    )
}

/// A table that does not exist, with an optional parameter and a subcondition, an operation and a span.
pub fn table_not_found() -> Report {
    let condition = TableNotFound::new("demo.missing")
        .r#ref("main")
        .namespace("demo")
        .at_statement_start();
    Report::decoded(
        condition.into(),
        vec![
            Frame::decoded(
                FrameKind::operation("planning a statement"),
                "crates/metalake-datafusion/src/catalog.rs".into(),
                88,
            ),
            Frame::decoded(
                FrameKind::span(1, 15),
                "crates/metalake-client/src/session.rs".into(),
                270,
            ),
        ],
        None,
        Instance::parse(INSTANCE).expect("an instance"),
    )
}

/// A boundary condition with a foreign cause, caused by the console's case: a chain of two reports.
pub fn chained() -> Report {
    let below = sequence_out_of_range();
    Report::decoded(
        StorageListFailed::new(Cause::foreign("the bucket said 503")).into(),
        vec![],
        Some(below),
        Instance::parse("fedcba9876543210fedcba9876543210").expect("an instance"),
    )
}

/// A library's error at the point that meets it: the canonical form of a boundary point.
pub fn lake_file_read_failed(path: &str) -> Result<Vec<u8>, Report> {
    std::fs::read(path).map_err(|e| Report::new(LakeFileReadFailed::new(path, Cause::of(e))))
}

/// The `transport.toml` of the contract.
pub fn contract() -> toml_edit::DocumentMut {
    let text = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/transport.toml")).expect("transport.toml");
    text.parse().expect("transport.toml parses")
}
