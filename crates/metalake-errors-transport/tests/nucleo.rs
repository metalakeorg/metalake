//! The core: the capsule keeps its condition, its frames grow in order, its chain is one, and it survives tunnels.

mod comun;

use std::error::Error as _;
use std::sync::Arc;

use metalake_errors::{Cause, StorageListFailed};
use metalake_errors_transport::generado::concept::Concept;
use metalake_errors_transport::report::{FrameKind, Report};

#[test]
fn one_pointer_wide() {
    assert_eq!(size_of::<Report>(), size_of::<usize>());
    assert_eq!(size_of::<Result<(), Report>>(), size_of::<usize>());
}

#[test]
fn attach_adds_frames_in_order_and_keeps_the_condition() {
    let report = comun::sequence_out_of_range();
    let before = report.condition().to_raw();
    let report = report
        .attach(FrameKind::object(Concept::Table, "demo.t"))
        .attach(FrameKind::operation("following a table"));
    assert_eq!(report.condition().to_raw(), before);
    let kinds: Vec<String> = report.frames().iter().map(|f| f.kind().to_string()).collect();
    assert_eq!(kinds, ["REF main", "TABLE demo.t", "following a table"]);
    let (file, _) = report.frames()[2].site();
    assert!(file.ends_with("nucleo.rs"), "attach records its caller: {file}");
}

#[test]
fn the_text_is_the_message_only() {
    let report = comun::chained();
    assert_eq!(report.to_string(), "storage list failed: the bucket said 503");
}

#[test]
fn one_chain_report_below_then_the_foreign_error() {
    let report = comun::chained();
    let below = report.source().expect("the report below");
    assert_eq!(
        below.to_string(),
        "sequence out of range: table demo.t, seq 999999, stable 4, value 999999"
    );
    assert_eq!(report.chain().count(), 2);

    let io = std::io::Error::other("disk on fire");
    let leaf = Report::new(StorageListFailed::new(Cause::of(io)));
    let foreign = leaf.source().expect("the foreign error");
    assert!(foreign.downcast_ref::<std::io::Error>().is_some());
}

#[test]
fn downcast_finds_the_report_through_boxes_arcs_and_wrappers() {
    let report = comun::sequence_out_of_range();
    let instance = report.instance();
    let boxed: Box<dyn std::error::Error + Send + Sync> = Box::new(report);
    assert_eq!(Report::downcast(boxed.as_ref()).map(Report::instance), Some(instance));

    let shared: Box<dyn std::error::Error + Send + Sync> = Box::new(Arc::new(comun::table_not_found()));
    assert!(Report::downcast(shared.as_ref()).is_some());

    let wrapped = std::io::Error::other(comun::chained());
    let found = Report::downcast(&wrapped).expect("the report inside io::Error");
    assert_eq!(found.condition().name(), "STORAGE_LIST_FAILED");
}
