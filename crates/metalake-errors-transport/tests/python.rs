//! The vector of the python form: the exception of the condition, its attributes, its notes and its cause.
//!
//!     cargo test --features python     (with Python 3.11 or later; its DLL on PATH on Windows)

#![cfg(feature = "python-embed")]

mod comun;

use metalake_errors_transport::codec::python;
use pyo3::prelude::*;
use pyo3::types::PyDict;

fn with_metalake<R>(f: impl FnOnce(Python<'_>) -> PyResult<R>) -> R {
    Python::attach(|py| {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/ejemplares/python");
        py.import("sys")?.getattr("path")?.call_method1("insert", (0, dir))?;
        f(py)
    })
    .expect("python")
}

#[test]
fn the_console_case_as_a_python_exception() {
    with_metalake(|py| {
        let error = python::project(py, &comun::chained())?;
        let locals = PyDict::new(py);
        locals.set_item("e", error.value(py))?;
        py.run(
            cr#"
from metalake.errors import MetaLakeError, SequenceOutOfRange, StorageListFailed, UsageError
assert type(e) is StorageListFailed and isinstance(e, MetaLakeError), type(e)
assert str(e) == "storage list failed: the bucket said 503", str(e)
assert (e.condition, e.sqlstate, e.kind, e.retry, e.class_) == ("STORAGE_LIST_FAILED", "58030", "failed", "never", "boundary")
assert e.params == {"cause": "the bucket said 503"}, e.params
assert e.instance == "fedcba9876543210fedcba9876543210"
below = e.__cause__
assert type(below) is SequenceOutOfRange and isinstance(below, UsageError) and isinstance(below, ValueError)
assert below.params == {"table": "demo.t", "seq": "999999", "stable": "4", "value": "999999"}, below.params
assert below.__notes__ == ["REF main (crates/metalake-client/src/follow.rs:121)"], below.__notes__
"#,
            None,
            Some(&locals),
        )
    });
}

#[test]
fn a_subcondition_keeps_its_reason() {
    with_metalake(|py| {
        let error = python::project(py, &comun::table_not_found())?;
        let locals = PyDict::new(py);
        locals.set_item("e", error.value(py))?;
        py.run(
            cr#"
from metalake.errors import TableNotFound
assert type(e) is TableNotFound and e.reason == "AT_STATEMENT_START"
assert e.__notes__ == ["planning a statement (crates/metalake-datafusion/src/catalog.rs:88)",
                       "line 1, column 15 (crates/metalake-client/src/session.rs:270)"], e.__notes__
"#,
            None,
            Some(&locals),
        )
    });
}
