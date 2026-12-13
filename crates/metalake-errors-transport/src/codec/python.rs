//! The python codec, written by hand (CT1): a report as the exception of its condition. The class comes from the
//! generated `metalake.errors` (one per condition, extending the class of its kind); the message is its argument;
//! the occurrence its attributes; each frame a note (PEP 678), what it says without where in the source it was added,
//! which a traceback shows its reader for nothing; the report below its `__cause__`.

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyDict;

use crate::codec::problem;
use crate::report::Report;

/// A report as the Python exception of its condition.
///
/// # Errors
///
/// The Python error of importing `metalake.errors` or building the exception, should either fail.
pub fn project(py: Python<'_>, report: &Report) -> PyResult<PyErr> {
    let c = report.condition();
    let class = py.import("metalake.errors")?.call_method1("lookup", (c.spec().name,))?;
    let params = PyDict::new(py);
    for (name, value) in c.params() {
        params.set_item(name, value)?;
    }
    let kwargs = PyDict::new(py);
    kwargs.set_item("condition", c.name())?;
    kwargs.set_item("params", params)?;
    kwargs.set_item("instance", report.instance().to_string())?;
    kwargs.set_item("site", problem::site(report))?;
    if let Some(rule) = report.rule() {
        kwargs.set_item("rule", rule)?;
    }
    let exception = class.call((c.message(),), Some(&kwargs))?;
    for frame in report.frames() {
        exception.call_method1("add_note", (frame.kind().to_string(),))?;
    }
    if let Some(below) = report.cause() {
        exception.setattr("__cause__", project(py, below)?.value(py))?;
    }
    Ok(PyErr::from_value(exception))
}

/// A report raised to Python where the code built a `PyErr` (the bridge of the migration, until the Python boundary
/// projects every error): the exception of its condition, or, should `metalake.errors` not be there yet, a
/// `RuntimeError` with its message.
impl From<Report> for PyErr {
    fn from(report: Report) -> Self {
        Python::attach(|py| project(py, &report).unwrap_or_else(|_| PyRuntimeError::new_err(report.to_string())))
    }
}
