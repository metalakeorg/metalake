use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyDict;

use crate::codec::problem;
use crate::report::Report;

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

impl From<Report> for PyErr {
    fn from(report: Report) -> Self {
        Python::attach(|py| project(py, &report).unwrap_or_else(|_| PyRuntimeError::new_err(report.to_string())))
    }
}
