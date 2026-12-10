//! A failure as the exception of its condition, through the transport's python codec: the class of its condition,
//! which extends the class of its kind (`metalake/errors.py`), one for one with the exit codes of the command line.

use metalake_client::Error;
use metalake_errors::{Cause, PythonExceptionBuildFailed};
use metalake_errors_transport::report::Report;
use pyo3::prelude::*;

/// What a long-lived program needs to hear of a server that went away, which a command never meets: it brings one up.
const RECONNECT: &str = "if its server stopped, `connect` again";

pub fn to_python(py: Python<'_>, error: Error) -> PyErr {
    let raised = (|| -> PyResult<PyErr> {
        let exception = metalake_errors_transport::codec::python::project(py, &error)?;
        if error.is("POSTGRES_CONNECTION_LOST") {
            exception.value(py).call_method1("add_note", (RECONNECT,))?;
        }
        Ok(exception)
    })();
    raised.unwrap_or_else(|e| pyo3::PyErr::from(Report::new(PythonExceptionBuildFailed::new(Cause::of(e)))))
}
