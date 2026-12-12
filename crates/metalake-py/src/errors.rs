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
        // A server that stopped is a connection lost while in use, or one that no longer opens.
        if error.is("POSTGRES_CONNECTION_LOST") || error.is("POSTGRES_CONNECT_FAILED") {
            exception.value(py).call_method1("add_note", (RECONNECT,))?;
        }
        Ok(exception)
    })();
    raised.unwrap_or_else(|e| pyo3::PyErr::from(Report::new(PythonExceptionBuildFailed::new(Cause::of(e)))))
}

/// The exception of a condition the Python side raises, by its name (`NAME` or `NAME.REASON`) and its parameters in
/// their wire form: built here, so that its message is the catalog's, rendered once, as every other failure's.
#[pyfunction]
#[pyo3(name = "_raised")]
pub fn raised(
    py: Python<'_>,
    condition: String,
    params: std::collections::BTreeMap<String, String>,
) -> PyResult<Py<pyo3::exceptions::PyBaseException>> {
    let raw = metalake_errors::Raw {
        name: condition,
        params: params.into_iter().collect(),
    };
    // A name the catalog does not have is UNKNOWN_CONDITION, as the Postgres codec answers one.
    let decoded = metalake_errors::Error::decode(&raw)
        .unwrap_or_else(|_| metalake_errors_transport::codec::entrada::unknown(&raw));
    let exception = metalake_errors_transport::codec::python::project(py, &Report::new(decoded))?;
    Ok(exception.value(py).clone().unbind())
}
