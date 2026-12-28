use metalake_client::Error;
use metalake_errors::{Cause, PythonExceptionBuildFailed};
use metalake_errors_transport::report::Report;
use pyo3::prelude::*;

const RECONNECT: &str = "if its server stopped, `connect` again";

pub fn to_python(py: Python<'_>, error: Error) -> PyErr {
    let raised = (|| -> PyResult<PyErr> {
        let exception = metalake_errors_transport::codec::python::project(py, &error)?;
        if error.is("POSTGRES_CONNECTION_LOST") || error.is("POSTGRES_CONNECT_FAILED") {
            exception.value(py).call_method1("add_note", (RECONNECT,))?;
        }
        Ok(exception)
    })();
    raised.unwrap_or_else(|e| pyo3::PyErr::from(Report::new(PythonExceptionBuildFailed::new(Cause::of(e)))))
}

/// Returns the exception of an error condition raised in Python.
///
/// The arguments are the name of the condition, `NAME` or `NAME.REASON`, and its parameters in wire format. The
/// extension builds the exception, and renders its message from the template of the condition.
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
    let decoded = metalake_errors::Error::decode(&raw)
        .unwrap_or_else(|_| metalake_errors_transport::codec::entrada::unknown(&raw));
    let exception = metalake_errors_transport::codec::python::project(py, &Report::new(decoded))?;
    Ok(exception.value(py).clone().unbind())
}
