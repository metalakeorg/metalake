//! The library of the Python package: one copy of everything Rust, which `import metalake` and the `metalake` command
//! both load, since a wheel with a binary beside it would carry the engine twice.

mod engine;
mod errors;
mod follow;
mod iceberg;
mod info;
mod lake;
mod local;
mod owner;
mod pipeline;
mod result;
mod runtime;
mod table;
mod writer;

use std::ffi::OsString;

use pyo3::prelude::*;

/// Runs a command line, its first argument being the program's name, and answers the code to exit with.
#[pyfunction]
fn cli(py: Python<'_>, args: Vec<OsString>) -> i32 {
    py.detach(|| metalake_cli::main(args))
}

#[pymodule]
fn _metalake(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add("__version__", env!("CARGO_PKG_VERSION"))?;
    // MetaLake's command line lives in this extension, so a server this process starts runs as `python -m metalake`.
    let python: OsString = module.py().import("sys")?.getattr("executable")?.extract()?;
    metalake_client::server::set_launcher(vec![python.clone(), "-m".into(), "metalake".into()]);
    // `USING duckdb` from any face of this process: the call a notebook makes, in a worker on this same Python.
    local::set_python(python);
    metalake_client::set_local_runner(std::sync::Arc::new(local::run));
    module.add_class::<lake::PyLake>()?;
    module.add_class::<iceberg::PyIceberg>()?;
    module.add_class::<iceberg::PyIcebergTable>()?;
    module.add_class::<iceberg::PyProfile>()?;
    module.add_class::<info::PyRef>()?;
    module.add_class::<info::PyCommit>()?;
    module.add_class::<info::PyDone>()?;
    module.add_class::<info::PyMerged>()?;
    module.add_class::<info::PyRegistered>()?;
    module.add_class::<info::PyRegisteredSchema>()?;
    module.add_class::<info::PySnapshot>()?;
    module.add_class::<info::PyStatus>()?;
    module.add_class::<table::PyTable>()?;
    module.add_class::<table::PyWritten>()?;
    module.add_class::<follow::PyFollower>()?;
    module.add_class::<follow::PyStep>()?;
    module.add_class::<writer::PyWriter>()?;
    module.add_class::<pipeline::PyPipeline>()?;
    module.add_class::<engine::PyEngine>()?;
    module.add_class::<result::QueryResult>()?;
    module.add_class::<result::PyBatch>()?;
    module.add_class::<result::Batches>()?;
    module.add_function(wrap_pyfunction!(lake::connect, module)?)?;
    module.add_function(wrap_pyfunction!(lake::init, module)?)?;
    module.add_function(wrap_pyfunction!(lake::migrate, module)?)?;
    module.add_function(wrap_pyfunction!(lake::stop, module)?)?;
    module.add_function(wrap_pyfunction!(errors::raised, module)?)?;
    module.add_function(wrap_pyfunction!(cli, module)?)
}
