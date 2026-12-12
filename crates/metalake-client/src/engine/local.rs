//! Engines that run on this machine, as a library: DuckDB. They are Python's, so they run where `metalake` was
//! installed with pip, whose extension says how when it loads ([`set_local_runner`]): the same call a notebook makes,
//! `lake.iceberg.duckdb()`, in a process of its own, so that an engine that fails as native code fails ends that
//! process and not this one ([`LocalFailure::Stopped`]). A `metalake` built alone has no Python, and says so.
//!
//! The lake reaches the engine as a notebook's does: its Iceberg server on this machine, started if it is not. Each of
//! the lake's catalogs is attached by its own name, as Spark and Flink are given them; then `USE "workspace"."default"`,
//! so that `ventas.eu.t`, `demo.t` and `t` are the same tables they are on the lake's own engine.

use std::sync::{Arc, OnceLock};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use metalake_errors::{Cause, EngineStatementFailed, InternalErrorTask, LocalEngineNotFound, LocalEngineProcessFailed};

use super::Using;
use crate::iceberg::Engine;
use crate::{Error, Lake, Prepared, Result};

/// The engines that run on this machine, each statement in a worker process.
pub const LOCAL: [&str; 1] = ["duckdb"];

/// Why a local engine did not answer.
#[derive(Debug, Clone)]
pub enum LocalFailure {
    /// A condition of MetaLake the worker raised (a library missing or too old): whole, as it raised it.
    Raised(Error),
    /// The engine is not installed in this Python: what to install says how.
    Missing(String),
    /// The engine refused the statement, in its words.
    Failed(String),
    /// The process the engine runs in ended while it ran the statement: how it ended, as [`how_it_ended`] says.
    Stopped(String),
    /// There is no Python to run the engine in.
    NoPython,
    /// The process the engine runs in did not start: why.
    NotStarted(String),
}

/// How a process ended, in words: what an engine's native code does when it fails is end its process, by a code
/// Windows gives or a signal Unix sends.
pub fn how_it_ended(status: std::process::ExitStatus) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            let name = match signal {
                4 => "illegal instruction",
                6 => "aborted",
                7 | 10 => "bus error",
                9 => "killed",
                11 => "segmentation fault",
                _ => "signal",
            };
            return format!("{name} (signal {signal})");
        }
    }
    match status.code() {
        Some(code) => {
            let name = match code as u32 {
                0xC000_001D => "illegal instruction",
                0xC000_0005 => "access violation",
                0xC000_00FD => "stack overflow",
                0xC000_0409 => "stack buffer overrun",
                _ if code < 0 => "fault",
                _ => "exited",
            };
            if code < 0 {
                format!("{name} (0x{:08x})", code as u32)
            } else {
                format!("{name} (code {code})")
            }
        }
        None => "ended".into(),
    }
}

/// Runs one statement on a local engine: the engine's name, the statements that connect it to the lake (run once per
/// connection), and the statement. It answers the statement's rows.
pub type LocalRunner = Arc<
    dyn Fn(&str, &[String], &str) -> std::result::Result<(SchemaRef, Vec<RecordBatch>), LocalFailure> + Send + Sync,
>;

static RUNNER: OnceLock<LocalRunner> = OnceLock::new();

/// Says how this process runs a local engine, once; later calls change nothing.
pub fn set_local_runner(runner: LocalRunner) {
    let _ = RUNNER.set(runner);
}

/// One statement `USING` a local engine, on `lake`, the session reading `on`.
pub(crate) async fn run_local(lake: &Lake, on: &str, using: &Using) -> Result<Prepared> {
    let runner = RUNNER
        .get()
        .cloned()
        .ok_or_else(|| Error::new(LocalEngineNotFound::new(using.engine.to_string()).python_not_found()))?;
    // On the session's ref: its namespaces and tables, as the selector of whatever face runs it says (I6). The
    // worker keeps a connection per setup, and the ref and its catalogs are part of it, so that one ref's connection is
    // never another's, and a catalog made since is attached by the next statement.
    // Each of the lake's catalogs under its own name, as Spark and Flink are given them (I7): `ventas.eu.t` is the
    // lake's `ventas.eu.t` here too. Only the catalogs the ref has: a lake whose `default` was dropped attaches none.
    let namespaces = lake.find_ref(on).await?.namespaces().await?;
    let names = crate::catalogs_sql::catalogs_in(&namespaces);
    let target = lake.iceberg().target().await?;
    let mut setup: Vec<String> = Vec::new();
    for (_, profile) in super::catalog_profiles(Engine::DuckDb, &target, on, names)? {
        // Each profile loads the extension first: once is enough.
        for statement in profile.statements() {
            if !setup.contains(&statement) {
                setup.push(statement);
            }
        }
    }
    // A name without its catalog is in `workspace.default`, as on the lake's own engine (I7): a bare `t` is
    // `workspace.default.t`, and `demo.t` the schema `demo`'s. A ref without that schema has no such names: DuckDB
    // says the table is not there, as the lake's own engine does.
    let (catalog, schema) = (metalake::path::DEFAULT_CATALOG, metalake::path::DEFAULT_NAMESPACE);
    if namespaces.iter().any(|row| row.namespace == [catalog, schema]) {
        setup.push(format!("USE \"{catalog}\".\"{schema}\""));
    }
    let (engine, sql) = (using.engine.clone(), using.sql.clone());
    let answered = tokio::task::spawn_blocking(move || runner(&engine, &setup, &sql))
        .await
        .map_err(|e| Error::new(InternalErrorTask::engine_or_pipeline_with(|s| s.cause(Cause::of(e)))))?;
    let (schema, batches) = answered.map_err(|failure| match failure {
        LocalFailure::Raised(raised) => raised,
        LocalFailure::Missing(_) => Error::new(LocalEngineNotFound::new(using.engine.to_string()).package_not_found()),
        LocalFailure::Failed(said) => Error::new(
            EngineStatementFailed::new(metalake_errors::Cause::foreign(said.to_string())).engine(&using.engine),
        ),
        LocalFailure::Stopped(how) => Error::new(LocalEngineProcessFailed::new(
            using.engine.to_string(),
            metalake_errors::Cause::foreign(how.to_string()),
        )),
        LocalFailure::NoPython => Error::new(LocalEngineNotFound::new(using.engine.to_string()).python_not_found()),
        LocalFailure::NotStarted(why) => Error::new(LocalEngineProcessFailed::new(
            using.engine.to_string(),
            metalake_errors::Cause::foreign(why),
        )),
    })?;
    Prepared::from_batches(schema, batches)
}

#[cfg(test)]
mod tests {
    use super::how_it_ended;

    #[cfg(windows)]
    #[test]
    fn a_process_ended_by_windows_is_said_by_its_code() {
        use std::os::windows::process::ExitStatusExt;
        let ended = |code: u32| how_it_ended(std::process::ExitStatus::from_raw(code));
        assert_eq!(ended(0xC000_001D), "illegal instruction (0xc000001d)");
        assert_eq!(ended(0xC000_0005), "access violation (0xc0000005)");
        assert_eq!(ended(1), "exited (code 1)");
    }

    #[cfg(unix)]
    #[test]
    fn a_process_ended_by_a_signal_is_said_by_it() {
        use std::os::unix::process::ExitStatusExt;
        let ended = |raw: i32| how_it_ended(std::process::ExitStatus::from_raw(raw));
        assert_eq!(ended(4), "illegal instruction (signal 4)");
        assert_eq!(ended(11), "segmentation fault (signal 11)");
        assert_eq!(ended(1 << 8), "exited (code 1)");
    }
}
