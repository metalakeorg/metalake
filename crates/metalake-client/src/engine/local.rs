use std::sync::{Arc, OnceLock};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use metalake_errors::{Cause, EngineStatementFailed, InternalErrorTask, LocalEngineNotFound, LocalEngineProcessFailed};

use super::Using;
use crate::iceberg::Engine;
use crate::{Error, Lake, Prepared, Result};

pub const LOCAL: [&str; 1] = ["duckdb"];

#[derive(Debug, Clone)]
pub enum LocalFailure {
    Raised(Error),
    Missing(String),
    Failed(String),
    Stopped(String),
    NoPython,
    NotStarted(String),
}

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

pub type LocalRunner = Arc<
    dyn Fn(&str, &[String], &str) -> std::result::Result<(SchemaRef, Vec<RecordBatch>), LocalFailure> + Send + Sync,
>;

static RUNNER: OnceLock<LocalRunner> = OnceLock::new();

pub fn set_local_runner(runner: LocalRunner) {
    let _ = RUNNER.set(runner);
}

pub(crate) async fn run_local(lake: &Lake, on: &str, using: &Using) -> Result<Prepared> {
    let runner = RUNNER
        .get()
        .cloned()
        .ok_or_else(|| Error::new(LocalEngineNotFound::new(using.engine.to_string()).python_not_found()))?;
    let namespaces = lake.find_ref(on).await?.namespaces().await?;
    let names = crate::catalogs_sql::catalogs_in(&namespaces);
    let target = lake.iceberg().target().await?;
    let mut setup: Vec<String> = Vec::new();
    for (_, profile) in super::catalog_profiles(Engine::DuckDb, &target, on, names)? {
        for statement in profile.statements() {
            if !setup.contains(&statement) {
                setup.push(statement);
            }
        }
    }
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
