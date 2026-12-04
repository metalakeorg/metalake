use std::sync::{Arc, OnceLock};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;

use super::Using;
use crate::iceberg::Engine;
use crate::{Error, Lake, Prepared, Result};

pub const LOCAL: [&str; 1] = ["duckdb"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocalFailure {
    Missing(String),
    Failed(String),
    Stopped(String),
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
    let runner = RUNNER.get().cloned().ok_or_else(|| {
        Error::usage(format!(
            "USING {} runs in the Python metalake is installed in: pip install \"metalake[{}]\", and run it from there",
            using.engine, using.engine
        ))
    })?;
    // one connection per (setup, ref): refs never share one
    let catalog = metalake::path::DEFAULT_CATALOG;
    let profile = lake
        .iceberg()
        .profile_on(Engine::DuckDb, crate::CATALOG, on, catalog)
        .await?;
    let mut setup = profile.statements();
    // a lake has no `main` schema; bare `t` resolves to default.default.t
    setup.push(format!("USE {}.{}", crate::CATALOG, metalake::path::DEFAULT_NAMESPACE));
    let (engine, sql) = (using.engine.clone(), using.sql.clone());
    let answered = tokio::task::spawn_blocking(move || runner(&engine, &setup, &sql))
        .await
        .map_err(|e| Error::failed(format!("USING {}: {e}", using.engine)))?;
    let (schema, batches) = answered.map_err(|failure| match failure {
        LocalFailure::Missing(said) => Error::usage(said),
        LocalFailure::Failed(said) => Error::failed(format!("{}: {said}", using.engine)),
        LocalFailure::Stopped(how) => Error::failed(format!(
            "{engine} stopped: {how}; the next USING {engine} starts it again",
            engine = using.engine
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
