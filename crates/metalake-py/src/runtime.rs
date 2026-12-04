use std::future::Future;
use std::sync::Mutex;
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::time::Duration;

use metalake_client::Error;
use pyo3::prelude::*;
use tokio::runtime::{Builder, Runtime};
use tokio::task::AbortHandle;

use crate::errors::to_python;

pub const PATIENCE: Duration = Duration::from_millis(100);

static RUNTIME: Mutex<Option<(u32, &'static Runtime)>> = Mutex::new(None);

fn runtime() -> &'static Runtime {
    let mut current = RUNTIME.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let process = std::process::id();
    match *current {
        Some((owner, runtime)) if owner == process => runtime,
        _ => {
            let built = Builder::new_multi_thread().enable_all().build();
            let runtime: &'static Runtime = Box::leak(Box::new(built.expect("a runtime starts")));
            *current = Some((process, runtime));
            runtime
        }
    }
}

fn forked() -> bool {
    let current = RUNTIME.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    current.is_some_and(|(owner, _)| owner != std::process::id())
}

pub fn spawn<F>(future: F) -> AbortHandle
where
    F: Future<Output = ()> + Send + 'static,
{
    runtime().spawn(future).abort_handle()
}

pub fn wait<F>(py: Python<'_>, future: F) -> PyResult<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    if cfg!(target_os = "macos") && forked() {
        let message = "a process forked from one that used metalake cannot connect on macOS: start it with `spawn`";
        return Err(to_python(py, Error::usage(message)));
    }
    let (sender, mut receiver) = channel();
    let task = spawn(async move {
        let _ = sender.send(future.await);
    });
    loop {
        let waited = &mut receiver;
        match py.detach(move || waited.recv_timeout(PATIENCE)) {
            Ok(answer) => return Ok(answer),
            Err(RecvTimeoutError::Timeout) => {
                if let Err(interrupted) = py.check_signals() {
                    task.abort();
                    return Err(interrupted);
                }
            }
            // convert panics so `except Exception` catches them
            Err(RecvTimeoutError::Disconnected) => {
                return Err(to_python(
                    py,
                    Error::failed("a task of metalake panicked: this is a bug"),
                ));
            }
        }
    }
}
