use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use metalake_client::Error;
use pyo3::prelude::*;

use crate::errors::to_python;

#[derive(Debug, Clone)]
pub struct Owner {
    process: u32,
    closed: Arc<AtomicBool>,
}

impl Owner {
    pub fn here() -> Self {
        Self {
            process: std::process::id(),
            closed: Arc::default(),
        }
    }

    pub fn close(&self) -> bool {
        !self.closed.swap(true, Ordering::AcqRel)
    }

    pub fn check(&self, py: Python<'_>, what: &str) -> PyResult<()> {
        if self.process != std::process::id() {
            let message = format!("this {what} was opened in another process: connect again in this one");
            return Err(to_python(py, Error::usage(message)));
        }
        if self.closed.load(Ordering::Acquire) {
            let message = format!("this {what} belongs to a closed Lake: connect again");
            return Err(to_python(py, Error::usage(message)));
        }
        Ok(())
    }
}
