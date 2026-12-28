use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use metalake_client::Error;
use metalake_errors::{LakeNotOpen, LakeProcessMismatch};
use pyo3::prelude::*;

use crate::errors::to_python;

#[derive(Debug, Clone)]
pub struct Owner {
    process: u32,
    closed: Arc<AtomicBool>,
    lake: Arc<str>,
}

impl Owner {
    pub fn here(lake: &str) -> Self {
        Self {
            process: std::process::id(),
            closed: Arc::default(),
            lake: Arc::from(lake),
        }
    }

    pub fn close(&self) -> bool {
        !self.closed.swap(true, Ordering::AcqRel)
    }

    pub fn check(&self, py: Python<'_>, what: &str) -> PyResult<()> {
        if self.process != std::process::id() {
            return Err(to_python(
                py,
                Error::new(
                    LakeProcessMismatch::new(std::process::id().to_string(), self.process.to_string()).object(what),
                ),
            ));
        }
        if self.closed.load(Ordering::Acquire) {
            return Err(to_python(py, Error::new(LakeNotOpen::new(&*self.lake).object(what))));
        }
        Ok(())
    }
}
