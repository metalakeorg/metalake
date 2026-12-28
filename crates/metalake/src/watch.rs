use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use metalake_errors::InternalErrorTask;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::recovery::repeat;
use crate::{Catalog, Error, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mark {
    pub seq: i64,
    pub recent: i64,
    pub deleted: i64,
}

#[derive(Debug)]
pub struct Watch {
    catalog: Catalog,
    every: Duration,
    due: Instant,
    last: Option<Mark>,
}

impl Catalog {
    pub async fn mark(&self) -> Result<Mark> {
        let (seq, recent, deleted) = repeat!(self, session => self.protocol().mark(&session).await)?;
        Ok(Mark { seq, recent, deleted })
    }

    pub async fn watch(&self, every: Duration) -> Result<Watch> {
        Ok(Watch {
            catalog: self.clone(),
            every,
            due: Instant::now() + every,
            last: None,
        })
    }
}

impl Watch {
    pub async fn next(&mut self) -> Result<Mark> {
        loop {
            if self.last.is_some() {
                tokio::time::sleep_until(self.due).await;
                self.due = Instant::now() + self.every;
            }
            let mark = self.catalog.mark().await?;
            if self.last != Some(mark) {
                self.last = Some(mark);
                return Ok(mark);
            }
        }
    }
}

const BACKOFF: Duration = Duration::from_secs(1);
const MOST_BACKOFF: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub(crate) struct Hub {
    marks: watch::Receiver<Option<Mark>>,
    task: JoinHandle<()>,
}

impl Drop for Hub {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) type Shared = Mutex<Weak<Hub>>;

#[derive(Debug)]
pub struct Marks {
    hub: Arc<Hub>,
    marks: watch::Receiver<Option<Mark>>,
    started: bool,
}

impl Catalog {
    pub fn marks(&self, every: Duration) -> Marks {
        let mut shared = self
            .shared_marks()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let hub = shared.upgrade().unwrap_or_else(|| {
            let hub = Arc::new(self.start_hub(every));
            *shared = Arc::downgrade(&hub);
            hub
        });
        let marks = hub.marks.clone();
        Marks {
            hub,
            marks,
            started: false,
        }
    }

    fn start_hub(&self, every: Duration) -> Hub {
        let (sender, marks) = watch::channel(None);
        let catalog = self.clone();
        let task = tokio::spawn(async move {
            let mut watch = catalog.watch(every).await;
            let mut backoff = BACKOFF;
            loop {
                match &mut watch {
                    Ok(w) => match w.next().await {
                        Ok(mark) => {
                            sender.send_replace(Some(mark));
                            backoff = BACKOFF;
                        }
                        Err(_) => {
                            tokio::time::sleep(backoff).await;
                            backoff = (backoff * 2).min(MOST_BACKOFF);
                        }
                    },
                    Err(_) => {
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(MOST_BACKOFF);
                        watch = catalog.watch(every).await;
                    }
                }
            }
        });
        Hub { marks, task }
    }
}

impl Marks {
    pub async fn next(&mut self) -> Result<Mark> {
        if !self.started {
            self.started = true;
            if let Some(mark) = *self.marks.borrow_and_update() {
                return Ok(mark);
            }
        }
        loop {
            self.marks
                .changed()
                .await
                .map_err(|_| Error::new(InternalErrorTask::background()))?;
            if let Some(mark) = *self.marks.borrow_and_update() {
                return Ok(mark);
            }
        }
    }

    pub fn followers(&self) -> usize {
        Arc::strong_count(&self.hub)
    }
}
