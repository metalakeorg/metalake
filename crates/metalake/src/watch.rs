//! When the catalog changes, for a face that shows it as it is (ADR 0007, the UI's live catalog). The catalog's
//! [`Mark`] is read at an interval, and what is said is that the mark moved. Until revision 0.8 the protocol also
//! notified on a channel at each commit; it notifies nothing now (CMT-10), since Postgres serialized every commit of
//! the database on the lock a notification takes.
//!
//! A process that shows the catalog to many (a server's every open page) shares one [`Watch`]: [`Catalog::marks`]
//! hands each its own [`Marks`] over the same reads, so that it reads the mark once each interval however many
//! follow, and not at all once the last stops.

use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use metalake_errors::InternalErrorTask;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::recovery::repeat;
use crate::{Catalog, Error, Result};

/// The catalog's state, as far as telling that it changed needs: its latest commit's sequence, which a commit, a merge
/// and a new ref each move; how many commits it has among its latest sequences, which a commit that lands after a
/// later one moves; and how many refs were deleted, which no sequence counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mark {
    pub seq: i64,
    pub recent: i64,
    pub deleted: i64,
}

/// The catalog's marks as they move ([`Catalog::watch`]).
#[derive(Debug)]
pub struct Watch {
    catalog: Catalog,
    every: Duration,
    /// When the mark is read again.
    due: Instant,
    last: Option<Mark>,
}

impl Catalog {
    /// The catalog's mark now.
    pub async fn mark(&self) -> Result<Mark> {
        let (seq, recent, deleted) = repeat!(self, session => self.protocol().mark(&session).await)?;
        Ok(Mark { seq, recent, deleted })
    }

    /// Its marks as they move: the mark read again `every` so long.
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
    /// The mark now, the first time; after, the next mark that differs from the last said, waiting for it.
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

/// The first wait after a shared watch fails, doubled at each failure after it up to [`MOST_BACKOFF`].
const BACKOFF: Duration = Duration::from_secs(1);
const MOST_BACKOFF: Duration = Duration::from_secs(30);

/// The watch every [`Marks`] of a catalog shares: its task follows the catalog and says each mark to all of them.
/// Dropped with the last [`Marks`], which stops the task.
#[derive(Debug)]
pub(crate) struct Hub {
    /// What each new [`Marks`] reads from: the latest mark, `None` until the first is read.
    marks: watch::Receiver<Option<Mark>>,
    task: JoinHandle<()>,
}

impl Drop for Hub {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The shared watch of a catalog, as [`Catalog`] keeps it: a weak hold, so that the catalog does not keep it alive.
pub(crate) type Shared = Mutex<Weak<Hub>>;

/// One follower's view of a catalog's marks ([`Catalog::marks`]): the first now, then each that differs.
#[derive(Debug)]
pub struct Marks {
    hub: Arc<Hub>,
    marks: watch::Receiver<Option<Mark>>,
    started: bool,
}

impl Catalog {
    /// Its marks as they move, shared with every other follower of this catalog in the process: one [`Watch`], so
    /// one read of the mark each `every`, however many follow. The interval is the first
    /// follower's; the watch stops when the last [`Marks`] is dropped. A watch that fails is opened again, waiting
    /// longer each time, and the followers wait for its next mark meanwhile.
    pub fn marks(&self, every: Duration) -> Marks {
        // A poisoned lock holds a weak pointer still sound to read: nothing is left half-written under it.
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
    /// The mark now, the first time (waiting for the shared watch's first read if it has none yet); after, the next
    /// one that differs from the last said, waiting for it.
    pub async fn next(&mut self) -> Result<Mark> {
        if !self.started {
            self.started = true;
            if let Some(mark) = *self.marks.borrow_and_update() {
                return Ok(mark);
            }
        }
        loop {
            // The sender ends with the shared watch's task only if it panicked: said, not waited for forever.
            self.marks
                .changed()
                .await
                .map_err(|_| Error::new(InternalErrorTask::background()))?;
            if let Some(mark) = *self.marks.borrow_and_update() {
                return Ok(mark);
            }
        }
    }

    /// How many follow this catalog's marks in the process, this one included.
    pub fn followers(&self) -> usize {
        Arc::strong_count(&self.hub)
    }
}
