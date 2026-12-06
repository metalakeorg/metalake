//! When the catalog changes, for a face that shows it as it is (ADR 0007, the UI's live catalog). The protocol notifies
//! on its channel `metalake` at each commit and merge (CMT-10) and at each ref created or deleted (BR-5), saying its
//! schema; a catalog whose functions predate BR-5 does not, and a notification may be lost while a connection is. So the catalog's
//! [`Mark`] is read again at each notification of its own schema and at an interval that no notification moves: what
//! is said is that the mark moved, never a notification alone.
//!
//! A process that shows the catalog to many (a server's every open page) shares one [`Watch`]: [`Catalog::marks`]
//! hands each its own [`Marks`] over the same listener, so that it holds one connection of Postgres however many
//! follow, and none once the last stops.

use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use futures_util::future::Either;
use metalake_pg::Listener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::{Catalog, Error, Result};

/// The channel the protocol notifies on (CMT-10).
const CHANNEL: &str = "metalake";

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
    listener: Option<Listener>,
    every: Duration,
    /// When the mark is read again if nothing of this catalog notified first.
    due: Instant,
    last: Option<Mark>,
}

impl Catalog {
    /// The catalog's mark now.
    pub async fn mark(&self) -> Result<Mark> {
        let (seq, recent, deleted) = self.protocol().mark(&self.session().await?).await?;
        Ok(Mark { seq, recent, deleted })
    }

    /// Its marks as they move: listening on the protocol's channel, on a connection of its own, and reading the mark
    /// again `every` so long, which alone tells where a connection cannot listen (behind a pooler of transactions).
    pub async fn watch(&self, every: Duration) -> Result<Watch> {
        let listener = self.listen().await;
        Ok(Watch {
            catalog: self.clone(),
            listener,
            every,
            due: Instant::now() + every,
            last: None,
        })
    }

    async fn listen(&self) -> Option<Listener> {
        self.pool().listen(CHANNEL).await.ok()
    }
}

impl Watch {
    /// The mark now, the first time; after, the next mark that differs from the last said, waiting for it.
    pub async fn next(&mut self) -> Result<Mark> {
        loop {
            if self.last.is_some() {
                self.wait().await;
            }
            let mark = self.catalog.mark().await?;
            if self.last != Some(mark) {
                self.last = Some(mark);
                return Ok(mark);
            }
        }
    }

    /// Whether a notification reaches it now, or the interval alone does.
    pub fn listening(&self) -> bool {
        self.listener.is_some()
    }

    /// Until this catalog notifies, or the interval is due. Another catalog's notifications on the same Postgres are
    /// passed over, and none of them puts the interval off: a deleted ref, which notifies nothing, is still read in
    /// time. A connection lost is opened again when the interval is due.
    async fn wait(&mut self) {
        let own = format!("{}:", self.catalog.schema_name());
        loop {
            // A notification's payload, or none when the connection was lost; nothing when the interval came first.
            let heard = {
                let heard = async {
                    match &mut self.listener {
                        Some(listener) => listener.next().await,
                        None => std::future::pending().await,
                    }
                };
                let due = tokio::time::sleep_until(self.due);
                futures_util::pin_mut!(heard, due);
                match futures_util::future::select(heard, due).await {
                    Either::Left((heard, _)) => Some(heard),
                    Either::Right(_) => None,
                }
            };
            match heard {
                Some(Some(payload)) if payload.starts_with(&own) => return,
                Some(Some(_)) => continue,
                Some(None) => {
                    self.listener = None;
                    continue;
                }
                None => {
                    self.due = Instant::now() + self.every;
                    if self.listener.is_none() {
                        self.listener = self.catalog.listen().await;
                    }
                    return;
                }
            }
        }
    }
}

/// The first wait after a shared watch fails, doubled at each failure after it up to [`MOST_BACKOFF`].
const BACKOFF: Duration = Duration::from_secs(1);
const MOST_BACKOFF: Duration = Duration::from_secs(30);

/// The watch every [`Marks`] of a catalog shares: its task follows the catalog and says each mark to all of them.
/// Dropped with the last [`Marks`], which stops the task and so lets its listener go.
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
    /// one listener and one read of the mark each `every`, however many follow. The interval is the first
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
                .map_err(|_| Error::Invalid("the catalog's shared watch stopped".into()))?;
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
