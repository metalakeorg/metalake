use std::time::Duration;

use futures_util::future::Either;
use metalake_pg::Listener;
use tokio::time::Instant;

use crate::{Catalog, Result};

const CHANNEL: &str = "metalake";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mark {
    pub seq: i64,
    pub recent: i64,
    pub deleted: i64,
}

#[derive(Debug)]
pub struct Watch {
    catalog: Catalog,
    listener: Option<Listener>,
    every: Duration,
    due: Instant,
    last: Option<Mark>,
}

impl Catalog {
    pub async fn mark(&self) -> Result<Mark> {
        let (seq, recent, deleted) = self.protocol().mark(&self.session().await?).await?;
        Ok(Mark { seq, recent, deleted })
    }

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

    pub fn listening(&self) -> bool {
        self.listener.is_some()
    }

    async fn wait(&mut self) {
        let own = format!("{}:", self.catalog.schema_name());
        loop {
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
