use std::time::{Duration, SystemTime};

use metalake_pg::records::FeedCommit;
use metalake_pg::{Pool, PooledSession, Protocol};

use crate::catalog::Catalog;
use crate::error::Result;
use crate::recovery::repeat;

const CONNECT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedCursor {
    at: SystemTime,
    seq: i64,
    floor: i64,
}

impl FeedCursor {
    pub fn after(&self, commit: &FeedCommit) -> Self {
        Self {
            at: commit.committed_at,
            seq: commit.commit_seq,
            floor: self.floor,
        }
    }
}

impl Catalog {
    pub async fn feed_start(&self) -> Result<FeedCursor> {
        let (at, seq) = self.stable_point().await?;
        Ok(FeedCursor { at, seq: 0, floor: seq })
    }

    pub async fn feed(&self, cursor: &FeedCursor, at_most: usize) -> Result<Vec<FeedCommit>> {
        let after = Some((cursor.at, cursor.seq));
        let lim = i32::try_from(at_most).unwrap_or(i32::MAX);
        let mut commits = repeat!(self, session => self.protocol().changes(&session, after, Some(lim), None).await)?;
        commits.retain(|c| c.commit_seq > cursor.floor);
        Ok(commits)
    }

    pub async fn lead(&self, name: &str) -> Result<Option<Lead>> {
        let pool = self.own_pool(CONNECT)?;
        let session = pool.get().await?;
        let protocol = self.protocol().clone();
        if !protocol.try_lead(&session, name).await? {
            return Ok(None);
        }
        Ok(Some(Lead {
            name: name.to_string(),
            protocol,
            session,
            pool,
        }))
    }
}

#[derive(Debug)]
pub struct Lead {
    name: String,
    protocol: Protocol,
    session: PooledSession,
    pool: Pool,
}

impl Lead {
    pub async fn held(&self) -> bool {
        self.protocol
            .holds_lead(&self.session, &self.name)
            .await
            .unwrap_or(false)
    }

    pub async fn release(self) -> Result<()> {
        self.protocol.release_lead(&self.session, &self.name).await?;
        self.pool.close();
        Ok(())
    }
}

impl Drop for Lead {
    fn drop(&mut self) {
        self.pool.close();
    }
}
