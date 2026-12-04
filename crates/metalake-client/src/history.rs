use std::time::Duration;

use metalake::{CommitEntry, Retention, SnapshotEntry};

use crate::{Error, Lake, Result, table};

pub fn duration(text: &str) -> Result<Duration> {
    let unit = text.chars().last().and_then(|unit| match unit {
        'd' => Some(86_400),
        'h' => Some(3_600),
        'm' => Some(60),
        's' => Some(1),
        _ => None,
    });
    let number = text
        .get(..text.len().saturating_sub(1))
        .and_then(|n| n.parse::<u64>().ok());
    match (number, unit) {
        (Some(number), Some(unit)) => Ok(Duration::from_secs(number * unit)),
        _ => Err(Error::usage(format!("{text}: a number and d, h, m or s"))),
    }
}

impl Lake {
    pub async fn commits(&self, on: &str, limit: i64) -> Result<Vec<CommitEntry>> {
        Ok(self.find_ref(on).await?.history(limit).await?)
    }

    pub async fn snapshots(&self, on: &str, name: &str, limit: i64) -> Result<Vec<SnapshotEntry>> {
        let on = self.find_ref(on).await?;
        let table = table(&on, name).await?;
        Ok(on.snapshots(&table, limit).await?)
    }

    pub async fn retain(&self, on: &str, retention: &Retention) -> Result<()> {
        if retention.max_age.is_none() && retention.min_snapshots.is_none() && retention.min_seq.is_none() {
            return Err(Error::usage(
                "a ref needs what to keep: an age, a number of snapshots or a sequence",
            ));
        }
        Ok(self.find_ref(on).await?.set_retention(retention).await?)
    }

    pub async fn set_grace(&self, grace: Duration) -> Result<()> {
        Ok(self.catalog.set_collect_grace(grace).await?)
    }
}
