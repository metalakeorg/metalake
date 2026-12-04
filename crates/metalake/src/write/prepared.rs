use std::collections::BTreeMap;
use std::time::Duration;

use futures_util::{StreamExt, TryStreamExt, stream};
use metalake_pg::records::FileAdd;
use object_store::ObjectStoreExt;
use uuid::Uuid;

use crate::catalog::Ref;
use crate::error::{Error, Result};
use crate::storage::Storage;

const CONCURRENCY: usize = 16;

impl Ref {
    pub async fn restore_prepared(
        &self,
        app_id: &str,
        version: i64,
        files: &[FileAdd],
        storage: &Storage,
        ttl: Duration,
    ) -> Result<()> {
        self.committable()?;
        let catalog = self.catalog();
        let session = catalog.session().await?;
        let p = catalog.protocol();
        if p.key_version(&session, self.id(), app_id).await? >= Some(version) {
            return Ok(());
        }
        let mut by_table: BTreeMap<Uuid, Vec<String>> = BTreeMap::new();
        for file in files {
            if let Some(path) = &file.path {
                by_table.entry(file.table_id).or_default().push(path.clone());
            }
        }
        for (table_id, paths) in &by_table {
            p.register_intents(&session, self.id(), *table_id, paths, ttl).await?;
        }
        // owned paths: a borrowed closure can't be proven Send
        stream::iter(by_table.into_values().flatten())
            .map(|path| check(storage, path))
            .buffer_unordered(CONCURRENCY)
            .try_collect::<Vec<()>>()
            .await?;
        Ok(())
    }
}

async fn check(storage: &Storage, path: String) -> Result<()> {
    match storage.store().head(&storage.path(&path)?).await {
        Ok(_) => Ok(()),
        Err(object_store::Error::NotFound { .. }) => Err(Error::NotFound(format!(
            "{path}, prepared and not committed: that epoch has to be written again"
        ))),
        Err(e) => Err(e.into()),
    }
}
