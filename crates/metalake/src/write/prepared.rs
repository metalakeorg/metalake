use std::collections::BTreeMap;
use std::time::Duration;

use futures_util::{StreamExt, TryStreamExt, stream};
use metalake_errors::EpochFileNotFound;
use metalake_pg::records::FileAdd;
use object_store::ObjectStoreExt;
use uuid::Uuid;

use crate::catalog::{Catalog, Ref};
use crate::error::{Error, Result};
use crate::recovery::repeat;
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
        if self.key_version(app_id).await? >= Some(version) {
            return Ok(());
        }
        let mut by_table: BTreeMap<Uuid, Vec<String>> = BTreeMap::new();
        for file in files {
            if let Some(path) = &file.path {
                by_table.entry(file.table_id).or_default().push(path.clone());
            }
        }
        match renew(catalog, self.id(), by_table, storage, ttl).await? {
            Some(path) => Err(Error::new(EpochFileNotFound::new(path))),
            None => Ok(()),
        }
    }
}

pub(super) async fn renew(
    catalog: &Catalog,
    ref_id: i32,
    by_table: BTreeMap<Uuid, Vec<String>>,
    storage: &Storage,
    ttl: Duration,
) -> Result<Option<String>> {
    let p = catalog.protocol();
    repeat!(catalog, session => {
        for (table_id, paths) in &by_table {
            p.register_intents(&session, ref_id, *table_id, paths, ttl).await?;
        }
        Ok(())
    })?;
    let looked: Vec<Option<String>> = stream::iter(by_table.into_values().flatten())
        .map(|path| gone(storage, path))
        .buffer_unordered(CONCURRENCY)
        .try_collect()
        .await?;
    Ok(looked.into_iter().flatten().next())
}

async fn gone(storage: &Storage, path: String) -> Result<Option<String>> {
    match storage.store().head(&storage.path(&path)?).await {
        Ok(_) => Ok(None),
        Err(object_store::Error::NotFound { .. }) => Ok(Some(path)),
        Err(e) => Err(crate::storage::read_failed(e)),
    }
}
