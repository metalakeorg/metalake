//! What a sink does after a failure with the files it prepared and had not committed (CMT-10).
//!
//! An engine keeps a [`FileAdd`] for each file in its checkpoint, and commits them under an idempotency key once that
//! checkpoint is complete. After a failure, that commit may come long after the files were written.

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

/// Objects asked for at once.
const CONCURRENCY: usize = 16;

impl Ref {
    /// Makes `files`, prepared for version `version` of the key `app_id`, ready to commit: renews their intents for `ttl`,
    /// and checks that their objects are there. It does nothing if that version already committed: the commit answers that
    /// by its key, and its files are the catalog's now. Objects that are gone fail it, and the epoch has to be written
    /// again.
    ///
    /// An orphan collector that had listed a file before its intent was renewed may still delete it. It runs on intents
    /// past their expiry, so a collector has to leave a restoring writer time, as it does a writer at work.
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

/// Renews the intents of `by_table`'s paths for `ttl`, then looks for their objects: answers one that is gone, if any is.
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
    // owned paths: a closure from a borrowed one to a future can't be shown Send, which an engine's operator needs
    let looked: Vec<Option<String>> = stream::iter(by_table.into_values().flatten())
        .map(|path| gone(storage, path))
        .buffer_unordered(CONCURRENCY)
        .try_collect()
        .await?;
    Ok(looked.into_iter().flatten().next())
}

/// `path`, if its object is not there.
async fn gone(storage: &Storage, path: String) -> Result<Option<String>> {
    match storage.store().head(&storage.path(&path)?).await {
        Ok(_) => Ok(None),
        Err(object_store::Error::NotFound { .. }) => Ok(Some(path)),
        Err(e) => Err(crate::storage::read_failed(e)),
    }
}
