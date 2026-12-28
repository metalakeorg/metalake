use std::sync::Mutex;

use datafusion::execution::TaskContext;
use metalake::{Outcome, Result, Transaction};
use metalake_errors::InvalidSessionOptionValue;

use crate::options::MetaLakeOptions;

#[derive(Debug, Default)]
pub(crate) struct CommitDetails {
    outcome: Mutex<Option<Outcome>>,
    merged: Mutex<(u64, u64)>,
}

impl CommitDetails {
    pub(crate) fn merged(&self) -> (u64, u64) {
        *self.merged.lock().expect("a count is only set")
    }

    pub(crate) fn outcome(&self) -> Option<Outcome> {
        *self.outcome.lock().expect("an outcome is only set")
    }
}

pub(crate) fn merged(context: &TaskContext, inserted: u64, updated: u64) {
    if let Some(details) = context.session_config().get_extension::<CommitDetails>() {
        *details.merged.lock().expect("a count is only set") = (inserted, updated);
    }
}

pub(crate) async fn commit(mut transaction: Transaction, context: &TaskContext) -> Result<()> {
    if let Some(options) = context.session_config().options().extensions.get::<MetaLakeOptions>() {
        if let Some(author) = &options.author {
            transaction = transaction.author(author);
        }
        if let Some(message) = &options.message {
            transaction = transaction.message(message);
        }
        if let (Some(app), Some(version)) = (&options.app, options.app_version) {
            let version = i64::try_from(version).map_err(|_| {
                metalake::Error::new(
                    InvalidSessionOptionValue::new("metalake.app_version", version.to_string()).version_out_of_range(),
                )
            })?;
            transaction = transaction.idempotent(app, version);
        }
    }
    let details = context.session_config().get_extension::<CommitDetails>();
    let outcome = transaction.commit().await?;
    if let Some(details) = &details {
        *details.outcome.lock().expect("an outcome is only set") = Some(outcome);
    }
    Ok(())
}
