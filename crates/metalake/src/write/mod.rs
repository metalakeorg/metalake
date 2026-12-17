//! Writing: the writer, which turns Arrow into Parquet files and their statistics, and transactions, which commit them.

mod alter;
mod delete;
mod merge;
mod prepared;
mod transaction;
mod writer;

use std::time::Duration;

pub use alter::{PartitionSource, PartitionTerm, TableChange};
pub use merge::{Merge, MergeReport};
pub use transaction::{NewTable, Outcome, Transaction};
pub(crate) use writer::{FOOTER_MAX_BYTES, target_size};
pub use writer::{RowLocation, TableWriter, WriteOptions};

/// How long the intent of an uploaded file lives before an uncommitted one is an orphan (RET-7).
pub(crate) const INTENT_TTL: Duration = Duration::from_secs(24 * 3600);
