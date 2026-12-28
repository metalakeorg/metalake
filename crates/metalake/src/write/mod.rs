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

pub(crate) const INTENT_TTL: Duration = Duration::from_secs(24 * 3600);
