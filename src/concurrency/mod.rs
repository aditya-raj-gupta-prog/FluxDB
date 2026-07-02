//! Module 4: Multi-Version Concurrency Control and ACID transactions.
//!
//! [`TransactionManager`] assigns monotonically increasing transaction
//! ids (which double as timestamps) and tracks every transaction as
//! active, committed, or aborted. Data records are [`VersionRecord`]s —
//! the storage-layer record extended with `xmin`/`xmax` metadata — kept
//! in a page heap that shares the data file with the B+Tree index; both
//! structures write through the WAL's
//! [`LoggedPageStore`](crate::wal::LoggedPageStore), so every structural
//! modification is logged before it happens.
//!
//! [`Database`] provides snapshot-isolated transactions: readers resolve
//! visibility against a begin-time snapshot over copy-on-write version
//! chains (reads never block writes), and write-write conflicts abort
//! the later writer.

mod database;
mod error;
mod manager;
mod store;
mod version;

pub use database::{Database, Transaction};
pub use error::TransactionError;
pub use manager::{Snapshot, TransactionManager, TxnState};
pub use version::VersionRecord;
