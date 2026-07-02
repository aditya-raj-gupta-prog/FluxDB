//! Module 2: Write-Ahead Log and crash recovery.
//!
//! Durability protocol: every state modification is first recorded as an
//! append-only log frame via [`WalManager::append_record`], which does
//! not return until the frame is fsynced. Only then may the change touch
//! the data file. After a crash, [`WalManager::recover`] scans the log,
//! discards any torn tail left by an interrupted append, and redoes every
//! durable record against the [`DiskManager`](crate::storage::DiskManager),
//! reconstructing changes that never reached the data file.

mod error;
mod logged_store;
mod record;
mod wal_manager;

pub use error::WalError;
pub use logged_store::LoggedPageStore;
pub use record::{LogRecord, OperationType};
pub use wal_manager::{RecoveryReport, WalManager};
