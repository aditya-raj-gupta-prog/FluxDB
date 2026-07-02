use std::error::Error;
use std::fmt;

use crate::index::IndexError;
use crate::storage::StorageError;
use crate::wal::WalError;

/// Errors produced by the transaction and MVCC layer.
#[derive(Debug)]
pub enum TransactionError {
    /// The underlying page storage failed.
    Storage(StorageError),
    /// The write-ahead log failed.
    Wal(WalError),
    /// The B+Tree index failed.
    Index(IndexError),
    /// On-disk or in-memory version data is structurally invalid.
    Corrupt { reason: &'static str },
    /// Snapshot-isolation first-updater-wins: another transaction wrote
    /// this key concurrently. The caller should abort and retry.
    WriteConflict { key: u64 },
    /// An insert hit a key that is already visible.
    DuplicateKey { key: u64 },
    /// An update or delete targeted a key with no visible version.
    KeyNotFound { key: u64 },
    /// The transaction is not active (already committed or aborted).
    TransactionNotActive { id: u64 },
    /// A lock was poisoned by a panicking thread.
    LockPoisoned,
}

impl fmt::Display for TransactionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TransactionError::Storage(err) => write!(f, "transaction storage error: {err}"),
            TransactionError::Wal(err) => write!(f, "transaction WAL error: {err}"),
            TransactionError::Index(err) => write!(f, "transaction index error: {err}"),
            TransactionError::Corrupt { reason } => {
                write!(f, "corrupt version data: {reason}")
            }
            TransactionError::WriteConflict { key } => {
                write!(f, "write conflict on key {key}: a concurrent transaction wrote it first")
            }
            TransactionError::DuplicateKey { key } => {
                write!(f, "key {key} already exists")
            }
            TransactionError::KeyNotFound { key } => {
                write!(f, "key {key} has no visible version")
            }
            TransactionError::TransactionNotActive { id } => {
                write!(f, "transaction {id} is not active")
            }
            TransactionError::LockPoisoned => {
                write!(f, "an engine lock was poisoned by a panicking thread")
            }
        }
    }
}

impl Error for TransactionError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            TransactionError::Storage(err) => Some(err),
            TransactionError::Wal(err) => Some(err),
            TransactionError::Index(err) => Some(err),
            _ => None,
        }
    }
}

impl From<StorageError> for TransactionError {
    fn from(err: StorageError) -> Self {
        TransactionError::Storage(err)
    }
}

impl From<WalError> for TransactionError {
    fn from(err: WalError) -> Self {
        TransactionError::Wal(err)
    }
}

impl From<IndexError> for TransactionError {
    fn from(err: IndexError) -> Self {
        TransactionError::Index(err)
    }
}
