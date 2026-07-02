use std::error::Error;
use std::fmt;
use std::io;

use crate::storage::StorageError;

/// Errors produced by the write-ahead log.
#[derive(Debug)]
pub enum WalError {
    /// An underlying I/O operation failed.
    Io(io::Error),
    /// Replaying the log against the storage layer failed.
    Storage(StorageError),
    /// A log frame failed validation (bad checksum, implausible length,
    /// unknown operation tag, or inconsistent payload lengths).
    CorruptRecord { reason: &'static str },
    /// A before/after payload exceeds the page size.
    PayloadTooLarge { len: usize },
}

impl fmt::Display for WalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WalError::Io(err) => write!(f, "WAL I/O error: {err}"),
            WalError::Storage(err) => write!(f, "WAL replay hit a storage error: {err}"),
            WalError::CorruptRecord { reason } => {
                write!(f, "corrupt WAL record: {reason}")
            }
            WalError::PayloadTooLarge { len } => {
                write!(f, "WAL payload of {len} bytes exceeds the page size")
            }
        }
    }
}

impl Error for WalError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            WalError::Io(err) => Some(err),
            WalError::Storage(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for WalError {
    fn from(err: io::Error) -> Self {
        WalError::Io(err)
    }
}

impl From<StorageError> for WalError {
    fn from(err: StorageError) -> Self {
        WalError::Storage(err)
    }
}
