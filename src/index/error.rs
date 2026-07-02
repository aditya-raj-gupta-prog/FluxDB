use std::error::Error;
use std::fmt;

use crate::storage::StorageError;

/// Errors produced by the B+Tree indexing engine.
#[derive(Debug)]
pub enum IndexError {
    /// The underlying page storage failed.
    Storage(StorageError),
    /// A page did not decode into a structurally valid node.
    CorruptNode { reason: &'static str },
    /// The index file's meta page is missing or invalid.
    InvalidMeta { reason: &'static str },
    /// A node holds more entries than fit in one page.
    NodeOverflow { keys: usize },
    /// The requested node-capacity limits are unusable.
    InvalidLimits { reason: &'static str },
}

impl fmt::Display for IndexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IndexError::Storage(err) => write!(f, "index storage error: {err}"),
            IndexError::CorruptNode { reason } => write!(f, "corrupt index node: {reason}"),
            IndexError::InvalidMeta { reason } => write!(f, "invalid index meta page: {reason}"),
            IndexError::NodeOverflow { keys } => {
                write!(f, "node with {keys} keys does not fit in one page")
            }
            IndexError::InvalidLimits { reason } => {
                write!(f, "invalid node capacity limits: {reason}")
            }
        }
    }
}

impl Error for IndexError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            IndexError::Storage(err) => Some(err),
            _ => None,
        }
    }
}

impl From<StorageError> for IndexError {
    fn from(err: StorageError) -> Self {
        IndexError::Storage(err)
    }
}
