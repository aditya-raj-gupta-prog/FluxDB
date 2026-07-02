use std::error::Error;
use std::fmt;
use std::io;

/// Errors produced by the storage layer.
#[derive(Debug)]
pub enum StorageError {
    /// An underlying I/O operation failed.
    Io(io::Error),
    /// The requested page lies outside the valid range of the file.
    PageOutOfBounds { page_id: u32, num_pages: u32 },
    /// The database file length is not a multiple of the page size,
    /// which indicates truncation or corruption.
    MisalignedFile { len: u64 },
    /// The database file holds more pages than a `u32` page id can address.
    FileTooLarge { len: u64 },
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StorageError::Io(err) => write!(f, "storage I/O error: {err}"),
            StorageError::PageOutOfBounds { page_id, num_pages } => write!(
                f,
                "page {page_id} is out of bounds (file holds {num_pages} pages)"
            ),
            StorageError::MisalignedFile { len } => write!(
                f,
                "database file length {len} is not a multiple of the page size"
            ),
            StorageError::FileTooLarge { len } => {
                write!(f, "database file length {len} exceeds addressable page range")
            }
        }
    }
}

impl Error for StorageError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            StorageError::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for StorageError {
    fn from(err: io::Error) -> Self {
        StorageError::Io(err)
    }
}
