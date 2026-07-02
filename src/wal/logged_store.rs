use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use super::record::OperationType;
use super::wal_manager::WalManager;
use crate::storage::{DiskManager, PageStore, StorageError, PAGE_SIZE};

/// A [`PageStore`] that write-ahead logs every page modification.
///
/// Each `write_page` first appends a WAL frame carrying the page's
/// before-image and after-image, attributed to the current transaction,
/// and only then touches the data file — so any structural modification
/// made through this store (B+Tree node splits, version heap appends,
/// meta updates) is redoable after a crash.
///
/// The store is `Clone`; clones share the same file and log, which lets
/// several disk structures (index and version heap) live in one data
/// file covered by one WAL. Callers are expected to serialize writes
/// externally (the transaction engine holds its own mutex around all
/// durable mutations); the internal locks only make sharing safe.
#[derive(Clone, Debug)]
pub struct LoggedPageStore {
    disk: Arc<Mutex<DiskManager>>,
    wal: Arc<Mutex<WalManager>>,
    /// Transaction on whose behalf subsequent writes are logged.
    txn_id: Arc<AtomicU64>,
}

impl LoggedPageStore {
    /// Wraps a data file and its log. Writes are attributed to
    /// transaction 0 (bootstrap) until [`set_txn`](Self::set_txn) is called.
    pub fn new(disk: Arc<Mutex<DiskManager>>, wal: Arc<Mutex<WalManager>>) -> Self {
        LoggedPageStore {
            disk,
            wal,
            txn_id: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Sets the transaction id stamped on subsequent logged writes.
    pub fn set_txn(&self, txn_id: u64) {
        self.txn_id.store(txn_id, Ordering::Relaxed);
    }

    /// Shared handle to the underlying log (for commit/abort markers).
    pub fn wal(&self) -> Arc<Mutex<WalManager>> {
        Arc::clone(&self.wal)
    }
}

fn poisoned() -> StorageError {
    StorageError::Io(io::Error::other("storage lock poisoned"))
}

impl PageStore for LoggedPageStore {
    fn read_page(&mut self, page_id: u32) -> Result<[u8; PAGE_SIZE], StorageError> {
        self.disk.lock().map_err(|_| poisoned())?.read_page(page_id)
    }

    fn write_page(&mut self, page_id: u32, data: &[u8; PAGE_SIZE]) -> Result<(), StorageError> {
        let mut disk = self.disk.lock().map_err(|_| poisoned())?;
        let (before, op) = if page_id < disk.num_pages() {
            (disk.read_page(page_id)?.to_vec(), OperationType::Update)
        } else {
            (Vec::new(), OperationType::Insert)
        };

        let txn_id = self.txn_id.load(Ordering::Relaxed);
        self.wal
            .lock()
            .map_err(|_| poisoned())?
            .append_record(txn_id, op, page_id, &before, data)
            .map_err(|err| StorageError::Io(io::Error::other(err)))?;

        disk.write_page(page_id, data)
    }

    fn num_pages(&mut self) -> u32 {
        match self.disk.lock() {
            Ok(disk) => disk.num_pages(),
            // A poisoned lock means a writer panicked mid-operation; there
            // is no page count to report. 0 makes any subsequent write
            // fail loudly through the read/write paths above.
            Err(_) => 0,
        }
    }
}
