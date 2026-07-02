use super::disk_manager::{DiskManager, PAGE_SIZE};
use super::error::StorageError;

/// Abstraction over fixed-size page storage.
///
/// Higher layers (the B+Tree, the version heap) address pages through
/// this trait instead of [`DiskManager`] directly, so a wrapper can
/// interpose on every write — the WAL module uses this to log page
/// modifications before they reach the data file.
pub trait PageStore {
    fn read_page(&mut self, page_id: u32) -> Result<[u8; PAGE_SIZE], StorageError>;
    fn write_page(&mut self, page_id: u32, data: &[u8; PAGE_SIZE]) -> Result<(), StorageError>;
    fn num_pages(&mut self) -> u32;
}

impl PageStore for DiskManager {
    fn read_page(&mut self, page_id: u32) -> Result<[u8; PAGE_SIZE], StorageError> {
        DiskManager::read_page(self, page_id)
    }

    fn write_page(&mut self, page_id: u32, data: &[u8; PAGE_SIZE]) -> Result<(), StorageError> {
        DiskManager::write_page(self, page_id, data)
    }

    fn num_pages(&mut self) -> u32 {
        DiskManager::num_pages(self)
    }
}
