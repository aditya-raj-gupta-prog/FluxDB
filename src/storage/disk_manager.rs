use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use super::error::StorageError;

/// Size of a single on-disk page in bytes.
pub const PAGE_SIZE: usize = 4096;

/// Manages a raw binary file divided into fixed-size pages.
///
/// Pages are addressed by a dense `u32` id: page `n` lives at byte offset
/// `n * PAGE_SIZE`. Writes may overwrite an existing page or append exactly
/// one page past the end; gaps are rejected so the file never becomes sparse.
#[derive(Debug)]
pub struct DiskManager {
    file: File,
    num_pages: u32,
}

impl DiskManager {
    /// Opens the database file at `path`, creating it if it does not exist.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(path)?;

        let len = file.metadata()?.len();
        if len % PAGE_SIZE as u64 != 0 {
            return Err(StorageError::MisalignedFile { len });
        }
        let num_pages = len / PAGE_SIZE as u64;
        if num_pages > u64::from(u32::MAX) {
            return Err(StorageError::FileTooLarge { len });
        }

        Ok(DiskManager {
            file,
            num_pages: num_pages as u32,
        })
    }

    /// Number of pages currently stored in the file.
    pub fn num_pages(&self) -> u32 {
        self.num_pages
    }

    /// Writes `data` to the page at `page_id` and flushes it to disk.
    ///
    /// `page_id` must address an existing page or the first page past the
    /// end of the file (an append); anything further is out of bounds.
    pub fn write_page(&mut self, page_id: u32, data: &[u8; PAGE_SIZE]) -> Result<(), StorageError> {
        if page_id > self.num_pages {
            return Err(StorageError::PageOutOfBounds {
                page_id,
                num_pages: self.num_pages,
            });
        }

        self.file.seek(SeekFrom::Start(Self::offset(page_id)))?;
        self.file.write_all(data)?;
        self.file.sync_data()?;

        if page_id == self.num_pages {
            self.num_pages += 1;
        }
        Ok(())
    }

    /// Reads the page at `page_id` into a fresh buffer.
    pub fn read_page(&mut self, page_id: u32) -> Result<[u8; PAGE_SIZE], StorageError> {
        if page_id >= self.num_pages {
            return Err(StorageError::PageOutOfBounds {
                page_id,
                num_pages: self.num_pages,
            });
        }

        self.file.seek(SeekFrom::Start(Self::offset(page_id)))?;
        let mut buf = [0u8; PAGE_SIZE];
        self.file.read_exact(&mut buf)?;
        Ok(buf)
    }

    /// Byte offset of a page. `u32::MAX * PAGE_SIZE` fits in a `u64`,
    /// so this cannot overflow.
    fn offset(page_id: u32) -> u64 {
        u64::from(page_id) * PAGE_SIZE as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};

    /// Unique temp file path that is deleted when the guard drops.
    struct TempDbFile {
        path: PathBuf,
    }

    impl TempDbFile {
        fn new(tag: &str) -> Self {
            static COUNTER: AtomicU32 = AtomicU32::new(0);
            let id = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "fluxdb_test_{}_{}_{}.db",
                std::process::id(),
                id,
                tag
            ));
            let _ = std::fs::remove_file(&path);
            TempDbFile { path }
        }
    }

    impl Drop for TempDbFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
        }
    }

    fn page_filled_with(byte: u8) -> [u8; PAGE_SIZE] {
        [byte; PAGE_SIZE]
    }

    #[test]
    fn open_creates_file_on_disk() {
        let tmp = TempDbFile::new("create");
        assert!(!tmp.path.exists());

        let dm = DiskManager::open(&tmp.path).unwrap();
        assert!(tmp.path.exists(), "open() must create the backing file");
        assert_eq!(dm.num_pages(), 0);
    }

    #[test]
    fn write_then_read_round_trip() {
        let tmp = TempDbFile::new("roundtrip");
        let mut dm = DiskManager::open(&tmp.path).unwrap();

        let data = page_filled_with(0xAB);
        dm.write_page(0, &data).unwrap();

        let read = dm.read_page(0).unwrap();
        assert_eq!(read[..], data[..]);
    }

    #[test]
    fn write_updates_file_length_in_page_multiples() {
        let tmp = TempDbFile::new("length");
        let mut dm = DiskManager::open(&tmp.path).unwrap();

        dm.write_page(0, &page_filled_with(1)).unwrap();
        dm.write_page(1, &page_filled_with(2)).unwrap();

        let len = std::fs::metadata(&tmp.path).unwrap().len();
        assert_eq!(len, 2 * PAGE_SIZE as u64);
        assert_eq!(dm.num_pages(), 2);
    }

    #[test]
    fn read_out_of_bounds_on_empty_file_fails() {
        let tmp = TempDbFile::new("read_oob_empty");
        let mut dm = DiskManager::open(&tmp.path).unwrap();

        match dm.read_page(0) {
            Err(StorageError::PageOutOfBounds { page_id, num_pages }) => {
                assert_eq!(page_id, 0);
                assert_eq!(num_pages, 0);
            }
            other => panic!("expected PageOutOfBounds, got {other:?}"),
        }
    }

    #[test]
    fn read_past_last_page_fails() {
        let tmp = TempDbFile::new("read_oob_past");
        let mut dm = DiskManager::open(&tmp.path).unwrap();
        dm.write_page(0, &page_filled_with(7)).unwrap();

        assert!(matches!(
            dm.read_page(1),
            Err(StorageError::PageOutOfBounds {
                page_id: 1,
                num_pages: 1
            })
        ));
        assert!(matches!(
            dm.read_page(u32::MAX),
            Err(StorageError::PageOutOfBounds { .. })
        ));
    }

    #[test]
    fn write_with_gap_fails() {
        let tmp = TempDbFile::new("write_gap");
        let mut dm = DiskManager::open(&tmp.path).unwrap();

        // Page 0 does not exist yet, so page 5 would leave a hole.
        match dm.write_page(5, &page_filled_with(9)) {
            Err(StorageError::PageOutOfBounds { page_id, num_pages }) => {
                assert_eq!(page_id, 5);
                assert_eq!(num_pages, 0);
            }
            other => panic!("expected PageOutOfBounds, got {other:?}"),
        }
        // A failed write must not grow the file.
        assert_eq!(dm.num_pages(), 0);
        assert_eq!(std::fs::metadata(&tmp.path).unwrap().len(), 0);
    }

    #[test]
    fn overwrite_existing_page() {
        let tmp = TempDbFile::new("overwrite");
        let mut dm = DiskManager::open(&tmp.path).unwrap();

        dm.write_page(0, &page_filled_with(0x11)).unwrap();
        dm.write_page(0, &page_filled_with(0x22)).unwrap();

        assert_eq!(dm.num_pages(), 1);
        assert_eq!(dm.read_page(0).unwrap()[..], page_filled_with(0x22)[..]);
    }

    #[test]
    fn data_persists_across_reopen() {
        let tmp = TempDbFile::new("persist");
        let first = page_filled_with(0xDE);
        let second = page_filled_with(0xAD);

        {
            let mut dm = DiskManager::open(&tmp.path).unwrap();
            dm.write_page(0, &first).unwrap();
            dm.write_page(1, &second).unwrap();
        }

        let mut dm = DiskManager::open(&tmp.path).unwrap();
        assert_eq!(dm.num_pages(), 2);
        assert_eq!(dm.read_page(0).unwrap()[..], first[..]);
        assert_eq!(dm.read_page(1).unwrap()[..], second[..]);
    }

    #[test]
    fn pages_do_not_bleed_into_each_other() {
        let tmp = TempDbFile::new("isolation");
        let mut dm = DiskManager::open(&tmp.path).unwrap();

        let mut patterned = [0u8; PAGE_SIZE];
        for (i, b) in patterned.iter_mut().enumerate() {
            *b = (i % 251) as u8;
        }
        dm.write_page(0, &page_filled_with(0xFF)).unwrap();
        dm.write_page(1, &patterned).unwrap();
        dm.write_page(2, &page_filled_with(0x00)).unwrap();

        assert_eq!(dm.read_page(0).unwrap()[..], page_filled_with(0xFF)[..]);
        assert_eq!(dm.read_page(1).unwrap()[..], patterned[..]);
        assert_eq!(dm.read_page(2).unwrap()[..], page_filled_with(0x00)[..]);
    }

    #[test]
    fn open_rejects_misaligned_file() {
        let tmp = TempDbFile::new("misaligned");
        std::fs::write(&tmp.path, vec![0u8; PAGE_SIZE + 100]).unwrap();

        match DiskManager::open(&tmp.path) {
            Err(StorageError::MisalignedFile { len }) => {
                assert_eq!(len, PAGE_SIZE as u64 + 100);
            }
            other => panic!("expected MisalignedFile, got {other:?}"),
        }
    }

    #[test]
    fn error_display_is_descriptive() {
        let err = StorageError::PageOutOfBounds {
            page_id: 42,
            num_pages: 3,
        };
        let msg = err.to_string();
        assert!(msg.contains("42"), "message should name the page: {msg}");
        assert!(msg.contains("3"), "message should name the bound: {msg}");
    }
}
