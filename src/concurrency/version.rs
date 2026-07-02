//! MVCC version records and their on-disk heap.
//!
//! This extends the storage layer's data record with the two MVCC
//! metadata fields: `xmin` (the transaction that created the version)
//! and `xmax` (the transaction that deleted or superseded it; 0 while
//! the version is live). All byte offsets live in this file.
//!
//! Heap page layout (little-endian; tag 3 distinguishes heap pages from
//! B+Tree pages, which share the same data file):
//!
//! ```text
//! [tag: u8 = 3][pad: u8][count: u16][pad: 4]      -- 8-byte header
//! [record 0][record 1]...                          -- 32 bytes each
//! record = [key: u64][value: u64][xmin: u64][xmax: u64]
//! ```
//!
//! Records are addressed by RID: `page_id << 16 | slot`. Appends fill
//! the newest heap page and start a fresh one when it is full; `xmax`
//! is the only field ever updated in place.

use super::error::TransactionError;
use crate::storage::{PageStore, PAGE_SIZE};

pub(crate) const HEAP_TAG: u8 = 3;
const HEAP_HEADER: usize = 8;
pub(crate) const VERSION_RECORD_SIZE: usize = 32;
/// Version records per heap page: 127.
pub(crate) const RECORDS_PER_PAGE: usize = (PAGE_SIZE - HEAP_HEADER) / VERSION_RECORD_SIZE;

const XMAX_OFFSET: usize = 24;

/// One version of one row, as stored on disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VersionRecord {
    pub key: u64,
    pub value: u64,
    /// Transaction that created this version.
    pub xmin: u64,
    /// Transaction that deleted/superseded this version; 0 = live.
    pub xmax: u64,
}

impl VersionRecord {
    fn encode_into(&self, page: &mut [u8], base: usize) {
        page[base..base + 8].copy_from_slice(&self.key.to_le_bytes());
        page[base + 8..base + 16].copy_from_slice(&self.value.to_le_bytes());
        page[base + 16..base + 24].copy_from_slice(&self.xmin.to_le_bytes());
        page[base + 24..base + 32].copy_from_slice(&self.xmax.to_le_bytes());
    }

    fn decode_from(page: &[u8], base: usize) -> VersionRecord {
        VersionRecord {
            key: read_u64(page, base),
            value: read_u64(page, base + 8),
            xmin: read_u64(page, base + 16),
            xmax: read_u64(page, base + 24),
        }
    }
}

pub(crate) fn pack_rid(page_id: u32, slot: u16) -> u64 {
    (u64::from(page_id)) << 16 | u64::from(slot)
}

pub(crate) fn unpack_rid(rid: u64) -> (u32, u16) {
    ((rid >> 16) as u32, (rid & 0xFFFF) as u16)
}

/// Append-mostly heap of version records over a [`PageStore`].
///
/// Run on a `LoggedPageStore`, every append and every in-place `xmax`
/// update is write-ahead logged with the acting transaction's id.
#[derive(Debug)]
pub(crate) struct VersionHeap<P: PageStore> {
    store: P,
    /// Heap pages in allocation order; the last one takes new appends.
    heap_pages: Vec<u32>,
}

impl<P: PageStore> VersionHeap<P> {
    /// Opens the heap, scanning the shared data file for heap-tagged
    /// pages. Returns the heap plus every stored record in append order
    /// (page order, then slot order) so the caller can rebuild its
    /// in-memory version chains.
    pub(crate) fn open(mut store: P) -> Result<(Self, Vec<(u64, VersionRecord)>), TransactionError> {
        let mut heap_pages = Vec::new();
        let mut records = Vec::new();
        for page_id in 0..store.num_pages() {
            let page = store.read_page(page_id)?;
            if page[0] != HEAP_TAG {
                continue;
            }
            let count = read_count(&page);
            if count > RECORDS_PER_PAGE {
                return Err(TransactionError::Corrupt {
                    reason: "heap page record count exceeds capacity",
                });
            }
            heap_pages.push(page_id);
            for slot in 0..count {
                let record = VersionRecord::decode_from(&page, HEAP_HEADER + slot * VERSION_RECORD_SIZE);
                records.push((pack_rid(page_id, slot as u16), record));
            }
        }
        Ok((VersionHeap { store, heap_pages }, records))
    }

    /// Appends a version record, returning its RID.
    pub(crate) fn append(&mut self, record: VersionRecord) -> Result<u64, TransactionError> {
        if let Some(&page_id) = self.heap_pages.last() {
            let mut page = self.store.read_page(page_id)?;
            let count = read_count(&page);
            if count < RECORDS_PER_PAGE {
                record.encode_into(&mut page, HEAP_HEADER + count * VERSION_RECORD_SIZE);
                write_count(&mut page, count + 1);
                self.store.write_page(page_id, &page)?;
                return Ok(pack_rid(page_id, count as u16));
            }
        }

        let mut page = [0u8; PAGE_SIZE];
        page[0] = HEAP_TAG;
        write_count(&mut page, 1);
        record.encode_into(&mut page, HEAP_HEADER);
        let page_id = self.store.num_pages();
        self.store.write_page(page_id, &page)?;
        self.heap_pages.push(page_id);
        Ok(pack_rid(page_id, 0))
    }

    /// Stamps `xmax` on the record at `rid`, in place.
    pub(crate) fn set_xmax(&mut self, rid: u64, xmax: u64) -> Result<(), TransactionError> {
        let (page_id, slot) = unpack_rid(rid);
        let mut page = self.store.read_page(page_id)?;
        let base = self.slot_base(&page, slot)?;
        page[base + XMAX_OFFSET..base + XMAX_OFFSET + 8].copy_from_slice(&xmax.to_le_bytes());
        self.store.write_page(page_id, &page)?;
        Ok(())
    }

    /// Reads the record at `rid`.
    pub(crate) fn record_at(&mut self, rid: u64) -> Result<VersionRecord, TransactionError> {
        let (page_id, slot) = unpack_rid(rid);
        let page = self.store.read_page(page_id)?;
        let base = self.slot_base(&page, slot)?;
        Ok(VersionRecord::decode_from(&page, base))
    }

    fn slot_base(&self, page: &[u8; PAGE_SIZE], slot: u16) -> Result<usize, TransactionError> {
        if page[0] != HEAP_TAG {
            return Err(TransactionError::Corrupt {
                reason: "RID does not point at a heap page",
            });
        }
        if usize::from(slot) >= read_count(page) {
            return Err(TransactionError::Corrupt {
                reason: "RID slot is past the page's record count",
            });
        }
        Ok(HEAP_HEADER + usize::from(slot) * VERSION_RECORD_SIZE)
    }
}

fn read_count(page: &[u8; PAGE_SIZE]) -> usize {
    u16::from_le_bytes([page[2], page[3]]) as usize
}

fn write_count(page: &mut [u8; PAGE_SIZE], count: usize) {
    page[2..4].copy_from_slice(&(count as u16).to_le_bytes());
}

fn read_u64(page: &[u8], off: usize) -> u64 {
    u64::from_le_bytes([
        page[off],
        page[off + 1],
        page[off + 2],
        page[off + 3],
        page[off + 4],
        page[off + 5],
        page[off + 6],
        page[off + 7],
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::DiskManager;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};

    struct TempFile {
        path: PathBuf,
    }

    impl TempFile {
        fn new(tag: &str) -> Self {
            static COUNTER: AtomicU32 = AtomicU32::new(0);
            let id = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "fluxdb_heap_{}_{}_{}.db",
                std::process::id(),
                id,
                tag
            ));
            let _ = std::fs::remove_file(&path);
            TempFile { path }
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
        }
    }

    fn record(key: u64, xmin: u64) -> VersionRecord {
        VersionRecord {
            key,
            value: key * 10,
            xmin,
            xmax: 0,
        }
    }

    #[test]
    fn rid_packing_round_trips() {
        for (page, slot) in [(0u32, 0u16), (1, 126), (7, 42), (u32::MAX, u16::MAX)] {
            assert_eq!(unpack_rid(pack_rid(page, slot)), (page, slot));
        }
    }

    #[test]
    fn append_and_read_back() {
        let tmp = TempFile::new("append");
        let disk = DiskManager::open(&tmp.path).unwrap();
        let (mut heap, existing) = VersionHeap::open(disk).unwrap();
        assert!(existing.is_empty());

        let rec = record(5, 2);
        let rid = heap.append(rec).unwrap();
        assert_eq!(heap.record_at(rid).unwrap(), rec);
    }

    #[test]
    fn set_xmax_updates_in_place() {
        let tmp = TempFile::new("xmax");
        let disk = DiskManager::open(&tmp.path).unwrap();
        let (mut heap, _) = VersionHeap::open(disk).unwrap();

        let rid = heap.append(record(1, 2)).unwrap();
        heap.set_xmax(rid, 9).unwrap();

        let rec = heap.record_at(rid).unwrap();
        assert_eq!(rec.xmax, 9);
        assert_eq!(rec.xmin, 2, "xmin must be untouched");
        assert_eq!(rec.key, 1);
    }

    #[test]
    fn appends_roll_over_to_a_new_page_when_full() {
        let tmp = TempFile::new("rollover");
        let disk = DiskManager::open(&tmp.path).unwrap();
        let (mut heap, _) = VersionHeap::open(disk).unwrap();

        let mut rids = Vec::new();
        for i in 0..(RECORDS_PER_PAGE as u64 + 3) {
            rids.push(heap.append(record(i, 1)).unwrap());
        }

        let (first_page, _) = unpack_rid(rids[0]);
        let (last_of_first, slot) = unpack_rid(rids[RECORDS_PER_PAGE - 1]);
        assert_eq!(last_of_first, first_page);
        assert_eq!(slot as usize, RECORDS_PER_PAGE - 1);

        let (second_page, first_slot) = unpack_rid(rids[RECORDS_PER_PAGE]);
        assert_ne!(second_page, first_page);
        assert_eq!(first_slot, 0);

        for (i, rid) in rids.iter().enumerate() {
            assert_eq!(heap.record_at(*rid).unwrap(), record(i as u64, 1));
        }
    }

    #[test]
    fn reopen_scans_records_in_append_order() {
        let tmp = TempFile::new("rescan");
        let n = RECORDS_PER_PAGE as u64 + 10;
        let mut rids = Vec::new();
        {
            let disk = DiskManager::open(&tmp.path).unwrap();
            let (mut heap, _) = VersionHeap::open(disk).unwrap();
            for i in 0..n {
                rids.push(heap.append(record(i, 1)).unwrap());
            }
            heap.set_xmax(rids[3], 42).unwrap();
        }

        let disk = DiskManager::open(&tmp.path).unwrap();
        let (mut heap, scanned) = VersionHeap::open(disk).unwrap();
        assert_eq!(scanned.len(), n as usize);
        for (i, (rid, rec)) in scanned.iter().enumerate() {
            assert_eq!(*rid, rids[i], "record {i} rid");
            assert_eq!(rec.key, i as u64);
            assert_eq!(rec.xmax, if i == 3 { 42 } else { 0 });
        }

        // The reopened heap keeps appending where it left off.
        let rid = heap.append(record(n, 2)).unwrap();
        assert!(rid > rids[n as usize - 1]);
    }

    #[test]
    fn bad_rids_are_rejected() {
        let tmp = TempFile::new("bad_rid");
        let disk = DiskManager::open(&tmp.path).unwrap();
        let (mut heap, _) = VersionHeap::open(disk).unwrap();
        let rid = heap.append(record(1, 1)).unwrap();

        // Slot past the record count.
        let (page_id, _) = unpack_rid(rid);
        assert!(matches!(
            heap.record_at(pack_rid(page_id, 5)),
            Err(TransactionError::Corrupt { .. })
        ));
    }
}
