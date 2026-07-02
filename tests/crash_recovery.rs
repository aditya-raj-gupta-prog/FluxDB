//! Integration tests for Module 2: WAL crash recovery.
//!
//! A "sudden process crash" is simulated at the file level: the WAL is
//! fsynced by `append_record`, so we drop the managers without applying
//! (some or all) changes to the data file — exactly the on-disk state a
//! killed process leaves behind — and for crashes *during* an append we
//! splice partial or corrupted frame bytes onto the log ourselves. A new
//! process is then simulated by reopening both files from scratch.

use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

use fluxdb::storage::{DiskManager, PAGE_SIZE};
use fluxdb::wal::{OperationType, WalManager};

/// A pair of temp paths (data file + log file) cleaned up on drop.
struct TestDb {
    db_path: PathBuf,
    wal_path: PathBuf,
}

impl TestDb {
    fn new(tag: &str) -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let base = std::env::temp_dir().join(format!(
            "fluxdb_crash_{}_{}_{}",
            std::process::id(),
            id,
            tag
        ));
        let db_path = base.with_extension("db");
        let wal_path = base.with_extension("log");
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(&wal_path);
        TestDb { db_path, wal_path }
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.db_path);
        let _ = std::fs::remove_file(&self.wal_path);
    }
}

fn page_filled_with(byte: u8) -> [u8; PAGE_SIZE] {
    [byte; PAGE_SIZE]
}

#[test]
fn crash_before_any_data_flush_recovers_all_pages() {
    let env = TestDb::new("no_flush");

    // "Process one": log three inserts, then crash before a single page
    // reaches the data file.
    {
        let mut wal = WalManager::open(&env.wal_path).unwrap();
        let _disk = DiskManager::open(&env.db_path).unwrap();
        for (page_id, byte) in [(0u32, 0xAA_u8), (1, 0xBB), (2, 0xCC)] {
            wal.append_record(1, OperationType::Insert, page_id, &[], &page_filled_with(byte))
                .unwrap();
        }
        // Managers dropped here without any write_page calls: crash.
    }

    // "Process two": restart and recover.
    let mut wal = WalManager::open(&env.wal_path).unwrap();
    let mut disk = DiskManager::open(&env.db_path).unwrap();
    assert_eq!(disk.num_pages(), 0, "data file must start empty");

    let report = wal.recover(&mut disk).unwrap();
    assert_eq!(report.records_replayed, 3);
    assert_eq!(report.last_lsn, Some(3));

    assert_eq!(disk.num_pages(), 3);
    assert_eq!(disk.read_page(0).unwrap()[..], page_filled_with(0xAA)[..]);
    assert_eq!(disk.read_page(1).unwrap()[..], page_filled_with(0xBB)[..]);
    assert_eq!(disk.read_page(2).unwrap()[..], page_filled_with(0xCC)[..]);
}

#[test]
fn crash_after_partial_data_flush_recovers_the_rest() {
    let env = TestDb::new("partial_flush");
    let images: Vec<[u8; PAGE_SIZE]> = (0..5u8).map(|i| page_filled_with(i + 1)).collect();

    // Log all five changes (WAL-first), but only two page writes make it
    // to the data file before the crash.
    {
        let mut wal = WalManager::open(&env.wal_path).unwrap();
        let mut disk = DiskManager::open(&env.db_path).unwrap();
        for (i, image) in images.iter().enumerate() {
            wal.append_record(1, OperationType::Insert, i as u32, &[], image)
                .unwrap();
        }
        disk.write_page(0, &images[0]).unwrap();
        disk.write_page(1, &images[1]).unwrap();
    }

    let mut wal = WalManager::open(&env.wal_path).unwrap();
    let mut disk = DiskManager::open(&env.db_path).unwrap();
    assert_eq!(disk.num_pages(), 2);

    let report = wal.recover(&mut disk).unwrap();
    assert_eq!(report.records_replayed, 5);

    assert_eq!(disk.num_pages(), 5);
    for (i, image) in images.iter().enumerate() {
        assert_eq!(disk.read_page(i as u32).unwrap()[..], image[..]);
    }
}

#[test]
fn crash_mid_append_leaves_torn_frame_that_recovery_discards() {
    let env = TestDb::new("torn_frame");

    {
        let mut wal = WalManager::open(&env.wal_path).unwrap();
        wal.append_record(1, OperationType::Insert, 0, &[], &page_filled_with(0x11))
            .unwrap();
        wal.append_record(1, OperationType::Insert, 1, &[], &page_filled_with(0x22))
            .unwrap();
    }
    let intact_len = std::fs::metadata(&env.wal_path).unwrap().len();

    // Crash mid-append: only a fragment of a third frame hits the disk.
    // A frame starts with a plausible length prefix, so fake one followed
    // by a fraction of the promised body.
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&env.wal_path)
            .unwrap();
        f.write_all(&(200u32).to_le_bytes()).unwrap();
        f.write_all(&[0x5A; 60]).unwrap();
    }

    let mut wal = WalManager::open(&env.wal_path).unwrap();
    assert_eq!(
        std::fs::metadata(&env.wal_path).unwrap().len(),
        intact_len,
        "open() must truncate the torn tail"
    );

    let mut disk = DiskManager::open(&env.db_path).unwrap();
    let report = wal.recover(&mut disk).unwrap();
    assert_eq!(report.records_replayed, 2);
    assert_eq!(disk.num_pages(), 2);
    assert_eq!(disk.read_page(0).unwrap()[..], page_filled_with(0x11)[..]);
    assert_eq!(disk.read_page(1).unwrap()[..], page_filled_with(0x22)[..]);

    // The log stays usable: the next append reuses the reclaimed LSN.
    let lsn = wal
        .append_record(2, OperationType::Insert, 2, &[], &page_filled_with(0x33))
        .unwrap();
    assert_eq!(lsn, 3);
}

#[test]
fn corrupted_record_ends_the_durable_log_at_the_last_good_frame() {
    let env = TestDb::new("corrupt");

    let first_frame_len;
    {
        let mut wal = WalManager::open(&env.wal_path).unwrap();
        wal.append_record(1, OperationType::Insert, 0, &[], &page_filled_with(0x77))
            .unwrap();
        first_frame_len = std::fs::metadata(&env.wal_path).unwrap().len();
        wal.append_record(1, OperationType::Insert, 1, &[], &page_filled_with(0x88))
            .unwrap();
        wal.append_record(1, OperationType::Insert, 2, &[], &page_filled_with(0x99))
            .unwrap();
    }

    // Flip one payload byte inside the second frame (bit rot / partial
    // sector write). Everything from that frame on becomes untrusted.
    {
        let mut bytes = std::fs::read(&env.wal_path).unwrap();
        let target = first_frame_len as usize + 100;
        bytes[target] ^= 0xFF;
        std::fs::write(&env.wal_path, &bytes).unwrap();
    }

    let mut wal = WalManager::open(&env.wal_path).unwrap();
    assert_eq!(
        std::fs::metadata(&env.wal_path).unwrap().len(),
        first_frame_len
    );

    let mut disk = DiskManager::open(&env.db_path).unwrap();
    let report = wal.recover(&mut disk).unwrap();
    assert_eq!(report.records_replayed, 1);
    assert_eq!(report.last_lsn, Some(1));
    assert_eq!(disk.num_pages(), 1);
    assert_eq!(disk.read_page(0).unwrap()[..], page_filled_with(0x77)[..]);
    assert_eq!(wal.next_lsn(), 2);
}

#[test]
fn recovery_replays_updates_and_deletes_in_lsn_order() {
    let env = TestDb::new("ordering");

    // One page goes through insert -> update -> delete (delete's after
    // image is the zeroed page). Only the final image must survive.
    {
        let mut wal = WalManager::open(&env.wal_path).unwrap();
        let v1 = page_filled_with(0x01);
        let v2 = page_filled_with(0x02);
        let gone = page_filled_with(0x00);
        wal.append_record(9, OperationType::Insert, 0, &[], &v1)
            .unwrap();
        wal.append_record(9, OperationType::Update, 0, &v1, &v2)
            .unwrap();
        wal.append_record(9, OperationType::Delete, 0, &v2, &gone)
            .unwrap();
    }

    let mut wal = WalManager::open(&env.wal_path).unwrap();
    let mut disk = DiskManager::open(&env.db_path).unwrap();
    let report = wal.recover(&mut disk).unwrap();

    assert_eq!(report.records_replayed, 3);
    assert_eq!(disk.read_page(0).unwrap()[..], page_filled_with(0x00)[..]);
}

#[test]
fn recovery_is_idempotent() {
    let env = TestDb::new("idempotent");

    {
        let mut wal = WalManager::open(&env.wal_path).unwrap();
        wal.append_record(1, OperationType::Insert, 0, &[], &page_filled_with(0xF0))
            .unwrap();
        wal.append_record(1, OperationType::Insert, 1, &[], &page_filled_with(0x0F))
            .unwrap();
    }

    let mut wal = WalManager::open(&env.wal_path).unwrap();
    let mut disk = DiskManager::open(&env.db_path).unwrap();

    let first = wal.recover(&mut disk).unwrap();
    let second = wal.recover(&mut disk).unwrap();
    assert_eq!(first, second, "a second pass must be a no-op rewrite");

    assert_eq!(disk.num_pages(), 2);
    assert_eq!(disk.read_page(0).unwrap()[..], page_filled_with(0xF0)[..]);
    assert_eq!(disk.read_page(1).unwrap()[..], page_filled_with(0x0F)[..]);
}

#[test]
fn partial_page_after_image_patches_page_prefix() {
    let env = TestDb::new("partial_image");

    // Apply a full page, then log an update whose after image covers only
    // the first 8 bytes. Recovery must patch the prefix and leave the
    // rest of the page intact.
    {
        let mut wal = WalManager::open(&env.wal_path).unwrap();
        let mut disk = DiskManager::open(&env.db_path).unwrap();
        let base = page_filled_with(0xAB);
        wal.append_record(1, OperationType::Insert, 0, &[], &base)
            .unwrap();
        disk.write_page(0, &base).unwrap();
        wal.append_record(2, OperationType::Update, 0, &base[..8], &[0xCD; 8])
            .unwrap();
        // Crash before the update reaches the data file.
    }

    let mut wal = WalManager::open(&env.wal_path).unwrap();
    let mut disk = DiskManager::open(&env.db_path).unwrap();
    wal.recover(&mut disk).unwrap();

    let page = disk.read_page(0).unwrap();
    assert_eq!(page[..8], [0xCD; 8]);
    assert_eq!(page[8..], page_filled_with(0xAB)[8..]);
}
