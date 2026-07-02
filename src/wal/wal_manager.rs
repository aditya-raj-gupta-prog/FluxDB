use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use super::error::WalError;
use super::record::{self, LogRecord, OperationType};
use crate::storage::{DiskManager, PAGE_SIZE};

/// Outcome of a [`WalManager::recover`] pass.
#[derive(Debug, PartialEq, Eq)]
pub struct RecoveryReport {
    /// How many durable log records were replayed against the data file.
    pub records_replayed: usize,
    /// LSN of the last replayed record, if any.
    pub last_lsn: Option<u64>,
}

/// Append-only write-ahead log.
///
/// Callers must log a change with [`append_record`](Self::append_record)
/// *before* applying it to the data file. Each append is atomic in the
/// crash-recovery sense: the frame is written in a single syscall and
/// fsynced before the call returns, and a frame that was only partially
/// on disk when the process died fails its checksum and is discarded by
/// the next [`open`](Self::open).
#[derive(Debug)]
pub struct WalManager {
    file: File,
    /// LSN the next append will receive.
    next_lsn: u64,
    /// Length of the validated prefix of the log; appends go here.
    log_len: u64,
}

impl WalManager {
    /// Opens the log at `path`, creating it if absent.
    ///
    /// Scans the existing contents, and if the file ends in a torn or
    /// corrupt frame (the signature of a crash mid-append), truncates it
    /// back to the last valid record.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, WalError> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(path)?;

        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        let (records, valid_len) = record::scan(&bytes);

        if valid_len < bytes.len() {
            file.set_len(valid_len as u64)?;
            file.sync_all()?;
        }

        let next_lsn = records.last().map_or(1, |r| r.lsn + 1);
        Ok(WalManager {
            file,
            next_lsn,
            log_len: valid_len as u64,
        })
    }

    /// LSN that the next appended record will receive.
    pub fn next_lsn(&self) -> u64 {
        self.next_lsn
    }

    /// Appends one record and flushes it to disk before returning.
    ///
    /// Returns the LSN assigned to the record. `before` and `after` are
    /// the page bytes around the change; each may be empty but cannot
    /// exceed a page. When the call returns, the record is durable.
    pub fn append_record(
        &mut self,
        txn_id: u64,
        op: OperationType,
        page_id: u32,
        before: &[u8],
        after: &[u8],
    ) -> Result<u64, WalError> {
        if before.len() > PAGE_SIZE {
            return Err(WalError::PayloadTooLarge { len: before.len() });
        }
        if after.len() > PAGE_SIZE {
            return Err(WalError::PayloadTooLarge { len: after.len() });
        }

        let record = LogRecord {
            lsn: self.next_lsn,
            txn_id,
            op,
            page_id,
            before: before.to_vec(),
            after: after.to_vec(),
        };
        let frame = record.encode();

        self.file.seek(SeekFrom::Start(self.log_len))?;
        self.file.write_all(&frame)?;
        self.file.sync_data()?;

        self.log_len += frame.len() as u64;
        let lsn = self.next_lsn;
        self.next_lsn += 1;
        Ok(lsn)
    }

    /// Returns every durable record in the log, in LSN order.
    ///
    /// The transaction layer scans these at startup to learn which
    /// transactions committed or aborted and what the highest assigned
    /// transaction id was.
    pub fn records(&mut self) -> Result<Vec<LogRecord>, WalError> {
        self.file.seek(SeekFrom::Start(0))?;
        let mut bytes = Vec::new();
        self.file.read_to_end(&mut bytes)?;
        Ok(record::scan(&bytes).0)
    }

    /// Replays every durable log record against `disk` in LSN order.
    ///
    /// Recovery is redo-only: each record's after-image is applied at the
    /// start of its page, so changes that were logged but never reached
    /// the data file before a crash are reconstructed. Replaying a record
    /// whose effect already made it to disk rewrites identical bytes, so
    /// the pass is idempotent.
    pub fn recover(&mut self, disk: &mut DiskManager) -> Result<RecoveryReport, WalError> {
        self.file.seek(SeekFrom::Start(0))?;
        let mut bytes = Vec::new();
        self.file.read_to_end(&mut bytes)?;
        let (records, _) = record::scan(&bytes);

        let mut report = RecoveryReport {
            records_replayed: 0,
            last_lsn: None,
        };
        for record in records {
            // Lifecycle markers carry no page image; nothing to redo.
            if matches!(
                record.op,
                OperationType::Commit | OperationType::Abort
            ) {
                continue;
            }
            let mut page = if record.page_id < disk.num_pages() {
                disk.read_page(record.page_id)?
            } else {
                [0u8; PAGE_SIZE]
            };
            page[..record.after.len()].copy_from_slice(&record.after);
            disk.write_page(record.page_id, &page)?;

            report.records_replayed += 1;
            report.last_lsn = Some(record.lsn);
        }
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
                "fluxdb_wal_unit_{}_{}_{}.log",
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

    #[test]
    fn append_assigns_sequential_lsns() {
        let tmp = TempFile::new("lsns");
        let mut wal = WalManager::open(&tmp.path).unwrap();
        assert_eq!(wal.next_lsn(), 1);

        let a = wal
            .append_record(1, OperationType::Insert, 0, &[], &[1, 2])
            .unwrap();
        let b = wal
            .append_record(1, OperationType::Update, 0, &[1, 2], &[3, 4])
            .unwrap();
        assert_eq!((a, b), (1, 2));
        assert_eq!(wal.next_lsn(), 3);
    }

    #[test]
    fn lsn_sequence_survives_reopen() {
        let tmp = TempFile::new("reopen");
        {
            let mut wal = WalManager::open(&tmp.path).unwrap();
            wal.append_record(1, OperationType::Insert, 0, &[], &[1])
                .unwrap();
            wal.append_record(1, OperationType::Insert, 1, &[], &[2])
                .unwrap();
        }
        let wal = WalManager::open(&tmp.path).unwrap();
        assert_eq!(wal.next_lsn(), 3);
    }

    #[test]
    fn oversized_payload_is_rejected() {
        let tmp = TempFile::new("oversized");
        let mut wal = WalManager::open(&tmp.path).unwrap();
        let too_big = vec![0u8; PAGE_SIZE + 1];
        assert!(matches!(
            wal.append_record(1, OperationType::Insert, 0, &[], &too_big),
            Err(WalError::PayloadTooLarge { .. })
        ));
        assert!(matches!(
            wal.append_record(1, OperationType::Insert, 0, &too_big, &[]),
            Err(WalError::PayloadTooLarge { .. })
        ));
        // Rejected appends must not consume an LSN or grow the log.
        assert_eq!(wal.next_lsn(), 1);
        assert_eq!(std::fs::metadata(&tmp.path).unwrap().len(), 0);
    }

    #[test]
    fn open_truncates_trailing_garbage() {
        let tmp = TempFile::new("garbage");
        let valid_len;
        {
            let mut wal = WalManager::open(&tmp.path).unwrap();
            wal.append_record(1, OperationType::Insert, 0, &[], &[7; 16])
                .unwrap();
            valid_len = std::fs::metadata(&tmp.path).unwrap().len();
        }
        // Simulate a crash mid-append: a partial frame at the tail.
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&tmp.path)
                .unwrap();
            f.write_all(&[0xEE; 11]).unwrap();
        }

        let wal = WalManager::open(&tmp.path).unwrap();
        assert_eq!(std::fs::metadata(&tmp.path).unwrap().len(), valid_len);
        assert_eq!(wal.next_lsn(), 2);
    }
}
