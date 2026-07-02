use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, Mutex};

use super::error::TransactionError;
use super::manager::{Snapshot, TransactionManager, TxnState};
use super::store::{MemVersion, VersionStore};
use super::version::{VersionHeap, VersionRecord};
use crate::index::BPlusTree;
use crate::storage::DiskManager;
use crate::wal::{LoggedPageStore, OperationType, WalManager};

/// A handle to one running transaction.
///
/// The handle is consumed by [`Database::commit`] and [`Database::abort`],
/// so a finished transaction cannot be used again — the type system
/// enforces the lifecycle. Dropping a handle without finishing it leaks
/// an Active entry in the transaction table; always commit or abort.
#[derive(Debug)]
pub struct Transaction {
    id: u64,
    snapshot: Snapshot,
    /// Keys this transaction wrote, for abort cleanup.
    writes: Vec<u64>,
}

impl Transaction {
    pub fn id(&self) -> u64 {
        self.id
    }
}

/// Everything that touches the data file or the WAL. Guarded by one
/// mutex so durable mutations (and their conflict checks) serialize;
/// the read path never acquires it.
#[derive(Debug)]
struct DurableCore {
    pages: LoggedPageStore,
    wal: Arc<Mutex<WalManager>>,
    heap: VersionHeap<LoggedPageStore>,
    index: BPlusTree<LoggedPageStore>,
}

/// The FluxDB MVCC storage engine.
///
/// One data file holds both B+Tree index pages and version-heap pages;
/// one WAL covers every page write in it, each attributed to the acting
/// transaction. Row versions carry `xmin`/`xmax`, reads resolve
/// visibility against a begin-time [`Snapshot`] (snapshot isolation),
/// and write-write conflicts abort the later writer (first-updater-wins).
///
/// Concurrency model:
/// - **Reads never block writes.** `get` touches only the copy-on-write
///   [`VersionStore`] and the transaction state table, holding each read
///   lock for nanoseconds and never across I/O.
/// - **Writes serialize** on the durable-core mutex, which makes each
///   operation's conflict-check-then-mutate sequence atomic.
///
/// Durability: every heap/index page write is WAL-logged before it hits
/// the data file; commit appends a fsynced Commit marker. On reopen the
/// WAL is redo-replayed to reconstruct the pages, and versions whose
/// `xmin` never committed are simply not loaded — uncommitted work
/// vanishes without needing undo. Dead heap slots and WAL growth are
/// reclaimed by vacuuming/checkpointing, which is future work.
#[derive(Debug)]
pub struct Database {
    txns: TransactionManager,
    store: VersionStore,
    core: Mutex<DurableCore>,
}

impl Database {
    /// Opens (or creates) the engine over a data file and its WAL,
    /// running crash recovery first.
    pub fn open(
        data_path: impl AsRef<Path>,
        wal_path: impl AsRef<Path>,
    ) -> Result<Self, TransactionError> {
        let mut wal = WalManager::open(wal_path)?;
        let mut disk = DiskManager::open(data_path)?;

        // Redo every durable page image so the file matches the log,
        // then learn each transaction's outcome from the markers.
        wal.recover(&mut disk)?;
        let mut committed = HashSet::new();
        let mut aborted = HashSet::new();
        let mut max_txn = 0u64;
        for record in wal.records()? {
            max_txn = max_txn.max(record.txn_id);
            match record.op {
                OperationType::Commit => {
                    committed.insert(record.txn_id);
                }
                OperationType::Abort => {
                    aborted.insert(record.txn_id);
                }
                _ => {}
            }
        }

        let wal = Arc::new(Mutex::new(wal));
        let disk = Arc::new(Mutex::new(disk));
        let pages = LoggedPageStore::new(disk, Arc::clone(&wal));

        let index = BPlusTree::open_on(pages.clone())?;
        let (heap, records) = VersionHeap::open(pages.clone())?;

        // Only committed versions come back to life; an uncommitted
        // xmax means the deleter died, so the version is still live.
        let store = VersionStore::new();
        for (rid, record) in records {
            if !committed.contains(&record.xmin) {
                continue;
            }
            let xmax = if committed.contains(&record.xmax) {
                record.xmax
            } else {
                0
            };
            store.append(
                record.key,
                MemVersion {
                    value: record.value,
                    xmin: record.xmin,
                    xmax,
                    rid,
                },
            )?;
        }

        Ok(Database {
            txns: TransactionManager::bootstrap(max_txn + 1, committed, aborted),
            store,
            core: Mutex::new(DurableCore {
                pages,
                wal,
                heap,
                index,
            }),
        })
    }

    /// Starts a transaction with a fresh snapshot.
    pub fn begin(&self) -> Result<Transaction, TransactionError> {
        let (id, snapshot) = self.txns.begin()?;
        Ok(Transaction {
            id,
            snapshot,
            writes: Vec::new(),
        })
    }

    /// Reads the value of `key` as of the transaction's snapshot.
    ///
    /// Lock-light by design: clones the version chain's `Arc` and walks
    /// it without holding anything, so readers cannot stall writers.
    pub fn get(&self, txn: &Transaction, key: u64) -> Result<Option<u64>, TransactionError> {
        let Some(chain) = self.store.chain(key)? else {
            return Ok(None);
        };
        for version in chain.iter().rev() {
            if self.visible(version, txn)? {
                return Ok(Some(version.value));
            }
        }
        Ok(None)
    }

    /// Inserts `key -> value`. Fails with [`TransactionError::DuplicateKey`]
    /// if a visible version exists, or [`TransactionError::WriteConflict`]
    /// if a concurrent transaction has the key pending.
    pub fn insert(
        &self,
        txn: &mut Transaction,
        key: u64,
        value: u64,
    ) -> Result<(), TransactionError> {
        let mut core = self.lock_core()?;
        self.ensure_active(txn)?;
        let chain = self.store.chain(key)?;
        self.check_write(chain.as_deref(), txn, key)?;
        if self.newest_visible(chain.as_deref(), txn)?.is_some() {
            return Err(TransactionError::DuplicateKey { key });
        }

        core.pages.set_txn(txn.id);
        let rid = core.heap.append(VersionRecord {
            key,
            value,
            xmin: txn.id,
            xmax: 0,
        })?;
        core.index.insert(key, rid)?;
        self.store.append(
            key,
            MemVersion {
                value,
                xmin: txn.id,
                xmax: 0,
                rid,
            },
        )?;
        txn.writes.push(key);
        Ok(())
    }

    /// Replaces the visible version of `key` with a new one.
    pub fn update(
        &self,
        txn: &mut Transaction,
        key: u64,
        value: u64,
    ) -> Result<(), TransactionError> {
        let mut core = self.lock_core()?;
        self.ensure_active(txn)?;
        let chain = self.store.chain(key)?;
        self.check_write(chain.as_deref(), txn, key)?;
        let Some(target) = self.newest_visible(chain.as_deref(), txn)? else {
            return Err(TransactionError::KeyNotFound { key });
        };

        core.pages.set_txn(txn.id);
        core.heap.set_xmax(target.rid, txn.id)?;
        let rid = core.heap.append(VersionRecord {
            key,
            value,
            xmin: txn.id,
            xmax: 0,
        })?;
        core.index.insert(key, rid)?;

        self.store.set_xmax(key, target.rid, txn.id)?;
        self.store.append(
            key,
            MemVersion {
                value,
                xmin: txn.id,
                xmax: 0,
                rid,
            },
        )?;
        txn.writes.push(key);
        Ok(())
    }

    /// Deletes the visible version of `key` by stamping its `xmax`.
    /// Older snapshots keep seeing the row until they finish.
    pub fn delete(&self, txn: &mut Transaction, key: u64) -> Result<(), TransactionError> {
        let mut core = self.lock_core()?;
        self.ensure_active(txn)?;
        let chain = self.store.chain(key)?;
        self.check_write(chain.as_deref(), txn, key)?;
        let Some(target) = self.newest_visible(chain.as_deref(), txn)? else {
            return Err(TransactionError::KeyNotFound { key });
        };

        core.pages.set_txn(txn.id);
        core.heap.set_xmax(target.rid, txn.id)?;
        self.store.set_xmax(key, target.rid, txn.id)?;
        txn.writes.push(key);
        Ok(())
    }

    /// Makes the transaction's writes durable and visible.
    ///
    /// The Commit marker is fsynced by the WAL before the transaction is
    /// marked committed; the mark is the visibility point for readers.
    pub fn commit(&self, txn: Transaction) -> Result<(), TransactionError> {
        let core = self.lock_core()?;
        self.ensure_active(&txn)?;
        if !txn.writes.is_empty() {
            core.wal
                .lock()
                .map_err(|_| TransactionError::LockPoisoned)?
                .append_record(txn.id, OperationType::Commit, 0, &[], &[])?;
        }
        self.txns.mark_committed(txn.id)
    }

    /// Rolls the transaction back: its versions vanish from the read
    /// path and its delete stamps are removed.
    pub fn abort(&self, txn: Transaction) -> Result<(), TransactionError> {
        let core = self.lock_core()?;
        self.ensure_active(&txn)?;
        for &key in &txn.writes {
            self.store.purge_txn(key, txn.id)?;
        }
        if !txn.writes.is_empty() {
            core.wal
                .lock()
                .map_err(|_| TransactionError::LockPoisoned)?
                .append_record(txn.id, OperationType::Abort, 0, &[], &[])?;
        }
        self.txns.mark_aborted(txn.id)
    }

    /// Cross-checks the in-memory chains against the B+Tree and the heap:
    /// every keyed chain must be indexed, the indexed RID must be at
    /// least as new as the newest chain version, and the heap record it
    /// points at must carry the same key.
    pub fn check_consistency(&self) -> Result<(), TransactionError> {
        let mut core = self.lock_core()?;
        for key in self.store.keys()? {
            let Some(chain) = self.store.chain(key)? else {
                continue;
            };
            let Some(newest) = chain.last() else {
                continue;
            };
            let rid = core
                .index
                .get(key)?
                .ok_or(TransactionError::Corrupt {
                    reason: "key with live versions is missing from the index",
                })?;
            if rid < newest.rid {
                return Err(TransactionError::Corrupt {
                    reason: "index points at an older version than the chain head",
                });
            }
            let record = core.heap.record_at(rid)?;
            if record.key != key {
                return Err(TransactionError::Corrupt {
                    reason: "indexed RID resolves to a different key",
                });
            }
        }
        Ok(())
    }

    // --- visibility & conflicts -------------------------------------------

    /// Snapshot-isolation visibility: a version is visible when its
    /// creator committed before the snapshot (or is the reader itself)
    /// and no deleter did the same.
    fn visible(&self, version: &MemVersion, txn: &Transaction) -> Result<bool, TransactionError> {
        let created_visible = if version.xmin == txn.id {
            true
        } else {
            self.committed_before(version.xmin, &txn.snapshot)?
        };
        if !created_visible {
            return Ok(false);
        }
        if version.xmax == 0 {
            return Ok(true);
        }
        if version.xmax == txn.id {
            return Ok(false); // deleted by this very transaction
        }
        Ok(!self.committed_before(version.xmax, &txn.snapshot)?)
    }

    /// Did `id` commit strictly before `snap` was taken? Relies on the
    /// linearized begin: any id below `read_ts` that is not in the
    /// active set had already finished when the snapshot was captured.
    fn committed_before(&self, id: u64, snap: &Snapshot) -> Result<bool, TransactionError> {
        Ok(id < snap.read_ts
            && !snap.active.contains(&id)
            && self.txns.is_committed(id)?)
    }

    /// First-updater-wins: refuses to write a key whose newest version
    /// was touched by a transaction we cannot see — either still active
    /// (pending) or committed after our snapshot (we would lose the
    /// update). Called with the durable-core mutex held, which makes the
    /// check atomic with the mutation that follows.
    fn check_write(
        &self,
        chain: Option<&Vec<MemVersion>>,
        txn: &Transaction,
        key: u64,
    ) -> Result<(), TransactionError> {
        let Some(head) = chain.and_then(|c| c.last()) else {
            return Ok(());
        };

        if head.xmin != txn.id {
            match self.txns.state(head.xmin)? {
                TxnState::Active => return Err(TransactionError::WriteConflict { key }),
                TxnState::Committed => {
                    if !self.committed_before(head.xmin, &txn.snapshot)? {
                        return Err(TransactionError::WriteConflict { key });
                    }
                }
                // Aborted versions are purged as the abort runs; a stale
                // one is harmless because it is invisible to everyone.
                TxnState::Aborted => {}
            }
        }
        if head.xmax != 0 && head.xmax != txn.id {
            match self.txns.state(head.xmax)? {
                TxnState::Active => return Err(TransactionError::WriteConflict { key }),
                TxnState::Committed => {
                    if !self.committed_before(head.xmax, &txn.snapshot)? {
                        return Err(TransactionError::WriteConflict { key });
                    }
                }
                TxnState::Aborted => {}
            }
        }
        Ok(())
    }

    fn newest_visible(
        &self,
        chain: Option<&Vec<MemVersion>>,
        txn: &Transaction,
    ) -> Result<Option<MemVersion>, TransactionError> {
        let Some(chain) = chain else {
            return Ok(None);
        };
        for version in chain.iter().rev() {
            if self.visible(version, txn)? {
                return Ok(Some(*version));
            }
        }
        Ok(None)
    }

    fn ensure_active(&self, txn: &Transaction) -> Result<(), TransactionError> {
        if self.txns.state(txn.id)? == TxnState::Active {
            Ok(())
        } else {
            Err(TransactionError::TransactionNotActive { id: txn.id })
        }
    }

    fn lock_core(&self) -> Result<std::sync::MutexGuard<'_, DurableCore>, TransactionError> {
        self.core.lock().map_err(|_| TransactionError::LockPoisoned)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};

    struct TestDb {
        data: PathBuf,
        wal: PathBuf,
    }

    impl TestDb {
        fn new(tag: &str) -> Self {
            static COUNTER: AtomicU32 = AtomicU32::new(0);
            let id = COUNTER.fetch_add(1, Ordering::Relaxed);
            let base = std::env::temp_dir().join(format!(
                "fluxdb_mvcc_{}_{}_{}",
                std::process::id(),
                id,
                tag
            ));
            let data = base.with_extension("db");
            let wal = base.with_extension("wal");
            let _ = std::fs::remove_file(&data);
            let _ = std::fs::remove_file(&wal);
            TestDb { data, wal }
        }

        fn open(&self) -> Database {
            Database::open(&self.data, &self.wal).unwrap()
        }
    }

    impl Drop for TestDb {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.data);
            let _ = std::fs::remove_file(&self.wal);
        }
    }

    #[test]
    fn committed_writes_are_visible_to_later_transactions() {
        let env = TestDb::new("basic");
        let db = env.open();

        let mut t1 = db.begin().unwrap();
        db.insert(&mut t1, 1, 100).unwrap();
        db.commit(t1).unwrap();

        let t2 = db.begin().unwrap();
        assert_eq!(db.get(&t2, 1).unwrap(), Some(100));
        db.abort(t2).unwrap();
    }

    #[test]
    fn uncommitted_writes_are_invisible_no_dirty_reads() {
        let env = TestDb::new("dirty");
        let db = env.open();

        let mut writer = db.begin().unwrap();
        db.insert(&mut writer, 1, 100).unwrap();

        let reader = db.begin().unwrap();
        assert_eq!(db.get(&reader, 1).unwrap(), None, "dirty read");

        db.commit(writer).unwrap();
        // Still invisible: the reader's snapshot predates the commit.
        assert_eq!(db.get(&reader, 1).unwrap(), None, "snapshot must not move");
        db.abort(reader).unwrap();

        let later = db.begin().unwrap();
        assert_eq!(db.get(&later, 1).unwrap(), Some(100));
        db.abort(later).unwrap();
    }

    #[test]
    fn transactions_read_their_own_writes() {
        let env = TestDb::new("own");
        let db = env.open();

        let mut txn = db.begin().unwrap();
        db.insert(&mut txn, 1, 100).unwrap();
        assert_eq!(db.get(&txn, 1).unwrap(), Some(100));

        db.update(&mut txn, 1, 200).unwrap();
        assert_eq!(db.get(&txn, 1).unwrap(), Some(200));

        db.delete(&mut txn, 1).unwrap();
        assert_eq!(db.get(&txn, 1).unwrap(), None);

        // Insert after own delete revives the key.
        db.insert(&mut txn, 1, 300).unwrap();
        assert_eq!(db.get(&txn, 1).unwrap(), Some(300));
        db.commit(txn).unwrap();
    }

    #[test]
    fn duplicate_insert_is_rejected() {
        let env = TestDb::new("dup");
        let db = env.open();

        let mut t1 = db.begin().unwrap();
        db.insert(&mut t1, 1, 100).unwrap();
        assert!(matches!(
            db.insert(&mut t1, 1, 200),
            Err(TransactionError::DuplicateKey { key: 1 })
        ));
        db.commit(t1).unwrap();

        let mut t2 = db.begin().unwrap();
        assert!(matches!(
            db.insert(&mut t2, 1, 200),
            Err(TransactionError::DuplicateKey { key: 1 })
        ));
        db.abort(t2).unwrap();
    }

    #[test]
    fn concurrent_writers_conflict_first_updater_wins() {
        let env = TestDb::new("conflict");
        let db = env.open();

        let mut setup = db.begin().unwrap();
        db.insert(&mut setup, 1, 100).unwrap();
        db.commit(setup).unwrap();

        let mut t1 = db.begin().unwrap();
        let mut t2 = db.begin().unwrap();

        db.update(&mut t1, 1, 111).unwrap();
        // T2 sees T1's pending write on the same key: conflict.
        assert!(matches!(
            db.update(&mut t2, 1, 222),
            Err(TransactionError::WriteConflict { key: 1 })
        ));
        db.abort(t2).unwrap();
        db.commit(t1).unwrap();

        // A snapshot taken before T1 committed also cannot update: it
        // would silently overwrite T1's change (lost update).
        let t3_snapshot_before = {
            let mut pre = db.begin().unwrap();
            // pre began after t1 committed, so this succeeds
            db.update(&mut pre, 1, 333).unwrap();
            db.abort(pre).unwrap();
        };
        let _ = t3_snapshot_before;
        let final_txn = db.begin().unwrap();
        assert_eq!(db.get(&final_txn, 1).unwrap(), Some(111));
        db.abort(final_txn).unwrap();
    }

    #[test]
    fn conflict_after_concurrent_commit_prevents_lost_updates() {
        let env = TestDb::new("lost_update");
        let db = env.open();

        let mut setup = db.begin().unwrap();
        db.insert(&mut setup, 1, 100).unwrap();
        db.commit(setup).unwrap();

        let mut old_snapshot = db.begin().unwrap();
        let mut concurrent = db.begin().unwrap();
        db.update(&mut concurrent, 1, 200).unwrap();
        db.commit(concurrent).unwrap();

        // old_snapshot cannot see value 200, so letting it update would
        // erase that commit.
        assert!(matches!(
            db.update(&mut old_snapshot, 1, 300),
            Err(TransactionError::WriteConflict { key: 1 })
        ));
        db.abort(old_snapshot).unwrap();
    }

    #[test]
    fn deleted_rows_stay_visible_to_older_snapshots() {
        let env = TestDb::new("del_vis");
        let db = env.open();

        let mut setup = db.begin().unwrap();
        db.insert(&mut setup, 1, 100).unwrap();
        db.commit(setup).unwrap();

        let old_reader = db.begin().unwrap();

        let mut deleter = db.begin().unwrap();
        db.delete(&mut deleter, 1).unwrap();
        db.commit(deleter).unwrap();

        assert_eq!(
            db.get(&old_reader, 1).unwrap(),
            Some(100),
            "old snapshot must still see the deleted row"
        );
        db.abort(old_reader).unwrap();

        let new_reader = db.begin().unwrap();
        assert_eq!(db.get(&new_reader, 1).unwrap(), None);
        db.abort(new_reader).unwrap();
    }

    #[test]
    fn abort_leaves_no_trace() {
        let env = TestDb::new("abort");
        let db = env.open();

        let mut setup = db.begin().unwrap();
        db.insert(&mut setup, 1, 100).unwrap();
        db.commit(setup).unwrap();

        let mut doomed = db.begin().unwrap();
        db.update(&mut doomed, 1, 999).unwrap();
        db.insert(&mut doomed, 2, 200).unwrap();
        db.delete(&mut doomed, 1).unwrap();
        db.abort(doomed).unwrap();

        let reader = db.begin().unwrap();
        assert_eq!(db.get(&reader, 1).unwrap(), Some(100), "update+delete undone");
        assert_eq!(db.get(&reader, 2).unwrap(), None, "insert undone");
        db.abort(reader).unwrap();

        // The key is writable again (no phantom conflicts from the abort).
        let mut retry = db.begin().unwrap();
        db.update(&mut retry, 1, 101).unwrap();
        db.commit(retry).unwrap();
        db.check_consistency().unwrap();
    }

    #[test]
    fn committed_state_survives_reopen_uncommitted_does_not() {
        let env = TestDb::new("durability");
        {
            let db = env.open();
            let mut committed = db.begin().unwrap();
            db.insert(&mut committed, 1, 100).unwrap();
            db.insert(&mut committed, 2, 200).unwrap();
            db.commit(committed).unwrap();

            let mut updated = db.begin().unwrap();
            db.update(&mut updated, 2, 201).unwrap();
            db.commit(updated).unwrap();

            let mut in_flight = db.begin().unwrap();
            db.insert(&mut in_flight, 3, 300).unwrap();
            db.update(&mut in_flight, 1, 999).unwrap();
            // Crash: in_flight never commits, the Database is dropped.
        }

        let db = env.open();
        let reader = db.begin().unwrap();
        assert_eq!(db.get(&reader, 1).unwrap(), Some(100), "uncommitted update gone");
        assert_eq!(db.get(&reader, 2).unwrap(), Some(201), "committed update kept");
        assert_eq!(db.get(&reader, 3).unwrap(), None, "uncommitted insert gone");
        db.abort(reader).unwrap();

        // The key touched by the dead transaction is writable again.
        let mut retry = db.begin().unwrap();
        db.update(&mut retry, 1, 101).unwrap();
        db.commit(retry).unwrap();
        db.check_consistency().unwrap();
    }

    #[test]
    fn update_and_delete_missing_keys_fail() {
        let env = TestDb::new("missing");
        let db = env.open();
        let mut txn = db.begin().unwrap();
        assert!(matches!(
            db.update(&mut txn, 42, 1),
            Err(TransactionError::KeyNotFound { key: 42 })
        ));
        assert!(matches!(
            db.delete(&mut txn, 42),
            Err(TransactionError::KeyNotFound { key: 42 })
        ));
        db.abort(txn).unwrap();
    }

    #[test]
    fn insert_after_committed_delete_succeeds() {
        let env = TestDb::new("reinsert");
        let db = env.open();

        let mut t1 = db.begin().unwrap();
        db.insert(&mut t1, 1, 100).unwrap();
        db.commit(t1).unwrap();

        let mut t2 = db.begin().unwrap();
        db.delete(&mut t2, 1).unwrap();
        db.commit(t2).unwrap();

        let mut t3 = db.begin().unwrap();
        db.insert(&mut t3, 1, 500).unwrap();
        db.commit(t3).unwrap();

        let reader = db.begin().unwrap();
        assert_eq!(db.get(&reader, 1).unwrap(), Some(500));
        db.abort(reader).unwrap();
        db.check_consistency().unwrap();
    }
}
