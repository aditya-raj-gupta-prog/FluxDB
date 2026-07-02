//! Parallel execution tests for Module 4: MVCC under real thread races.
//!
//! Threads share one `Database` through an `Arc` and race begins,
//! snapshot reads, conflicting writes, commits, and aborts against each
//! other. Invariants checked: transaction ids stay unique, snapshots
//! stay frozen while writers commit around them, money is conserved
//! across concurrent transfers, conflicts abort cleanly, and the
//! committed state survives a reopen.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;

use fluxdb::concurrency::{Database, TransactionError};

struct TestDb {
    data: PathBuf,
    wal: PathBuf,
}

impl TestDb {
    fn new(tag: &str) -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let base = std::env::temp_dir().join(format!(
            "fluxdb_fuzz_{}_{}_{}",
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

/// Tiny deterministic PRNG (splitmix64) so the fuzz runs reproduce.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// An error a correctly-behaving concurrent transaction may hit; the
/// reaction is to abort and move on. Anything else is a bug.
fn is_expected_race(err: &TransactionError) -> bool {
    matches!(
        err,
        TransactionError::WriteConflict { .. }
            | TransactionError::DuplicateKey { .. }
            | TransactionError::KeyNotFound { .. }
    )
}

#[test]
fn transaction_ids_are_unique_across_threads() {
    let env = TestDb::new("ids");
    let db = Arc::new(env.open());
    const THREADS: usize = 8;
    const BEGINS: usize = 150;

    let handles: Vec<_> = (0..THREADS)
        .map(|_| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                let mut ids = Vec::with_capacity(BEGINS);
                for _ in 0..BEGINS {
                    let txn = db.begin().unwrap();
                    ids.push(txn.id());
                    db.abort(txn).unwrap();
                }
                ids
            })
        })
        .collect();

    let mut all_ids = Vec::new();
    for handle in handles {
        all_ids.extend(handle.join().unwrap());
    }

    let unique: HashSet<u64> = all_ids.iter().copied().collect();
    assert_eq!(
        unique.len(),
        THREADS * BEGINS,
        "monotonic id assignment must never hand out duplicates"
    );
}

#[test]
fn snapshots_stay_frozen_while_writers_commit() {
    let env = TestDb::new("frozen");
    let db = Arc::new(env.open());

    let mut setup = db.begin().unwrap();
    db.insert(&mut setup, 1, 0).unwrap();
    db.commit(setup).unwrap();

    // A long-lived reader opens its snapshot before any writer runs.
    let reader = db.begin().unwrap();
    assert_eq!(db.get(&reader, 1).unwrap(), Some(0));

    const WRITES: u64 = 20;
    let writer = {
        let db = Arc::clone(&db);
        thread::spawn(move || {
            for i in 1..=WRITES {
                let mut txn = db.begin().unwrap();
                db.update(&mut txn, 1, i).unwrap();
                db.commit(txn).unwrap();
            }
        })
    };

    // The reader keeps reading while the writer commits around it; the
    // writer finishing proves the held snapshot never blocked it.
    let mut observed = HashSet::new();
    while !writer.is_finished() {
        observed.insert(db.get(&reader, 1).unwrap());
    }
    writer.join().unwrap();
    observed.insert(db.get(&reader, 1).unwrap());

    assert_eq!(
        observed,
        HashSet::from([Some(0)]),
        "a snapshot must see one frozen value across its whole life"
    );
    db.abort(reader).unwrap();

    let fresh = db.begin().unwrap();
    assert_eq!(db.get(&fresh, 1).unwrap(), Some(WRITES));
    db.abort(fresh).unwrap();
}

#[test]
fn concurrent_transfers_conserve_the_total() {
    let env = TestDb::new("bank");
    let db = Arc::new(env.open());
    const ACCOUNTS: u64 = 8;
    const INITIAL: u64 = 100;
    const TOTAL: u64 = ACCOUNTS * INITIAL;
    const TRANSFER_THREADS: u64 = 4;
    const ATTEMPTS: u64 = 25;

    let mut setup = db.begin().unwrap();
    for account in 0..ACCOUNTS {
        db.insert(&mut setup, account, INITIAL).unwrap();
    }
    db.commit(setup).unwrap();

    let committed_transfers = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();

    for seed in 0..TRANSFER_THREADS {
        let db = Arc::clone(&db);
        let committed = Arc::clone(&committed_transfers);
        handles.push(thread::spawn(move || {
            let mut rng = Rng(seed + 1);
            for _ in 0..ATTEMPTS {
                let from = rng.below(ACCOUNTS);
                let to = (from + 1 + rng.below(ACCOUNTS - 1)) % ACCOUNTS;
                let amount = 1 + rng.below(5);

                let mut txn = db.begin().unwrap();
                let outcome = (|| -> Result<bool, TransactionError> {
                    let Some(balance_from) = db.get(&txn, from)? else {
                        return Ok(false);
                    };
                    let Some(balance_to) = db.get(&txn, to)? else {
                        return Ok(false);
                    };
                    if balance_from < amount {
                        return Ok(false);
                    }
                    db.update(&mut txn, from, balance_from - amount)?;
                    db.update(&mut txn, to, balance_to + amount)?;
                    Ok(true)
                })();

                match outcome {
                    Ok(true) => {
                        db.commit(txn).unwrap();
                        committed.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(false) => db.abort(txn).unwrap(),
                    Err(err) if is_expected_race(&err) => db.abort(txn).unwrap(),
                    Err(err) => panic!("unexpected engine error: {err}"),
                }
            }
        }));
    }

    // Auditor threads race the transfers: under snapshot isolation every
    // sum must land exactly on the invariant, never a torn intermediate.
    for _ in 0..2 {
        let db = Arc::clone(&db);
        handles.push(thread::spawn(move || {
            for _ in 0..40 {
                let txn = db.begin().unwrap();
                let mut sum = 0u64;
                for account in 0..ACCOUNTS {
                    sum += db.get(&txn, account).unwrap().unwrap();
                }
                assert_eq!(sum, TOTAL, "snapshot read tore a transfer in half");
                db.abort(txn).unwrap();
            }
        }));
    }

    for handle in handles {
        handle.join().unwrap();
    }

    assert!(
        committed_transfers.load(Ordering::Relaxed) > 0,
        "some transfers must survive the conflict rate"
    );

    let audit = db.begin().unwrap();
    let sum: u64 = (0..ACCOUNTS)
        .map(|a| db.get(&audit, a).unwrap().unwrap())
        .sum();
    assert_eq!(sum, TOTAL);
    db.abort(audit).unwrap();
    db.check_consistency().unwrap();
}

#[test]
fn fuzz_random_ops_stay_consistent_and_survive_reopen() {
    let env = TestDb::new("fuzz");
    const THREADS: u64 = 6;
    const OPS: u64 = 40;
    const KEY_SPACE: u64 = 16;

    {
        let db = Arc::new(env.open());
        let handles: Vec<_> = (0..THREADS)
            .map(|seed| {
                let db = Arc::clone(&db);
                thread::spawn(move || {
                    let mut rng = Rng(0xC0FFEE + seed);
                    for _ in 0..OPS {
                        let key = rng.below(KEY_SPACE);
                        let value = rng.next() >> 8;
                        let mut txn = db.begin().unwrap();

                        let result = match rng.below(10) {
                            0..=3 => db.insert(&mut txn, key, value),
                            4..=6 => db.update(&mut txn, key, value),
                            7..=8 => db.delete(&mut txn, key),
                            _ => db.get(&txn, key).map(|_| ()),
                        };

                        match result {
                            Ok(()) => {
                                // Randomly abort some successful txns too.
                                if rng.below(5) == 0 {
                                    db.abort(txn).unwrap();
                                } else {
                                    db.commit(txn).unwrap();
                                }
                            }
                            Err(err) if is_expected_race(&err) => db.abort(txn).unwrap(),
                            Err(err) => panic!("unexpected engine error: {err}"),
                        }
                    }
                })
            })
            .collect();

        for handle in handles {
            handle.join().unwrap();
        }

        db.check_consistency().unwrap();

        // Snapshot the final committed state, then "crash".
        let audit = db.begin().unwrap();
        let final_state: Vec<Option<u64>> = (0..KEY_SPACE)
            .map(|k| db.get(&audit, k).unwrap())
            .collect();
        db.abort(audit).unwrap();
        drop(db);

        // Recovery must reproduce exactly the committed state.
        let db = env.open();
        let audit = db.begin().unwrap();
        for key in 0..KEY_SPACE {
            assert_eq!(
                db.get(&audit, key).unwrap(),
                final_state[key as usize],
                "key {key} diverged across crash recovery"
            );
        }
        db.abort(audit).unwrap();
        db.check_consistency().unwrap();
    }
}

#[test]
fn crash_with_in_flight_transactions_recovers_committed_only() {
    let env = TestDb::new("crash");
    {
        let db = Arc::new(env.open());

        // Committed work from several threads.
        let handles: Vec<_> = (0..4u64)
            .map(|t| {
                let db = Arc::clone(&db);
                thread::spawn(move || {
                    for i in 0..5u64 {
                        let key = t * 10 + i;
                        let mut txn = db.begin().unwrap();
                        db.insert(&mut txn, key, key * 1000).unwrap();
                        db.commit(txn).unwrap();
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }

        // Leave transactions mid-flight, holding logged-but-uncommitted
        // writes, and crash by dropping everything.
        let mut in_flight_a = db.begin().unwrap();
        db.insert(&mut in_flight_a, 500, 1).unwrap();
        db.update(&mut in_flight_a, 0, 999_999).unwrap();
        let mut in_flight_b = db.begin().unwrap();
        db.delete(&mut in_flight_b, 11).unwrap();
        // in_flight_a and in_flight_b are dropped without commit.
    }

    let db = env.open();
    let reader = db.begin().unwrap();
    for t in 0..4u64 {
        for i in 0..5u64 {
            let key = t * 10 + i;
            assert_eq!(
                db.get(&reader, key).unwrap(),
                Some(key * 1000),
                "committed key {key} must survive the crash"
            );
        }
    }
    assert_eq!(db.get(&reader, 500).unwrap(), None, "uncommitted insert leaked");
    db.abort(reader).unwrap();
    db.check_consistency().unwrap();

    // Keys touched by the dead transactions are writable again.
    let mut retry = db.begin().unwrap();
    db.update(&mut retry, 0, 42).unwrap();
    db.update(&mut retry, 11, 43).unwrap();
    db.commit(retry).unwrap();
}
