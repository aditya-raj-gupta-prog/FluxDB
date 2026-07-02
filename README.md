# FluxDB

**A transactional storage engine built from scratch in Rust — fixed-size page storage, a checksummed write-ahead log, a self-balancing B+Tree index, and MVCC snapshot isolation, with zero runtime dependencies.**

FluxDB is a from-first-principles implementation of the four foundational layers of a modern database engine. Every byte written to disk flows through a layout defined in this repository: there is no serialization framework, no checksum crate, and no async runtime — only the Rust standard library. The result is a compact, heavily tested codebase in which the mechanics of durability, crash recovery, index balancing, and transaction isolation can be read top to bottom.

```
┌─────────────────────────────────────────────────────────────┐
│  concurrency   MVCC engine · snapshot isolation · ACID      │
│                transactions · version records (xmin/xmax)   │
├──────────────────────────────┬──────────────────────────────┤
│  index                       │  wal                         │
│  B+Tree over raw pages       │  append-only redo log        │
│  splits · merges · borrows   │  CRC-32 frames · recovery    │
├──────────────────────────────┴──────────────────────────────┤
│  storage       DiskManager · fixed 4096-byte pages ·        │
│                fsync-on-write · bounds-checked page I/O     │
└─────────────────────────────────────────────────────────────┘
```

---

## Architecture

### 1. Page storage (`src/storage`)

The foundation is `DiskManager`, which manages a single binary file divided into fixed **4096-byte pages** addressed by a dense `u32` page id. Page *n* lives at byte offset `n × 4096` — nothing more, nothing less.

- `read_page(page_id) -> Result<[u8; 4096], StorageError>` bounds-checks every access; reading past the end of the file is a typed error, never undefined behavior.
- `write_page(page_id, &[u8; 4096])` may overwrite an existing page or append exactly one page past the end. Writes that would leave a hole are rejected, so the file can never become sparse.
- Every write is followed by `fdatasync`, and files whose length is not a multiple of the page size are refused at open — a cheap, early corruption guard.

A small `PageStore` trait abstracts these three operations so that higher layers can run over either a raw `DiskManager` or a logging interceptor (see below) without knowing the difference.

### 2. Write-ahead log (`src/wal`)

`WalManager` provides the durability contract: **no page is modified before the change is on stable storage in the log.** The log is a sequence of self-validating frames:

```
[body_len: u32][ body ][crc32(body): u32]
body = [lsn: u64][txn_id: u64][op: u8][page_id: u32]
       [before_len: u32][after_len: u32][before bytes][after bytes]
```

- Each record carries a monotonically increasing **LSN**, the acting **transaction id**, an **operation type** (`Insert`, `Update`, `Delete`, plus the `Commit`/`Abort` lifecycle markers), the target **page id**, and the **before/after images** of the change.
- `append_record()` is atomic in the crash-recovery sense: the frame is written in a single syscall and fsynced before the call returns. A frame that was only partially on disk when the process died fails its **CRC-32 (IEEE)** checksum and is discarded — the next open truncates the torn tail and the log resumes exactly where the last durable record ended.
- `recover()` performs redo-only replay: every durable record's after-image is reapplied in LSN order, reconstructing changes that were logged but never reached the data file. Replay is idempotent, so recovering twice is a no-op.

The bridge to the layers above is `LoggedPageStore`: a `PageStore` implementation that captures the before/after image of every page write, appends it to the WAL under the current transaction's id, and only then touches the data file. Any structure built on it — the B+Tree, the version heap — is write-ahead logged automatically.

### 3. B+Tree index (`src/index`)

`BPlusTree` maps `u64` keys to `u64` value pointers, with every node occupying exactly one page:

- **Leaf nodes** hold the sorted key/value payloads — up to 255 entries per page — and are chained left-to-right, so the full key space can be scanned in order without descending the tree.
- **Internal nodes** hold separator keys and child page pointers — up to 340 keys (341 children) per page.
- **Splits:** an overflowing leaf splits in half, copying the right half's first key up as the separator; an overflowing internal node moves its middle key up. Splits propagate recursively, and a root split grows the tree by one level.
- **Borrowing and merging:** after a delete, an underflowing node first borrows an entry from an adjacent sibling with spare capacity (rotating the separator through the parent for internal nodes); when both neighbors sit at minimum occupancy it merges with one, and a root left with zero keys collapses the tree by one level. The occupancy arithmetic guarantees a merge can never overflow a page.

Page 0 of the index file is a meta page holding a magic number, the root pointer, and the node-capacity limits. The limits are configurable and persisted, which lets the test suite force deep multi-level trees with a fan-out of 4 while production uses the full physical capacity. All node serialization is confined to a single module; the tree algorithms never touch raw bytes.

### 4. MVCC and transactions (`src/concurrency`)

The top layer provides ACID transactions under **snapshot isolation**:

- **Version records.** Every row is stored as a 32-byte `VersionRecord` — key, value, and the two MVCC metadata fields: `xmin` (the transaction that created the version) and `xmax` (the transaction that deleted or superseded it; 0 while live). Versions live in heap pages that share the data file with the index, so one WAL covers every structural modification in the engine.
- **Timestamps.** `TransactionManager` assigns monotonically increasing transaction ids from an atomic counter and tracks each transaction as active, committed, or aborted. Ids are assigned under the state-table lock, linearizing id order with snapshot content — an id below yours that is absent from your snapshot's active set is *guaranteed* to have finished before you began.
- **Reads never block writes.** Readers resolve visibility against copy-on-write, in-memory version chains: they clone an `Arc` under a lock held for nanoseconds and then walk immutable data with no lock at all — never across I/O. Writers serialize on a separate mutex the read path never acquires.
- **Conflict handling.** Write-write conflicts follow first-updater-wins: a transaction that tries to write a key whose newest version was touched by a concurrent transaction — still pending, or committed after the writer's snapshot — receives a `WriteConflict` and aborts, preventing lost updates.
- **Recovery.** Commit is a fsynced WAL marker. On reopen, the log is redo-replayed to reconstruct the exact crash-moment pages, then only versions whose `xmin` belongs to a committed transaction are loaded. Uncommitted work becomes unreachable without any undo pass.

## Quick start

```rust
use fluxdb::concurrency::Database;

let db = Database::open("flux.db", "flux.wal")?;

// Writer: changes are invisible until commit.
let mut txn = db.begin()?;
db.insert(&mut txn, 42, 4096)?;
db.update(&mut txn, 42, 8192)?;
db.commit(txn)?;

// Reader: a begin-time snapshot, stable for the transaction's lifetime.
let reader = db.begin()?;
assert_eq!(db.get(&reader, 42)?, Some(8192));
db.abort(reader)?; // read-only transactions simply abort
```

Each layer is also usable on its own — `storage::DiskManager`, `wal::WalManager`, and `index::BPlusTree` are public APIs with the same error-handling discipline as the full engine.

## Building and testing

FluxDB requires only a stable Rust toolchain (edition 2024).

```sh
# Type-check the entire workspace
cargo check

# Run the full test suite
cargo test
```

The suite currently contains **81 tests** across three tiers:

| Tier | Location | Coverage |
| --- | --- | --- |
| Unit | `src/**` (in-module) | Page I/O bounds, WAL frame round-trips and checksum rejection, B+Tree splits/borrows/merges under random workloads, version-heap layout, snapshot visibility rules |
| Crash recovery | `tests/crash_recovery.rs` | Simulated process crashes: unflushed data files, torn log tails, mid-file corruption, replay idempotence |
| Concurrency | `tests/mvcc_concurrency.rs` | Multi-threaded fuzzing: unique id assignment under contention, frozen snapshots racing committers, bank-transfer sum invariants, random-op fuzzing with crash-recovery equivalence checks |

Every test creates its own uniquely named files in the system temp directory and removes them on completion; the suite is safe to run in parallel (the default) and leaves no artifacts behind.

To exercise the thread-race tests repeatedly:

```sh
cargo test --test mvcc_concurrency
```

## Design principles

- **Zero dependencies.** Checksums, binary layouts, PRNGs for tests — everything is implemented against `std` alone, so every mechanism in the engine is inspectable in this repository.
- **Typed, recoverable errors.** Each layer exposes its own error enum (`StorageError`, `WalError`, `IndexError`, `TransactionError`) with full `Error`/`Display` implementations. There is no `unwrap()` or `expect()` in production code paths, and no `unsafe` anywhere.
- **Byte layouts are quarantined.** On-disk formats live in dedicated modules (`index/node.rs`, `wal/record.rs`, `concurrency/version.rs`); algorithmic code manipulates typed values only.
- **Lifecycle safety through ownership.** Transaction handles are consumed by `commit`/`abort`, making use-after-finish a compile-time error rather than a runtime check.

## Current limitations

FluxDB is an engine core, not a full DBMS. Known boundaries, each documented at the relevant module:

- Keys and values are fixed-width `u64`; variable-length tuples belong to a record layer above the engine.
- Space reclamation is deferred: merged-away B+Tree pages are orphaned rather than recycled, dead row versions await a vacuum pass, and the WAL grows until a checkpointing mechanism truncates it.
- Isolation is snapshot isolation (as in PostgreSQL before SSI): write skew between disjoint write sets is not detected.
- There is no SQL layer, network protocol, or query planner — the interface is the typed Rust API shown above.

## Repository layout

```
src/
├── storage/        Module 1 — DiskManager, PAGE_SIZE, PageStore trait
├── wal/            Module 2 — WalManager, log frames, LoggedPageStore
├── index/          Module 3 — BPlusTree, node serialization
└── concurrency/    Module 4 — Database, TransactionManager, version heap
tests/
├── crash_recovery.rs      WAL durability under simulated crashes
└── mvcc_concurrency.rs    Multi-threaded isolation and recovery fuzzing
```
