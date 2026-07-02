use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;

use super::error::TransactionError;

/// Lifecycle state of a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnState {
    Active,
    Committed,
    Aborted,
}

/// A transaction's fixed view of the world, captured at `begin`.
///
/// A version is visible when its creator committed strictly before this
/// snapshot: creator id below `read_ts` and not in `active` at the time
/// the snapshot was taken.
#[derive(Debug, Clone)]
pub struct Snapshot {
    /// The owning transaction's id doubles as its read timestamp.
    pub read_ts: u64,
    /// Transactions that were still active when this snapshot was taken.
    pub active: HashSet<u64>,
}

/// Assigns monotonically increasing transaction ids and tracks every
/// transaction's state.
///
/// Ids come from an atomic counter, but `begin` assigns them while
/// holding the state-table write lock so that id order and snapshot
/// content are linearized: a transaction that is not in your snapshot's
/// active set and has a smaller id is guaranteed to have finished before
/// you began.
///
/// Transaction id 0 is reserved for bootstrap page writes (index and
/// heap initialization) and is never assigned to a real transaction.
#[derive(Debug)]
pub struct TransactionManager {
    next_id: AtomicU64,
    states: RwLock<HashMap<u64, TxnState>>,
}

impl TransactionManager {
    /// Fresh manager for an empty database; ids start at 1.
    pub fn new() -> Self {
        Self::bootstrap(1, HashSet::new(), HashSet::new())
    }

    /// Manager restored from the WAL's transaction outcomes.
    pub fn bootstrap(next_id: u64, committed: HashSet<u64>, aborted: HashSet<u64>) -> Self {
        let mut states = HashMap::new();
        for id in committed {
            states.insert(id, TxnState::Committed);
        }
        for id in aborted {
            states.entry(id).or_insert(TxnState::Aborted);
        }
        TransactionManager {
            next_id: AtomicU64::new(next_id.max(1)),
            states: RwLock::new(states),
        }
    }

    /// Starts a transaction: assigns the next id and captures a snapshot
    /// of the currently active transactions, atomically.
    pub fn begin(&self) -> Result<(u64, Snapshot), TransactionError> {
        let mut states = self
            .states
            .write()
            .map_err(|_| TransactionError::LockPoisoned)?;
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let active: HashSet<u64> = states
            .iter()
            .filter(|(_, state)| **state == TxnState::Active)
            .map(|(id, _)| *id)
            .collect();
        states.insert(id, TxnState::Active);
        Ok((id, Snapshot { read_ts: id, active }))
    }

    /// Current state of a transaction. Ids never registered (e.g. from a
    /// crashed process that logged no commit) count as aborted.
    pub fn state(&self, id: u64) -> Result<TxnState, TransactionError> {
        let states = self
            .states
            .read()
            .map_err(|_| TransactionError::LockPoisoned)?;
        Ok(states.get(&id).copied().unwrap_or(TxnState::Aborted))
    }

    pub fn is_committed(&self, id: u64) -> Result<bool, TransactionError> {
        Ok(self.state(id)? == TxnState::Committed)
    }

    pub fn mark_committed(&self, id: u64) -> Result<(), TransactionError> {
        self.set_state(id, TxnState::Committed)
    }

    pub fn mark_aborted(&self, id: u64) -> Result<(), TransactionError> {
        self.set_state(id, TxnState::Aborted)
    }

    fn set_state(&self, id: u64, state: TxnState) -> Result<(), TransactionError> {
        let mut states = self
            .states
            .write()
            .map_err(|_| TransactionError::LockPoisoned)?;
        states.insert(id, state);
        Ok(())
    }
}

impl Default for TransactionManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_monotonically_increasing() {
        let mgr = TransactionManager::new();
        let (a, _) = mgr.begin().unwrap();
        let (b, _) = mgr.begin().unwrap();
        let (c, _) = mgr.begin().unwrap();
        assert!(a < b && b < c);
        assert_eq!((a, b, c), (1, 2, 3));
    }

    #[test]
    fn snapshot_captures_active_set_excluding_self() {
        let mgr = TransactionManager::new();
        let (a, snap_a) = mgr.begin().unwrap();
        assert!(snap_a.active.is_empty());

        let (b, snap_b) = mgr.begin().unwrap();
        assert!(snap_b.active.contains(&a));
        assert!(!snap_b.active.contains(&b), "snapshot must not list self");

        mgr.mark_committed(a).unwrap();
        let (_, snap_c) = mgr.begin().unwrap();
        assert!(!snap_c.active.contains(&a), "committed txn is not active");
        assert!(snap_c.active.contains(&b));
    }

    #[test]
    fn unknown_ids_count_as_aborted() {
        let mgr = TransactionManager::new();
        assert_eq!(mgr.state(999).unwrap(), TxnState::Aborted);
        assert!(!mgr.is_committed(999).unwrap());
    }

    #[test]
    fn bootstrap_restores_outcomes_and_id_floor() {
        let committed: HashSet<u64> = [3, 5].into_iter().collect();
        let aborted: HashSet<u64> = [4].into_iter().collect();
        let mgr = TransactionManager::bootstrap(6, committed, aborted);

        assert_eq!(mgr.state(3).unwrap(), TxnState::Committed);
        assert_eq!(mgr.state(4).unwrap(), TxnState::Aborted);
        assert_eq!(mgr.state(5).unwrap(), TxnState::Committed);

        let (id, _) = mgr.begin().unwrap();
        assert_eq!(id, 6, "ids must resume above recovered history");
    }
}
