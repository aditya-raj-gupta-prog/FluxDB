use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use super::error::TransactionError;

/// One row version held in memory.
#[derive(Debug, Clone, Copy)]
pub(crate) struct MemVersion {
    pub value: u64,
    pub xmin: u64,
    pub xmax: u64,
    /// Where this version lives in the on-disk heap.
    pub rid: u64,
}

/// In-memory version chains with copy-on-write updates.
///
/// This is the read path of the engine, and the reason concurrent reads
/// never block writes: each key maps to an immutable `Arc<Vec<...>>`
/// chain (oldest first). Readers hold the map's read lock only long
/// enough to clone the `Arc`, then walk the chain with no lock at all —
/// never across I/O or visibility checks. Writers replace a chain by
/// cloning it, mutating the clone, and swapping the `Arc`, so they hold
/// the write lock only for a small memcpy.
#[derive(Debug, Default)]
pub(crate) struct VersionStore {
    chains: RwLock<HashMap<u64, Arc<Vec<MemVersion>>>>,
}

impl VersionStore {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Snapshot of a key's version chain; `None` if the key has none.
    pub(crate) fn chain(&self, key: u64) -> Result<Option<Arc<Vec<MemVersion>>>, TransactionError> {
        let chains = self
            .chains
            .read()
            .map_err(|_| TransactionError::LockPoisoned)?;
        Ok(chains.get(&key).cloned())
    }

    /// Appends a new version to the end (newest side) of a key's chain.
    pub(crate) fn append(&self, key: u64, version: MemVersion) -> Result<(), TransactionError> {
        self.mutate(key, |chain| chain.push(version))
    }

    /// Stamps `xmax` on the version at `rid` in a key's chain.
    pub(crate) fn set_xmax(&self, key: u64, rid: u64, xmax: u64) -> Result<(), TransactionError> {
        let mut found = false;
        self.mutate(key, |chain| {
            for version in chain.iter_mut() {
                if version.rid == rid {
                    version.xmax = xmax;
                    found = true;
                    return;
                }
            }
        })?;
        if found {
            Ok(())
        } else {
            Err(TransactionError::Corrupt {
                reason: "version to stamp xmax on is missing from its chain",
            })
        }
    }

    /// Removes every trace of an aborted transaction from a key's chain:
    /// versions it created disappear, deletions it stamped are unstamped.
    pub(crate) fn purge_txn(&self, key: u64, txn_id: u64) -> Result<(), TransactionError> {
        let mut chains = self
            .chains
            .write()
            .map_err(|_| TransactionError::LockPoisoned)?;
        let Some(existing) = chains.get(&key) else {
            return Ok(());
        };
        let mut next: Vec<MemVersion> = existing
            .iter()
            .filter(|v| v.xmin != txn_id)
            .copied()
            .collect();
        for version in next.iter_mut() {
            if version.xmax == txn_id {
                version.xmax = 0;
            }
        }
        if next.is_empty() {
            chains.remove(&key);
        } else {
            chains.insert(key, Arc::new(next));
        }
        Ok(())
    }

    /// Every key that currently has a chain.
    pub(crate) fn keys(&self) -> Result<Vec<u64>, TransactionError> {
        let chains = self
            .chains
            .read()
            .map_err(|_| TransactionError::LockPoisoned)?;
        Ok(chains.keys().copied().collect())
    }

    fn mutate(
        &self,
        key: u64,
        mutation: impl FnOnce(&mut Vec<MemVersion>),
    ) -> Result<(), TransactionError> {
        let mut chains = self
            .chains
            .write()
            .map_err(|_| TransactionError::LockPoisoned)?;
        let mut next: Vec<MemVersion> = chains
            .get(&key)
            .map(|chain| chain.as_ref().clone())
            .unwrap_or_default();
        mutation(&mut next);
        chains.insert(key, Arc::new(next));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(rid: u64, xmin: u64) -> MemVersion {
        MemVersion {
            value: rid * 100,
            xmin,
            xmax: 0,
            rid,
        }
    }

    #[test]
    fn append_and_read_chain() {
        let store = VersionStore::new();
        assert!(store.chain(1).unwrap().is_none());

        store.append(1, v(10, 2)).unwrap();
        store.append(1, v(11, 3)).unwrap();

        let chain = store.chain(1).unwrap().unwrap();
        assert_eq!(chain.len(), 2);
        assert_eq!(chain[0].rid, 10);
        assert_eq!(chain[1].rid, 11, "newest version is last");
    }

    #[test]
    fn old_chain_snapshots_survive_later_writes() {
        let store = VersionStore::new();
        store.append(1, v(10, 2)).unwrap();

        let before = store.chain(1).unwrap().unwrap();
        store.append(1, v(11, 3)).unwrap();
        store.set_xmax(1, 10, 3).unwrap();

        // The Arc a reader grabbed earlier is immutable: copy-on-write
        // writes never mutate what concurrent readers are walking.
        assert_eq!(before.len(), 1);
        assert_eq!(before[0].xmax, 0);

        let after = store.chain(1).unwrap().unwrap();
        assert_eq!(after.len(), 2);
        assert_eq!(after[0].xmax, 3);
    }

    #[test]
    fn set_xmax_on_missing_version_is_corrupt() {
        let store = VersionStore::new();
        store.append(1, v(10, 2)).unwrap();
        assert!(matches!(
            store.set_xmax(1, 999, 3),
            Err(TransactionError::Corrupt { .. })
        ));
    }

    #[test]
    fn purge_removes_created_versions_and_unstamps_deletes() {
        let store = VersionStore::new();
        store.append(1, v(10, 2)).unwrap();
        store.append(1, v(11, 5)).unwrap(); // created by txn 5
        store.set_xmax(1, 10, 5).unwrap(); // deleted by txn 5

        store.purge_txn(1, 5).unwrap();

        let chain = store.chain(1).unwrap().unwrap();
        assert_eq!(chain.len(), 1);
        assert_eq!(chain[0].rid, 10);
        assert_eq!(chain[0].xmax, 0, "aborted delete must be unstamped");
    }

    #[test]
    fn purge_drops_empty_chains() {
        let store = VersionStore::new();
        store.append(1, v(10, 5)).unwrap();
        store.purge_txn(1, 5).unwrap();
        assert!(store.chain(1).unwrap().is_none());
        assert!(store.keys().unwrap().is_empty());
    }
}
