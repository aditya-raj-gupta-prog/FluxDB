use std::path::Path;

use super::error::IndexError;
use super::node::{
    self, InternalNode, LeafNode, Node, INTERNAL_PAGE_CAPACITY, INVALID_PAGE_ID,
    LEAF_PAGE_CAPACITY,
};
use crate::storage::{DiskManager, PageStore, PAGE_SIZE};

const META_PAGE_ID: u32 = 0;

/// A disk-backed B+Tree mapping `u64` keys to `u64` value pointers.
///
/// Page 0 of the index file is a meta page holding the root pointer and
/// the node-capacity limits; every other page is one tree node. Inserts
/// split full nodes (leaf splits copy the right half's first key up,
/// internal splits push the middle key up). Deletes rebalance an
/// underflowing node by borrowing from an adjacent sibling when it has
/// spare entries, and by merging with it otherwise.
///
/// Merged-away pages are currently orphaned rather than recycled; a
/// free-list is future work.
///
/// The tree is generic over [`PageStore`], so it can run directly on a
/// [`DiskManager`] or on a [`LoggedPageStore`](crate::wal::LoggedPageStore)
/// that write-ahead logs every structural modification.
#[derive(Debug)]
pub struct BPlusTree<P: PageStore = DiskManager> {
    store: P,
    root: u32,
    leaf_max: usize,
    internal_max: usize,
}

impl BPlusTree<DiskManager> {
    /// Opens (or creates) an index file using the full physical page capacity.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, IndexError> {
        Self::open_with_limits(path, LEAF_PAGE_CAPACITY, INTERNAL_PAGE_CAPACITY)
    }

    /// Opens (or creates) an index file with explicit per-node capacity limits.
    pub fn open_with_limits(
        path: impl AsRef<Path>,
        leaf_max: usize,
        internal_max: usize,
    ) -> Result<Self, IndexError> {
        Self::open_on_with_limits(DiskManager::open(path)?, leaf_max, internal_max)
    }
}

impl<P: PageStore> BPlusTree<P> {
    /// Opens (or creates) an index on `store` at full page capacity.
    pub fn open_on(store: P) -> Result<Self, IndexError> {
        Self::open_on_with_limits(store, LEAF_PAGE_CAPACITY, INTERNAL_PAGE_CAPACITY)
    }

    /// Opens (or creates) an index on `store` with explicit per-node
    /// capacity limits.
    ///
    /// Small limits force deep trees with few keys, which is how the
    /// tests exercise multi-level splits and merges. The limits are
    /// persisted in the meta page at creation; when opening an existing
    /// index the stored limits win and the arguments are ignored.
    pub fn open_on_with_limits(
        mut store: P,
        leaf_max: usize,
        internal_max: usize,
    ) -> Result<Self, IndexError> {
        if !(3..=LEAF_PAGE_CAPACITY).contains(&leaf_max) {
            return Err(IndexError::InvalidLimits {
                reason: "leaf_max must be between 3 and the leaf page capacity",
            });
        }
        if !(3..=INTERNAL_PAGE_CAPACITY).contains(&internal_max) {
            return Err(IndexError::InvalidLimits {
                reason: "internal_max must be between 3 and the internal page capacity",
            });
        }

        if store.num_pages() == 0 {
            let mut tree = BPlusTree {
                store,
                root: 1,
                leaf_max,
                internal_max,
            };
            tree.write_meta()?;
            let root_id = tree.allocate_node(&Node::Leaf(LeafNode {
                keys: Vec::new(),
                values: Vec::new(),
                next_leaf: INVALID_PAGE_ID,
            }))?;
            if root_id != 1 {
                return Err(IndexError::InvalidMeta {
                    reason: "fresh index file did not allocate the root at page 1",
                });
            }
            Ok(tree)
        } else {
            let meta = store.read_page(META_PAGE_ID)?;
            let (root, leaf_max, internal_max) = node::decode_meta(&meta)?;
            Ok(BPlusTree {
                store,
                root,
                leaf_max,
                internal_max,
            })
        }
    }

    /// Looks up the value stored under `key`.
    pub fn get(&mut self, key: u64) -> Result<Option<u64>, IndexError> {
        let mut page_id = self.root;
        loop {
            match self.load(page_id)? {
                Node::Internal(inner) => {
                    page_id = inner.children[child_index(&inner.keys, key)];
                }
                Node::Leaf(leaf) => {
                    return Ok(leaf
                        .keys
                        .binary_search(&key)
                        .ok()
                        .map(|i| leaf.values[i]));
                }
            }
        }
    }

    /// Inserts `key -> value`, overwriting the value if the key exists.
    pub fn insert(&mut self, key: u64, value: u64) -> Result<(), IndexError> {
        let root = self.root;
        if let Some((separator, right_id)) = self.insert_into(root, key, value)? {
            let new_root = Node::Internal(InternalNode {
                keys: vec![separator],
                children: vec![root, right_id],
            });
            self.root = self.allocate_node(&new_root)?;
            self.write_meta()?;
        }
        Ok(())
    }

    /// Removes `key`, returning whether it was present.
    pub fn delete(&mut self, key: u64) -> Result<bool, IndexError> {
        let root = self.root;
        let deleted = self.delete_from(root, key)?;
        if deleted {
            // A root that lost its last separator has exactly one child;
            // that child becomes the new root and the tree shrinks a level.
            if let Node::Internal(inner) = self.load(self.root)? {
                if inner.keys.is_empty() {
                    self.root = only_child(&inner)?;
                    self.write_meta()?;
                }
            }
        }
        Ok(deleted)
    }

    /// Every (key, value) pair in ascending key order, via the leaf chain.
    pub fn scan_all(&mut self) -> Result<Vec<(u64, u64)>, IndexError> {
        let mut page_id = self.root;
        let mut leaf = loop {
            match self.load(page_id)? {
                Node::Internal(inner) => page_id = only_child(&inner)?,
                Node::Leaf(leaf) => break leaf,
            }
        };

        let mut out = Vec::new();
        loop {
            out.extend(leaf.keys.iter().copied().zip(leaf.values.iter().copied()));
            if leaf.next_leaf == INVALID_PAGE_ID {
                return Ok(out);
            }
            leaf = match self.load(leaf.next_leaf)? {
                Node::Leaf(next) => next,
                Node::Internal(_) => {
                    return Err(IndexError::CorruptNode {
                        reason: "leaf chain points at an internal node",
                    });
                }
            };
        }
    }

    /// Number of levels in the tree (1 = the root is a leaf).
    pub fn height(&mut self) -> Result<usize, IndexError> {
        let mut height = 1;
        let mut page_id = self.root;
        loop {
            match self.load(page_id)? {
                Node::Leaf(_) => return Ok(height),
                Node::Internal(inner) => {
                    page_id = only_child(&inner)?;
                    height += 1;
                }
            }
        }
    }

    // --- insertion -------------------------------------------------------

    /// Inserts into the subtree rooted at `page_id`. When the node had to
    /// split, returns the separator key and the new right sibling's page
    /// for the caller to install in the parent.
    fn insert_into(
        &mut self,
        page_id: u32,
        key: u64,
        value: u64,
    ) -> Result<Option<(u64, u32)>, IndexError> {
        match self.load(page_id)? {
            Node::Leaf(mut leaf) => {
                match leaf.keys.binary_search(&key) {
                    Ok(i) => {
                        leaf.values[i] = value;
                        self.write_node(page_id, &Node::Leaf(leaf))?;
                        return Ok(None);
                    }
                    Err(i) => {
                        leaf.keys.insert(i, key);
                        leaf.values.insert(i, value);
                    }
                }
                if leaf.keys.len() <= self.leaf_max {
                    self.write_node(page_id, &Node::Leaf(leaf))?;
                    return Ok(None);
                }

                // Leaf split: right half moves to a new page; its first
                // key is *copied* up as the separator.
                let mid = leaf.keys.len() / 2;
                let right = LeafNode {
                    keys: leaf.keys.split_off(mid),
                    values: leaf.values.split_off(mid),
                    next_leaf: leaf.next_leaf,
                };
                let separator = right.keys[0];
                let right_id = self.allocate_node(&Node::Leaf(right))?;
                leaf.next_leaf = right_id;
                self.write_node(page_id, &Node::Leaf(leaf))?;
                Ok(Some((separator, right_id)))
            }
            Node::Internal(mut inner) => {
                let idx = child_index(&inner.keys, key);
                let (separator, split_id) = match self.insert_into(inner.children[idx], key, value)? {
                    None => return Ok(None),
                    Some(split) => split,
                };
                inner.keys.insert(idx, separator);
                inner.children.insert(idx + 1, split_id);
                if inner.keys.len() <= self.internal_max {
                    self.write_node(page_id, &Node::Internal(inner))?;
                    return Ok(None);
                }

                // Internal split: the middle key *moves* up rather than
                // being copied — it separates the two halves and is no
                // longer needed inside either of them.
                let mid = inner.keys.len() / 2;
                let separator_up = inner.keys[mid];
                let right = InternalNode {
                    keys: inner.keys.split_off(mid + 1),
                    children: inner.children.split_off(mid + 1),
                };
                inner.keys.pop();
                let right_id = self.allocate_node(&Node::Internal(right))?;
                self.write_node(page_id, &Node::Internal(inner))?;
                Ok(Some((separator_up, right_id)))
            }
        }
    }

    // --- deletion --------------------------------------------------------

    fn delete_from(&mut self, page_id: u32, key: u64) -> Result<bool, IndexError> {
        match self.load(page_id)? {
            Node::Leaf(mut leaf) => match leaf.keys.binary_search(&key) {
                Ok(i) => {
                    leaf.keys.remove(i);
                    leaf.values.remove(i);
                    self.write_node(page_id, &Node::Leaf(leaf))?;
                    Ok(true)
                }
                Err(_) => Ok(false),
            },
            Node::Internal(mut inner) => {
                let idx = child_index(&inner.keys, key);
                let deleted = self.delete_from(inner.children[idx], key)?;
                if deleted && self.rebalance_child(&mut inner, idx)? {
                    self.write_node(page_id, &Node::Internal(inner))?;
                }
                Ok(deleted)
            }
        }
    }

    /// Restores the minimum-occupancy invariant for `parent.children[idx]`
    /// after a deletion below it. Returns whether `parent` was modified
    /// (the caller then rewrites the parent's page).
    fn rebalance_child(
        &mut self,
        parent: &mut InternalNode,
        idx: usize,
    ) -> Result<bool, IndexError> {
        let child_id = parent.children[idx];
        let child = self.load(child_id)?;
        let min = self.min_keys(&child);
        if node_len(&child) >= min {
            return Ok(false);
        }

        // Prefer borrowing: it fixes the underflow without shrinking the
        // tree. A sibling can lend only if it stays at or above minimum.
        if idx > 0 {
            let left_id = parent.children[idx - 1];
            let left = self.load(left_id)?;
            if node_len(&left) > min {
                self.borrow_from_left(parent, idx, left_id, left, child_id, child)?;
                return Ok(true);
            }
        }
        if idx + 1 < parent.children.len() {
            let right_id = parent.children[idx + 1];
            let right = self.load(right_id)?;
            if node_len(&right) > min {
                self.borrow_from_right(parent, idx, right_id, right, child_id, child)?;
                return Ok(true);
            }
        }

        // Both neighbours are at minimum: merging cannot overflow a page.
        if idx > 0 {
            self.merge_children(parent, idx - 1)?;
        } else {
            self.merge_children(parent, idx)?;
        }
        Ok(true)
    }

    /// Moves the left sibling's last entry into the front of `child`.
    fn borrow_from_left(
        &mut self,
        parent: &mut InternalNode,
        idx: usize,
        left_id: u32,
        left: Node,
        child_id: u32,
        child: Node,
    ) -> Result<(), IndexError> {
        match (left, child) {
            (Node::Leaf(mut left), Node::Leaf(mut child)) => {
                let (key, value) = pop_last_entry(&mut left)?;
                child.keys.insert(0, key);
                child.values.insert(0, value);
                // The moved key is now the smallest in the right subtree.
                parent.keys[idx - 1] = key;
                self.write_node(left_id, &Node::Leaf(left))?;
                self.write_node(child_id, &Node::Leaf(child))
            }
            (Node::Internal(mut left), Node::Internal(mut child)) => {
                // Rotate through the parent: the old separator descends
                // into the child, the donor's last key becomes the new
                // separator, and the donor's last child moves across.
                let donated_child = left.children.pop().ok_or(IndexError::CorruptNode {
                    reason: "internal donor has no children",
                })?;
                let new_separator = left.keys.pop().ok_or(IndexError::CorruptNode {
                    reason: "internal donor has no keys",
                })?;
                child.keys.insert(0, parent.keys[idx - 1]);
                child.children.insert(0, donated_child);
                parent.keys[idx - 1] = new_separator;
                self.write_node(left_id, &Node::Internal(left))?;
                self.write_node(child_id, &Node::Internal(child))
            }
            _ => Err(IndexError::CorruptNode {
                reason: "sibling nodes have different types",
            }),
        }
    }

    /// Moves the right sibling's first entry onto the back of `child`.
    fn borrow_from_right(
        &mut self,
        parent: &mut InternalNode,
        idx: usize,
        right_id: u32,
        right: Node,
        child_id: u32,
        child: Node,
    ) -> Result<(), IndexError> {
        match (right, child) {
            (Node::Leaf(mut right), Node::Leaf(mut child)) => {
                let key = right.keys.remove(0);
                let value = right.values.remove(0);
                child.keys.push(key);
                child.values.push(value);
                parent.keys[idx] = right.keys.first().copied().ok_or(IndexError::CorruptNode {
                    reason: "leaf donor emptied by a single borrow",
                })?;
                self.write_node(right_id, &Node::Leaf(right))?;
                self.write_node(child_id, &Node::Leaf(child))
            }
            (Node::Internal(mut right), Node::Internal(mut child)) => {
                let donated_child = right.children.remove(0);
                let new_separator = right.keys.remove(0);
                child.keys.push(parent.keys[idx]);
                child.children.push(donated_child);
                parent.keys[idx] = new_separator;
                self.write_node(right_id, &Node::Internal(right))?;
                self.write_node(child_id, &Node::Internal(child))
            }
            _ => Err(IndexError::CorruptNode {
                reason: "sibling nodes have different types",
            }),
        }
    }

    /// Merges `parent.children[left_idx + 1]` into `parent.children[left_idx]`
    /// and drops the separator between them.
    fn merge_children(
        &mut self,
        parent: &mut InternalNode,
        left_idx: usize,
    ) -> Result<(), IndexError> {
        let left_id = parent.children[left_idx];
        let right_id = parent.children[left_idx + 1];
        let merged = match (self.load(left_id)?, self.load(right_id)?) {
            (Node::Leaf(mut left), Node::Leaf(right)) => {
                left.keys.extend(right.keys);
                left.values.extend(right.values);
                left.next_leaf = right.next_leaf;
                Node::Leaf(left)
            }
            (Node::Internal(mut left), Node::Internal(right)) => {
                // The separator comes back down: it is the only record of
                // the boundary between the two halves' key ranges.
                left.keys.push(parent.keys[left_idx]);
                left.keys.extend(right.keys);
                left.children.extend(right.children);
                Node::Internal(left)
            }
            _ => {
                return Err(IndexError::CorruptNode {
                    reason: "sibling nodes have different types",
                });
            }
        };
        self.write_node(left_id, &merged)?;
        parent.keys.remove(left_idx);
        parent.children.remove(left_idx + 1);
        // right_id is now unreachable; reclaiming it needs a free-list.
        Ok(())
    }

    // --- page plumbing ---------------------------------------------------

    fn min_keys(&self, node: &Node) -> usize {
        match node {
            Node::Leaf(_) => self.leaf_max / 2,
            Node::Internal(_) => self.internal_max / 2,
        }
    }

    fn load(&mut self, page_id: u32) -> Result<Node, IndexError> {
        let page = self.store.read_page(page_id)?;
        Node::deserialize(&page)
    }

    fn write_node(&mut self, page_id: u32, node: &Node) -> Result<(), IndexError> {
        let page = node.serialize()?;
        self.store.write_page(page_id, &page)?;
        Ok(())
    }

    fn allocate_node(&mut self, node: &Node) -> Result<u32, IndexError> {
        let page_id = self.store.num_pages();
        self.write_node(page_id, node)?;
        Ok(page_id)
    }

    fn write_meta(&mut self) -> Result<(), IndexError> {
        let page: [u8; PAGE_SIZE] = node::encode_meta(self.root, self.leaf_max, self.internal_max);
        self.store.write_page(META_PAGE_ID, &page)?;
        Ok(())
    }
}

/// Index of the child subtree that covers `key`: the number of separators
/// less than or equal to it (separators are the first key of the subtree
/// to their right).
fn child_index(keys: &[u64], key: u64) -> usize {
    keys.partition_point(|separator| *separator <= key)
}

fn node_len(node: &Node) -> usize {
    match node {
        Node::Leaf(leaf) => leaf.keys.len(),
        Node::Internal(inner) => inner.keys.len(),
    }
}

fn only_child(inner: &InternalNode) -> Result<u32, IndexError> {
    inner
        .children
        .first()
        .copied()
        .ok_or(IndexError::CorruptNode {
            reason: "internal node without children",
        })
}

fn pop_last_entry(leaf: &mut LeafNode) -> Result<(u64, u64), IndexError> {
    match (leaf.keys.pop(), leaf.values.pop()) {
        (Some(key), Some(value)) => Ok((key, value)),
        _ => Err(IndexError::CorruptNode {
            reason: "leaf donor has no entries",
        }),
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
                "fluxdb_btree_{}_{}_{}.idx",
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

    /// Deterministic Fisher-Yates shuffle over `0..n` (no rand crate).
    fn shuffled_keys(n: u64, seed: u64) -> Vec<u64> {
        let mut keys: Vec<u64> = (0..n).collect();
        let mut state = seed;
        for i in (1..keys.len()).rev() {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let j = ((state >> 33) as usize) % (i + 1);
            keys.swap(i, j);
        }
        keys
    }

    fn value_for(key: u64) -> u64 {
        key.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xDEAD_BEEF
    }

    #[test]
    fn empty_tree_get_returns_none() {
        let tmp = TempFile::new("empty");
        let mut tree = BPlusTree::open_with_limits(&tmp.path, 4, 4).unwrap();
        assert_eq!(tree.get(42).unwrap(), None);
        assert_eq!(tree.height().unwrap(), 1);
        assert!(tree.scan_all().unwrap().is_empty());
    }

    #[test]
    fn insert_get_and_upsert() {
        let tmp = TempFile::new("upsert");
        let mut tree = BPlusTree::open_with_limits(&tmp.path, 4, 4).unwrap();

        tree.insert(10, 100).unwrap();
        assert_eq!(tree.get(10).unwrap(), Some(100));

        tree.insert(10, 999).unwrap();
        assert_eq!(tree.get(10).unwrap(), Some(999));
        assert_eq!(tree.scan_all().unwrap(), vec![(10, 999)]);
    }

    #[test]
    fn sequential_inserts_split_leaves() {
        let tmp = TempFile::new("leaf_split");
        let mut tree = BPlusTree::open_with_limits(&tmp.path, 4, 4).unwrap();

        for key in 0..20u64 {
            tree.insert(key, value_for(key)).unwrap();
        }
        assert!(tree.height().unwrap() >= 2, "20 keys at fan-out 4 must split");
        for key in 0..20u64 {
            assert_eq!(tree.get(key).unwrap(), Some(value_for(key)), "key {key}");
        }
        let expected: Vec<(u64, u64)> = (0..20u64).map(|k| (k, value_for(k))).collect();
        assert_eq!(tree.scan_all().unwrap(), expected);
    }

    #[test]
    fn multi_level_splits_build_a_deep_tree() {
        let tmp = TempFile::new("multi_level");
        let mut tree = BPlusTree::open_with_limits(&tmp.path, 4, 4).unwrap();

        let n = 400u64;
        for key in 0..n {
            tree.insert(key, value_for(key)).unwrap();
        }
        assert!(
            tree.height().unwrap() >= 3,
            "400 keys at fan-out 4 must produce internal-node splits, got height {}",
            tree.height().unwrap()
        );
        for key in 0..n {
            assert_eq!(tree.get(key).unwrap(), Some(value_for(key)), "key {key}");
        }
        assert_eq!(tree.get(n).unwrap(), None);

        let expected: Vec<(u64, u64)> = (0..n).map(|k| (k, value_for(k))).collect();
        assert_eq!(tree.scan_all().unwrap(), expected);
    }

    #[test]
    fn random_insertions_and_lookups() {
        let tmp = TempFile::new("random");
        let mut tree = BPlusTree::open_with_limits(&tmp.path, 4, 4).unwrap();

        let n = 600u64;
        for &key in &shuffled_keys(n, 0xF1u64) {
            tree.insert(key, value_for(key)).unwrap();
        }

        for key in 0..n {
            assert_eq!(tree.get(key).unwrap(), Some(value_for(key)), "key {key}");
        }
        for absent in [n, n + 17, u64::MAX] {
            assert_eq!(tree.get(absent).unwrap(), None);
        }

        // The leaf chain must yield the fully sorted key space no matter
        // the insertion order.
        let expected: Vec<(u64, u64)> = (0..n).map(|k| (k, value_for(k))).collect();
        assert_eq!(tree.scan_all().unwrap(), expected);
    }

    #[test]
    fn reverse_order_inserts() {
        let tmp = TempFile::new("reverse");
        let mut tree = BPlusTree::open_with_limits(&tmp.path, 4, 4).unwrap();

        for key in (0..200u64).rev() {
            tree.insert(key, value_for(key)).unwrap();
        }
        for key in 0..200u64 {
            assert_eq!(tree.get(key).unwrap(), Some(value_for(key)), "key {key}");
        }
        let scanned: Vec<u64> = tree.scan_all().unwrap().iter().map(|(k, _)| *k).collect();
        assert_eq!(scanned, (0..200u64).collect::<Vec<_>>());
    }

    #[test]
    fn default_page_capacity_splits_at_255_entries() {
        let tmp = TempFile::new("full_page");
        let mut tree = BPlusTree::open(&tmp.path).unwrap();

        for key in 0..300u64 {
            tree.insert(key, value_for(key)).unwrap();
        }
        assert_eq!(
            tree.height().unwrap(),
            2,
            "300 entries must overflow one 255-entry leaf but not the root"
        );
        for key in 0..300u64 {
            assert_eq!(tree.get(key).unwrap(), Some(value_for(key)), "key {key}");
        }
    }

    #[test]
    fn delete_missing_key_returns_false() {
        let tmp = TempFile::new("del_missing");
        let mut tree = BPlusTree::open_with_limits(&tmp.path, 4, 4).unwrap();
        tree.insert(1, 10).unwrap();
        assert!(!tree.delete(2).unwrap());
        assert!(tree.delete(1).unwrap());
        assert!(!tree.delete(1).unwrap(), "double delete must be a no-op");
    }

    #[test]
    fn deletes_rebalance_with_borrows_and_merges() {
        let tmp = TempFile::new("rebalance");
        let mut tree = BPlusTree::open_with_limits(&tmp.path, 4, 4).unwrap();

        let n = 200u64;
        for key in 0..n {
            tree.insert(key, value_for(key)).unwrap();
        }

        // Deleting a contiguous run drains leaves one after another,
        // forcing borrows from the right neighbour and then merges.
        for key in 50..150u64 {
            assert!(tree.delete(key).unwrap(), "key {key} should exist");
        }

        for key in (0..50).chain(150..n) {
            assert_eq!(tree.get(key).unwrap(), Some(value_for(key)), "key {key}");
        }
        for key in 50..150u64 {
            assert_eq!(tree.get(key).unwrap(), None, "key {key} was deleted");
        }
        let scanned: Vec<u64> = tree.scan_all().unwrap().iter().map(|(k, _)| *k).collect();
        assert_eq!(scanned, (0..50).chain(150..n).collect::<Vec<_>>());
    }

    #[test]
    fn deleting_everything_collapses_the_tree() {
        let tmp = TempFile::new("collapse");
        let mut tree = BPlusTree::open_with_limits(&tmp.path, 4, 4).unwrap();

        let n = 150u64;
        for &key in &shuffled_keys(n, 7) {
            tree.insert(key, value_for(key)).unwrap();
        }
        assert!(tree.height().unwrap() >= 3);

        for &key in &shuffled_keys(n, 99) {
            assert!(tree.delete(key).unwrap(), "key {key} should exist");
        }

        assert_eq!(tree.height().unwrap(), 1, "empty tree must collapse to a lone root leaf");
        assert!(tree.scan_all().unwrap().is_empty());

        // The tree must remain fully usable after total collapse.
        for key in 0..30u64 {
            tree.insert(key, value_for(key)).unwrap();
        }
        for key in 0..30u64 {
            assert_eq!(tree.get(key).unwrap(), Some(value_for(key)), "key {key}");
        }
    }

    #[test]
    fn random_interleaved_inserts_and_deletes() {
        let tmp = TempFile::new("stress");
        let mut tree = BPlusTree::open_with_limits(&tmp.path, 4, 4).unwrap();

        let n = 500u64;
        for &key in &shuffled_keys(n, 0xABCD) {
            tree.insert(key, value_for(key)).unwrap();
        }
        // Delete every even key in random order.
        for &key in &shuffled_keys(n, 0x1234) {
            if key % 2 == 0 {
                assert!(tree.delete(key).unwrap(), "key {key} should exist");
            }
        }

        for key in 0..n {
            let expected = if key % 2 == 0 { None } else { Some(value_for(key)) };
            assert_eq!(tree.get(key).unwrap(), expected, "key {key}");
        }
        let scanned: Vec<u64> = tree.scan_all().unwrap().iter().map(|(k, _)| *k).collect();
        assert_eq!(scanned, (0..n).filter(|k| k % 2 == 1).collect::<Vec<_>>());
    }

    #[test]
    fn index_persists_across_reopen() {
        let tmp = TempFile::new("persist");
        {
            let mut tree = BPlusTree::open_with_limits(&tmp.path, 4, 4).unwrap();
            for key in 0..100u64 {
                tree.insert(key, value_for(key)).unwrap();
            }
        }

        // Reopen with default limits: the meta page's stored limits win,
        // so the tree keeps its small fan-out and stays consistent.
        let mut tree = BPlusTree::open(&tmp.path).unwrap();
        assert_eq!(tree.leaf_max, 4);
        assert_eq!(tree.internal_max, 4);
        for key in 0..100u64 {
            assert_eq!(tree.get(key).unwrap(), Some(value_for(key)), "key {key}");
        }

        tree.insert(1000, 1).unwrap();
        assert_eq!(tree.get(1000).unwrap(), Some(1));
    }

    #[test]
    fn rejects_unusable_capacity_limits() {
        let tmp = TempFile::new("limits");
        assert!(matches!(
            BPlusTree::open_with_limits(&tmp.path, 2, 4),
            Err(IndexError::InvalidLimits { .. })
        ));
        assert!(matches!(
            BPlusTree::open_with_limits(&tmp.path, 4, LEAF_PAGE_CAPACITY * 100),
            Err(IndexError::InvalidLimits { .. })
        ));
    }
}
