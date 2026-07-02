//! On-disk layout of B+Tree pages. Every byte offset in the index file
//! is decided in this file; the tree algorithms in `bplus_tree.rs` only
//! ever see [`Node`] values and never touch raw pages.
//!
//! Node page layout (little-endian):
//!
//! ```text
//! [tag: u8][pad: u8][num_keys: u16][next_leaf: u32]      -- 8-byte header
//! leaf:     [keys: num_keys x u64][values: num_keys x u64]
//! internal: [keys: num_keys x u64][children: (num_keys + 1) x u32]
//! ```
//!
//! Meta page layout (page 0 of the index file):
//!
//! ```text
//! [magic: u32][root: u32][leaf_max: u32][internal_max: u32]
//! ```

use super::error::IndexError;
use crate::storage::PAGE_SIZE;

/// Sentinel for "no page" (`next_leaf` of the rightmost leaf).
pub(crate) const INVALID_PAGE_ID: u32 = u32::MAX;

const TAG_INTERNAL: u8 = 1;
const TAG_LEAF: u8 = 2;
const NODE_HEADER: usize = 8;

/// Most (key, value) pairs a leaf page can physically hold: 255.
pub(crate) const LEAF_PAGE_CAPACITY: usize = (PAGE_SIZE - NODE_HEADER) / 16;
/// Most keys an internal page can physically hold (plus keys+1 children): 340.
pub(crate) const INTERNAL_PAGE_CAPACITY: usize = (PAGE_SIZE - NODE_HEADER - 4) / 12;

const META_MAGIC: u32 = 0x4658_4233; // "FXB3"

/// Leaf node: sorted keys with their value payloads, chained to the next
/// leaf so the key space can be scanned in order without the tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LeafNode {
    pub keys: Vec<u64>,
    pub values: Vec<u64>,
    pub next_leaf: u32,
}

/// Internal node: `children[i]` holds keys `< keys[i]`, `children[i+1]`
/// holds keys `>= keys[i]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InternalNode {
    pub keys: Vec<u64>,
    pub children: Vec<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Node {
    Internal(InternalNode),
    Leaf(LeafNode),
}

impl Node {
    /// Serializes the node into one raw page.
    pub(crate) fn serialize(&self) -> Result<[u8; PAGE_SIZE], IndexError> {
        let mut page = [0u8; PAGE_SIZE];
        match self {
            Node::Leaf(leaf) => {
                if leaf.keys.len() != leaf.values.len() {
                    return Err(IndexError::CorruptNode {
                        reason: "leaf key/value counts differ",
                    });
                }
                if leaf.keys.len() > LEAF_PAGE_CAPACITY {
                    return Err(IndexError::NodeOverflow {
                        keys: leaf.keys.len(),
                    });
                }
                page[0] = TAG_LEAF;
                write_u16(&mut page, 2, leaf.keys.len() as u16);
                write_u32(&mut page, 4, leaf.next_leaf);
                let mut off = NODE_HEADER;
                for key in &leaf.keys {
                    write_u64(&mut page, off, *key);
                    off += 8;
                }
                for value in &leaf.values {
                    write_u64(&mut page, off, *value);
                    off += 8;
                }
            }
            Node::Internal(node) => {
                if node.children.len() != node.keys.len() + 1 {
                    return Err(IndexError::CorruptNode {
                        reason: "internal node must have one more child than keys",
                    });
                }
                if node.keys.len() > INTERNAL_PAGE_CAPACITY {
                    return Err(IndexError::NodeOverflow {
                        keys: node.keys.len(),
                    });
                }
                page[0] = TAG_INTERNAL;
                write_u16(&mut page, 2, node.keys.len() as u16);
                write_u32(&mut page, 4, INVALID_PAGE_ID);
                let mut off = NODE_HEADER;
                for key in &node.keys {
                    write_u64(&mut page, off, *key);
                    off += 8;
                }
                for child in &node.children {
                    write_u32(&mut page, off, *child);
                    off += 4;
                }
            }
        }
        Ok(page)
    }

    /// Decodes a raw page back into a node.
    pub(crate) fn deserialize(page: &[u8; PAGE_SIZE]) -> Result<Node, IndexError> {
        let num_keys = read_u16(page, 2) as usize;
        match page[0] {
            TAG_LEAF => {
                if num_keys > LEAF_PAGE_CAPACITY {
                    return Err(IndexError::CorruptNode {
                        reason: "leaf key count exceeds page capacity",
                    });
                }
                let next_leaf = read_u32(page, 4);
                let mut keys = Vec::with_capacity(num_keys);
                let mut values = Vec::with_capacity(num_keys);
                let mut off = NODE_HEADER;
                for _ in 0..num_keys {
                    keys.push(read_u64(page, off));
                    off += 8;
                }
                for _ in 0..num_keys {
                    values.push(read_u64(page, off));
                    off += 8;
                }
                Ok(Node::Leaf(LeafNode {
                    keys,
                    values,
                    next_leaf,
                }))
            }
            TAG_INTERNAL => {
                if num_keys > INTERNAL_PAGE_CAPACITY {
                    return Err(IndexError::CorruptNode {
                        reason: "internal key count exceeds page capacity",
                    });
                }
                let mut keys = Vec::with_capacity(num_keys);
                let mut children = Vec::with_capacity(num_keys + 1);
                let mut off = NODE_HEADER;
                for _ in 0..num_keys {
                    keys.push(read_u64(page, off));
                    off += 8;
                }
                for _ in 0..num_keys + 1 {
                    children.push(read_u32(page, off));
                    off += 4;
                }
                Ok(Node::Internal(InternalNode { keys, children }))
            }
            _ => Err(IndexError::CorruptNode {
                reason: "unknown node tag",
            }),
        }
    }
}

/// Encodes the index meta page.
pub(crate) fn encode_meta(root: u32, leaf_max: usize, internal_max: usize) -> [u8; PAGE_SIZE] {
    let mut page = [0u8; PAGE_SIZE];
    write_u32(&mut page, 0, META_MAGIC);
    write_u32(&mut page, 4, root);
    write_u32(&mut page, 8, leaf_max as u32);
    write_u32(&mut page, 12, internal_max as u32);
    page
}

/// Decodes the index meta page into `(root, leaf_max, internal_max)`.
pub(crate) fn decode_meta(page: &[u8; PAGE_SIZE]) -> Result<(u32, usize, usize), IndexError> {
    if read_u32(page, 0) != META_MAGIC {
        return Err(IndexError::InvalidMeta {
            reason: "bad magic number",
        });
    }
    let root = read_u32(page, 4);
    let leaf_max = read_u32(page, 8) as usize;
    let internal_max = read_u32(page, 12) as usize;
    if !(3..=LEAF_PAGE_CAPACITY).contains(&leaf_max)
        || !(3..=INTERNAL_PAGE_CAPACITY).contains(&internal_max)
    {
        return Err(IndexError::InvalidMeta {
            reason: "stored node capacity limits are out of range",
        });
    }
    Ok((root, leaf_max, internal_max))
}

fn write_u16(page: &mut [u8], off: usize, v: u16) {
    page[off..off + 2].copy_from_slice(&v.to_le_bytes());
}

fn write_u32(page: &mut [u8], off: usize, v: u32) {
    page[off..off + 4].copy_from_slice(&v.to_le_bytes());
}

fn write_u64(page: &mut [u8], off: usize, v: u64) {
    page[off..off + 8].copy_from_slice(&v.to_le_bytes());
}

fn read_u16(page: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([page[off], page[off + 1]])
}

fn read_u32(page: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([page[off], page[off + 1], page[off + 2], page[off + 3]])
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

    #[test]
    fn leaf_round_trip() {
        let leaf = Node::Leaf(LeafNode {
            keys: vec![1, 5, 9],
            values: vec![100, 500, 900],
            next_leaf: 7,
        });
        let page = leaf.serialize().unwrap();
        assert_eq!(Node::deserialize(&page).unwrap(), leaf);
    }

    #[test]
    fn empty_leaf_round_trip() {
        let leaf = Node::Leaf(LeafNode {
            keys: vec![],
            values: vec![],
            next_leaf: INVALID_PAGE_ID,
        });
        let page = leaf.serialize().unwrap();
        assert_eq!(Node::deserialize(&page).unwrap(), leaf);
    }

    #[test]
    fn internal_round_trip() {
        let node = Node::Internal(InternalNode {
            keys: vec![10, 20, 30],
            children: vec![1, 2, 3, 4],
        });
        let page = node.serialize().unwrap();
        assert_eq!(Node::deserialize(&page).unwrap(), node);
    }

    #[test]
    fn full_leaf_round_trip() {
        let n = LEAF_PAGE_CAPACITY as u64;
        let leaf = Node::Leaf(LeafNode {
            keys: (0..n).collect(),
            values: (0..n).map(|k| k * 2).collect(),
            next_leaf: 3,
        });
        let page = leaf.serialize().unwrap();
        assert_eq!(Node::deserialize(&page).unwrap(), leaf);
    }

    #[test]
    fn full_internal_round_trip() {
        let n = INTERNAL_PAGE_CAPACITY as u64;
        let node = Node::Internal(InternalNode {
            keys: (0..n).collect(),
            children: (0..=n as u32).collect(),
        });
        let page = node.serialize().unwrap();
        assert_eq!(Node::deserialize(&page).unwrap(), node);
    }

    #[test]
    fn oversized_nodes_refuse_to_serialize() {
        let n = LEAF_PAGE_CAPACITY as u64 + 1;
        let leaf = Node::Leaf(LeafNode {
            keys: (0..n).collect(),
            values: (0..n).collect(),
            next_leaf: INVALID_PAGE_ID,
        });
        assert!(matches!(
            leaf.serialize(),
            Err(IndexError::NodeOverflow { .. })
        ));

        let m = INTERNAL_PAGE_CAPACITY as u64 + 1;
        let node = Node::Internal(InternalNode {
            keys: (0..m).collect(),
            children: (0..=m as u32).collect(),
        });
        assert!(matches!(
            node.serialize(),
            Err(IndexError::NodeOverflow { .. })
        ));
    }

    #[test]
    fn mismatched_counts_refuse_to_serialize() {
        let leaf = Node::Leaf(LeafNode {
            keys: vec![1, 2],
            values: vec![10],
            next_leaf: INVALID_PAGE_ID,
        });
        assert!(matches!(
            leaf.serialize(),
            Err(IndexError::CorruptNode { .. })
        ));

        let node = Node::Internal(InternalNode {
            keys: vec![1, 2],
            children: vec![1, 2],
        });
        assert!(matches!(
            node.serialize(),
            Err(IndexError::CorruptNode { .. })
        ));
    }

    #[test]
    fn unknown_tag_is_corrupt() {
        let mut page = [0u8; PAGE_SIZE];
        page[0] = 99;
        assert!(matches!(
            Node::deserialize(&page),
            Err(IndexError::CorruptNode {
                reason: "unknown node tag"
            })
        ));
    }

    #[test]
    fn meta_round_trip_and_validation() {
        let page = encode_meta(5, 100, 200);
        assert_eq!(decode_meta(&page).unwrap(), (5, 100, 200));

        let zeroed = [0u8; PAGE_SIZE];
        assert!(matches!(
            decode_meta(&zeroed),
            Err(IndexError::InvalidMeta { .. })
        ));

        let bad_limits = encode_meta(5, 2, 200);
        assert!(matches!(
            decode_meta(&bad_limits),
            Err(IndexError::InvalidMeta { .. })
        ));
    }
}
