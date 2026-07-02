//! Module 3: B+Tree indexing engine.
//!
//! Maps `u64` keys to `u64` value pointers over the fixed 4096-byte pages
//! provided by [`DiskManager`](crate::storage::DiskManager). Internal
//! nodes hold separator keys and child page pointers; leaf nodes hold the
//! actual key-value payloads and are chained left-to-right for ordered
//! scans. Overflowing nodes split (growing the tree upward through the
//! root), underflowing nodes borrow from a sibling or merge with one
//! (shrinking the tree when the root empties).
//!
//! Node serialization is confined to `node.rs`; the tree logic never
//! manipulates raw bytes. Index writes do not yet flow through the WAL —
//! wiring index page updates into Module 2's logging is future work for
//! the transaction layer.

mod bplus_tree;
mod error;
mod node;

pub use bplus_tree::BPlusTree;
pub use error::IndexError;
