//! Module 1: Disk Storage Manager.
//!
//! Owns the raw on-disk representation of the database: a single binary
//! file divided into fixed-size pages of [`PAGE_SIZE`] bytes. Higher-level
//! modules (WAL, B+Tree, MVCC) interact with disk exclusively through
//! [`DiskManager`] and never touch byte offsets themselves.

mod disk_manager;
mod error;
mod page_store;

pub use disk_manager::{DiskManager, PAGE_SIZE};
pub use error::StorageError;
pub use page_store::PageStore;
