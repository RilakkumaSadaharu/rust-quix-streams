//! quix-state: Local state storage backed by RocksDB.
//!
//! Provides `RocksDBStore` for embedded state, `StorePartition` for per-partition
//! state management, and `PartitionTransaction` for batched reads/writes.

pub mod partition;
pub mod rocksdb;
pub mod transaction;
pub mod windowed;

/// Re-export commonly used items.
pub mod prelude {
    pub use crate::partition::StorePartition;
    pub use crate::rocksdb::{RocksDBOptions, RocksDBStore};
    pub use crate::transaction::PartitionTransaction;
    pub use crate::windowed::WindowedPartitionTransaction;
}
