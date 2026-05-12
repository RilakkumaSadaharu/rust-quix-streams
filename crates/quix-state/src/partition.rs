//! Per-partition state store.
//!
//! Each partition gets its own `StorePartition` backed by a RocksDB column family
//! or a dedicated prefix namespace. For simplicity, each partition uses key
//! prefixes within a shared RocksDB instance.
//!
//! When changelog is enabled, transactions automatically fire-and-forget
//! state changes to a compacted Kafka changelog topic for recovery.

use quix_core::error::Result;
use quix_kafka::changelog::ChangelogProducer;
use std::sync::Arc;

use crate::rocksdb::RocksDBStore;
use crate::transaction::PartitionTransaction;

/// State store scoped to a single Kafka partition.
///
/// All keys within this store are implicitly prefixed with the partition
/// number to avoid collisions with other partitions sharing the same
/// RocksDB instance.
pub struct StorePartition {
    /// The underlying RocksDB instance (shared across partitions).
    store: Arc<RocksDBStore>,
    /// The partition this store is responsible for.
    partition: i32,
    /// Optional changelog producer for state recovery.
    changelog: Option<ChangelogProducer>,
}

impl StorePartition {
    /// Create a new partition-scoped store without changelog.
    ///
    /// # Arguments
    /// * `store` - The shared RocksDB instance.
    /// * `partition` - Kafka partition number (0-based).
    pub fn new(store: Arc<RocksDBStore>, partition: i32) -> Self {
        Self {
            store,
            partition,
            changelog: None,
        }
    }

    /// Create a partition-scoped store with changelog support.
    ///
    /// When a changelog producer is provided, every `commit()` on
    /// transactions created by this store will also fire-and-forget
    /// writes to the changelog topic.
    pub fn with_changelog(
        store: Arc<RocksDBStore>,
        partition: i32,
        changelog: ChangelogProducer,
    ) -> Self {
        Self {
            store,
            partition,
            changelog: Some(changelog),
        }
    }

    /// The partition number.
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Check if changelog is enabled for this store partition.
    pub fn has_changelog(&self) -> bool {
        self.changelog.is_some()
    }

    /// Get a value by key (within this partition's namespace).
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let partitioned_key = self.make_key(key);
        self.store.get(&partitioned_key)
    }

    /// Put a value by key.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        let partitioned_key = self.make_key(key);
        self.store.put(&partitioned_key, value)
    }

    /// Delete a key.
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        let partitioned_key = self.make_key(key);
        self.store.delete(&partitioned_key)
    }

    /// Check if a key exists.
    pub fn exists(&self, key: &[u8]) -> Result<bool> {
        let partitioned_key = self.make_key(key);
        self.store.exists(&partitioned_key)
    }

    /// Scan all keys with a given prefix (within this partition).
    pub fn prefix_scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let partitioned_prefix = self.make_key(prefix);
        let results = self.store.prefix_scan(&partitioned_prefix)?;
        // Strip the partition prefix from returned keys
        let stripped: Vec<_> = results
            .into_iter()
            .map(|(k, v)| {
                let user_key = k[self.partition_key_len()..].to_vec();
                (user_key, v)
            })
            .collect();
        Ok(stripped)
    }

    /// Delete all keys in the given range (within this partition).
    pub fn delete_range(&self, start: &[u8], end: &[u8]) -> Result<()> {
        let partitioned_start = self.make_key(start);
        let partitioned_end = self.make_key(end);
        self.store.delete_range(&partitioned_start, &partitioned_end)
    }

    /// Create a transaction for batched reads and writes.
    ///
    /// Writes are buffered and applied atomically via `commit()`.
    /// If changelog is configured, changes will also be written
    /// to the changelog topic on commit (fire-and-forget).
    pub fn begin_transaction(&self) -> PartitionTransaction {
        let tx = PartitionTransaction::new(Arc::clone(&self.store), self.partition);
        if let Some(ref changelog) = self.changelog {
            tx.with_changelog(changelog.clone())
        } else {
            tx
        }
    }

    // ─── Internal helpers ──────────────────────────────────────

    /// Build a partition-scoped key: `{partition_bytes}{user_key}`.
    fn make_key(&self, key: &[u8]) -> Vec<u8> {
        let mut pk = self.partition.to_le_bytes().to_vec();
        pk.extend_from_slice(key);
        pk
    }

    /// Length of the partition prefix in bytes.
    fn partition_key_len(&self) -> usize {
        4 // i32 → 4 bytes (LE)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rocksdb::RocksDBOptions;
    use tempfile::TempDir;

    fn open_test_partition(partition: i32) -> (TempDir, StorePartition) {
        let tmp = TempDir::new().unwrap();
        let store = Arc::new(
            RocksDBStore::open(tmp.path().join("rocksdb"), &RocksDBOptions::default()).unwrap(),
        );
        (tmp, StorePartition::new(store, partition))
    }

    #[test]
    fn test_partition_isolation() {
        let (_tmp, p0) = open_test_partition(0);
        let p1 = StorePartition::new(p0.store.clone(), 1);

        p0.put(b"mykey", b"zero").unwrap();
        p1.put(b"mykey", b"one").unwrap();

        assert_eq!(p0.get(b"mykey").unwrap(), Some(b"zero".to_vec()));
        assert_eq!(p1.get(b"mykey").unwrap(), Some(b"one".to_vec()));
    }

    #[test]
    fn test_prefix_scan_strips_partition() {
        let (_tmp, p0) = open_test_partition(0);

        p0.put(b"a:1", b"v1").unwrap();
        p0.put(b"a:2", b"v2").unwrap();
        p0.put(b"b:1", b"v3").unwrap();

        let results = p0.prefix_scan(b"a:").unwrap();
        assert_eq!(results.len(), 2);
        // Keys should NOT have the partition prefix
        assert_eq!(results[0].0, b"a:1");
        assert_eq!(results[1].0, b"a:2");
    }
}
