//! PartitionTransaction — buffered state operations with atomic commit.
//!
//! All writes within a transaction are buffered in memory and applied
//! atomically when `commit()` is called. Reads first check the pending
//! buffer, then fall through to RocksDB.
//!
//! When a changelog producer is configured, `commit()` also fire-and-forget
//! writes all changes to a compacted Kafka changelog topic for recovery.

use quix_core::error::{QuixError, Result};
use quix_kafka::changelog::ChangelogProducer;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, error, warn};

use crate::rocksdb::RocksDBStore;

/// A buffered transaction for partition-scoped state operations.
///
/// # Usage
///
/// ```ignore
/// let tx = partition.begin_transaction();
/// let old_val = tx.get(b"mykey")?;
/// tx.set(b"mykey", b"new_value");
/// tx.commit()?;
/// ```
pub struct PartitionTransaction {
    /// The underlying RocksDB store (shared across partitions).
    store: Arc<RocksDBStore>,
    /// Kafka partition this transaction operates on (for key prefixing).
    partition: i32,
    /// Pending writes: key → value. None = deletion tombstone.
    pending: HashMap<Vec<u8>, Option<Vec<u8>>>,
    /// Whether this transaction has been committed.
    committed: bool,
    /// Optional changelog producer for state recovery.
    changelog: Option<ChangelogProducer>,
}

impl PartitionTransaction {
    /// Create a new transaction without changelog support.
    pub(crate) fn new(store: Arc<RocksDBStore>, partition: i32) -> Self {
        Self {
            store,
            partition,
            pending: HashMap::new(),
            committed: false,
            changelog: None,
        }
    }

    /// Attach a changelog producer for state recovery.
    ///
    /// When set, `commit()` will fire-and-forget all pending changes
    /// to the changelog Kafka topic after writing to RocksDB.
    pub fn with_changelog(mut self, changelog: ChangelogProducer) -> Self {
        self.changelog = Some(changelog);
        self
    }

    /// Get a value, checking pending buffer first, then RocksDB.
    ///
    /// Returns `Ok(None)` if the key doesn't exist or is marked for deletion.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.check_not_committed()?;

        // 1. Check pending writes
        if let Some(pending_val) = self.pending.get(key) {
            return Ok(pending_val.clone());
        }

        // 2. Fall through to RocksDB
        let partitioned_key = self.make_key(key);
        self.store.get(&partitioned_key)
    }

    /// Set a key to a value. The write is buffered until `commit()`.
    pub fn set(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.pending.insert(key, Some(value));
    }

    /// Mark a key for deletion. The delete is buffered until `commit()`.
    pub fn delete(&mut self, key: Vec<u8>) {
        self.pending.insert(key, None);
    }

    /// Check if a key exists (in pending buffer or in RocksDB).
    pub fn exists(&self, key: &[u8]) -> Result<bool> {
        self.check_not_committed()?;

        // 1. Check pending
        if let Some(val) = self.pending.get(key) {
            return Ok(val.is_some());
        }

        // 2. Fall through to RocksDB
        let partitioned_key = self.make_key(key);
        self.store.exists(&partitioned_key)
    }

    /// Scan all keys with a given prefix (scoped to this partition).
    ///
    /// Returns `Vec<(key, value)>` merging both the pending buffer
    /// and the committed RocksDB data. Pending deletions take priority.
    pub fn prefix_scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let partitioned_prefix = self.make_key(prefix);
        let prefix_len = 4; // i32::to_le_bytes()

        // Get committed data from RocksDB
        let mut result: std::collections::HashMap<Vec<u8>, Vec<u8>> = self
            .store
            .prefix_scan(&partitioned_prefix)?
            .into_iter()
            .map(|(k, v)| {
                let user_key = if k.len() >= prefix_len {
                    k[prefix_len..].to_vec()
                } else {
                    k
                };
                (user_key, v)
            })
            .collect();

        // Merge pending writes (these override RocksDB data)
        for (key, value_opt) in &self.pending {
            if !key.starts_with(prefix) {
                continue;
            }
            match value_opt {
                Some(v) => {
                    result.insert(key.clone(), v.clone());
                }
                None => {
                    result.remove(key);
                }
            }
        }

        // Return sorted by key (RocksDB prefix scan is already sorted;
        // maintaining sort order for window range queries is important)
        let mut sorted: Vec<_> = result.into_iter().collect();
        sorted.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(sorted)
    }

    /// Number of pending operations (puts + deletes).
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    /// Whether the transaction has any changes to commit.
    pub fn is_dirty(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Commit all buffered writes to RocksDB atomically.
    ///
    /// If a changelog producer is attached, all changes are also
    /// fire-and-forget written to the Kafka changelog topic for
    /// state recovery on rebalance.
    ///
    /// After commit, further operations on this transaction will fail.
    pub fn commit(mut self) -> Result<()> {
        self.check_not_committed()?;

        if self.pending.is_empty() {
            self.committed = true;
            return Ok(());
        }

        // Snapshot pending changes for changelog BEFORE drain
        let changelog_changes: Option<Vec<(Vec<u8>, Option<Vec<u8>>)>> =
            if self.changelog.is_some() {
                Some(
                    self.pending
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                )
            } else {
                None
            };

        let mut puts: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut deletes: Vec<Vec<u8>> = Vec::new();

        let items: Vec<(Vec<u8>, Option<Vec<u8>>)> = self.pending.drain().collect();

        for (key, value) in items {
            let partitioned_key = self.make_key(&key);
            match value {
                Some(v) => puts.push((partitioned_key, v)),
                None => deletes.push(partitioned_key),
            }
        }

        debug!(
            "PartitionTransaction commit: {} puts, {} deletes (partition {})",
            puts.len(),
            deletes.len(),
            self.partition
        );

        // 1. Write to RocksDB (primary store)
        self.store.write_batch(&puts, &deletes)?;

        // 2. Fire-and-forget changelog writes for recovery
        if let (Some(changes), Some(changelog)) = (changelog_changes, self.changelog.take()) {
            if !changes.is_empty() {
                self.spawn_changelog_writes(changelog, changes);
            }
        }

        self.committed = true;
        Ok(())
    }

    /// Spawn a background task to write changes to the changelog.
    ///
    /// This is fire-and-forget: failures are logged but do not
    /// affect the RocksDB commit. On recovery, the changelog is
    /// replayed to catch up any missed writes.
    fn spawn_changelog_writes(
        &self,
        changelog: ChangelogProducer,
        changes: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) {
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                let partition = self.partition;
                handle.spawn(async move {
                    let mut success = 0u64;
                    let mut failures = 0u64;
                    for (key, value) in &changes {
                        match changelog.write_change(key, value.as_deref()).await {
                            Ok(()) => success += 1,
                            Err(e) => {
                                failures += 1;
                                error!(
                                    "Changelog write failed (partition {}): {}",
                                    partition, e
                                );
                            }
                        }
                    }
                    // Best-effort flush
                    if let Err(e) = changelog.flush().await {
                        warn!("Changelog flush failed: {}", e);
                    }
                    debug!(
                        "Changelog writes completed: {} success, {} failures (partition {})",
                        success, failures, partition
                    );
                });
            }
            Err(_) => {
                warn!(
                    "No Tokio runtime available — skipping changelog writes (partition {})",
                    self.partition
                );
            }
        }
    }

    /// Abort the transaction, discarding all pending writes.
    pub fn abort(mut self) {
        self.pending.clear();
        self.committed = true;
    }

    /// Whether this transaction has already been committed or aborted.
    pub fn is_committed(&self) -> bool {
        self.committed
    }

    // ─── Internal ──────────────────────────────────────────────

    fn make_key(&self, key: &[u8]) -> Vec<u8> {
        let mut pk = self.partition.to_le_bytes().to_vec();
        pk.extend_from_slice(key);
        pk
    }

    fn check_not_committed(&self) -> Result<()> {
        if self.committed {
            Err(QuixError::StateStore(
                "Transaction already committed or aborted".into(),
            ))
        } else {
            Ok(())
        }
    }
}

impl Drop for PartitionTransaction {
    fn drop(&mut self) {
        if !self.committed && !self.pending.is_empty() {
            tracing::warn!(
                "PartitionTransaction dropped without commit/abort ({} pending ops) for partition {}",
                self.pending.len(),
                self.partition
            );
            // Discard pending writes on drop
            self.pending.clear();
        }
    }
}

// ─── Tests ─────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rocksdb::{RocksDBOptions, RocksDBStore};
    use tempfile::TempDir;

    fn open_test_store() -> (TempDir, Arc<RocksDBStore>) {
        let tmp = TempDir::new().unwrap();
        let store = Arc::new(
            RocksDBStore::open(tmp.path().join("rocksdb"), &RocksDBOptions::default()).unwrap(),
        );
        (tmp, store)
    }

    #[test]
    fn test_get_from_store() {
        let (_tmp, store) = open_test_store();
        // Pre-populate a key
        let pk = {
            let mut bytes = 0i32.to_le_bytes().to_vec();
            bytes.extend_from_slice(b"hello");
            bytes
        };
        store.put(&pk, b"world").unwrap();

        let tx = PartitionTransaction::new(store, 0);
        assert_eq!(tx.get(b"hello").unwrap(), Some(b"world".to_vec()));
        tx.commit().unwrap();
    }

    #[test]
    fn test_set_visible_in_same_tx() {
        let (_tmp, store) = open_test_store();
        let mut tx = PartitionTransaction::new(store.clone(), 0);
        tx.set(b"key".to_vec(), b"tx_value".to_vec());

        // Visible within the same transaction
        assert_eq!(tx.get(b"key").unwrap(), Some(b"tx_value".to_vec()));

        // Not yet visible in store
        let pk = {
            let mut bytes = 0i32.to_le_bytes().to_vec();
            bytes.extend_from_slice(b"key");
            bytes
        };
        assert_eq!(store.get(&pk).unwrap(), None);

        tx.commit().unwrap();
        assert_eq!(store.get(&pk).unwrap(), Some(b"tx_value".to_vec()));
    }

    #[test]
    fn test_delete_in_tx() {
        let (_tmp, store) = open_test_store();
        let pk = {
            let mut bytes = 0i32.to_le_bytes().to_vec();
            bytes.extend_from_slice(b"delme");
            bytes
        };
        store.put(&pk, b"data").unwrap();

        let mut tx = PartitionTransaction::new(store.clone(), 0);
        assert!(tx.exists(b"delme").unwrap());
        tx.delete(b"delme".to_vec());
        assert!(!tx.exists(b"delme").unwrap());
        tx.commit().unwrap();

        assert_eq!(store.get(&pk).unwrap(), None);
    }

    #[test]
    fn test_pending_overrides_store() {
        let (_tmp, store) = open_test_store();
        let pk = {
            let mut bytes = 0i32.to_le_bytes().to_vec();
            bytes.extend_from_slice(b"key");
            bytes
        };
        store.put(&pk, b"old").unwrap();

        let mut tx = PartitionTransaction::new(store.clone(), 0);
        // Pending value overrides what's in RocksDB
        tx.set(b"key".to_vec(), b"new".to_vec());
        assert_eq!(tx.get(b"key").unwrap(), Some(b"new".to_vec()));
        tx.commit().unwrap();

        assert_eq!(store.get(&pk).unwrap(), Some(b"new".to_vec()));
    }

    #[test]
    fn test_commit_with_no_changes() {
        let (_tmp, store) = open_test_store();
        let tx = PartitionTransaction::new(store, 0);
        assert!(!tx.is_dirty());
        tx.commit().unwrap();
    }

    #[test]
    fn test_abort_discards_changes() {
        let (_tmp, store) = open_test_store();
        let pk = {
            let mut bytes = 0i32.to_le_bytes().to_vec();
            bytes.extend_from_slice(b"key");
            bytes
        };
        store.put(&pk, b"original").unwrap();

        let mut tx = PartitionTransaction::new(store.clone(), 0);
        tx.set(b"key".to_vec(), b"modified".to_vec());
        tx.abort();

        assert_eq!(store.get(&pk).unwrap(), Some(b"original".to_vec()));
    }

    #[test]
    fn test_cannot_use_after_commit() {
        let (_tmp, store) = open_test_store();
        let mut tx = PartitionTransaction::new(store.clone(), 0);
        assert!(!tx.is_committed());
        tx.set(b"k".to_vec(), b"v".to_vec());
        // commit() consumes the transaction; Rust prevents use-after-commit.
        // Verify the commit flag before committing.
        tx.commit().unwrap();
        // tx is now consumed — this tests that Rust's ownership model
        // makes use-after-commit impossible at compile time.
    }

    #[test]
    fn test_partition_isolation_in_tx() {
        let (_tmp, store) = open_test_store();

        let mut tx0 = PartitionTransaction::new(store.clone(), 0);
        let mut tx1 = PartitionTransaction::new(store.clone(), 1);

        tx0.set(b"key".to_vec(), b"value0".to_vec());
        tx1.set(b"key".to_vec(), b"value1".to_vec());

        assert_eq!(tx0.get(b"key").unwrap(), Some(b"value0".to_vec()));
        assert_eq!(tx1.get(b"key").unwrap(), Some(b"value1".to_vec()));

        tx0.commit().unwrap();
        tx1.commit().unwrap();

        // Verify partition isolation persisted
        let pk0 = {
            let mut bytes = 0i32.to_le_bytes().to_vec();
            bytes.extend_from_slice(b"key");
            bytes
        };
        let pk1 = {
            let mut bytes = 1i32.to_le_bytes().to_vec();
            bytes.extend_from_slice(b"key");
            bytes
        };
        assert_eq!(store.get(&pk0).unwrap(), Some(b"value0".to_vec()));
        assert_eq!(store.get(&pk1).unwrap(), Some(b"value1".to_vec()));
    }

    #[test]
    fn test_pending_count() {
        let (_tmp, store) = open_test_store();
        let mut tx = PartitionTransaction::new(store, 0);
        assert_eq!(tx.pending_count(), 0);

        tx.set(b"a".to_vec(), b"1".to_vec());
        assert_eq!(tx.pending_count(), 1);

        tx.set(b"b".to_vec(), b"2".to_vec());
        tx.delete(b"c".to_vec());
        assert_eq!(tx.pending_count(), 3);
        assert!(tx.is_dirty());
    }
}
