//! StateStoreManager — manages RocksDB instances for stateful operators.
//!
//! Each store (identified by `store_name`) gets its own RocksDB directory
//! under `{state_dir}/{store_name}`. Partitions are isolated via key prefixes
//! inside the shared RocksDB instance.
//!
//! When changelog is enabled (via `enable_changelog()`), state changes are
//! also written to compacted Kafka changelog topics for recovery on rebalance.
//!
//! # Usage
//!
//! ```ignore
//! let manager = StateStoreManager::new("/tmp/quix-state");
//! manager.enable_changelog(ChangelogConfig::enabled(producer, "my-group"));
//!
//! let state_ref = manager.get_or_create_stateful("my_store")?;
//! let mut tx = state_ref.begin_transaction(0);
//! tx.set(b"key".to_vec(), b"value".to_vec());
//! tx.commit()?; // Also writes to changelog topic
//! ```

use quix_core::error::{QuixError, Result};
use quix_kafka::admin::TopicAdmin;
use quix_kafka::changelog::{changelog_topic_name, ChangelogProducer};
use quix_kafka::producer::KafkaProducer;
use quix_state::partition::StorePartition;
use quix_state::rocksdb::{RocksDBOptions, RocksDBStore};
use quix_state::transaction::PartitionTransaction;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tracing::{debug, error, info};

// ─── ChangelogConfig ──────────────────────────────────────────

/// Configuration for Kafka changelog integration.
///
/// When enabled, every state mutation is also written to a compacted
/// Kafka changelog topic, enabling state recovery on rebalance.
#[derive(Clone)]
pub struct ChangelogConfig {
    /// Shared Kafka producer for writing changelog entries.
    pub producer: Arc<KafkaProducer>,
    /// Consumer group ID (used for changelog topic naming).
    pub consumer_group: String,
    /// Number of partitions for changelog topics.
    pub num_partitions: i32,
}

impl ChangelogConfig {
    /// Create an enabled changelog config.
    pub fn new(producer: Arc<KafkaProducer>, consumer_group: impl Into<String>) -> Self {
        Self {
            producer,
            consumer_group: consumer_group.into(),
            num_partitions: 50,
        }
    }
}

// ─── StateStoreRef ────────────────────────────────────────────

/// A reference to a state store that may have changelog support.
///
/// Used by the `MapStateful` operator to create partition-scoped
/// transactions with optional changelog writes.
#[derive(Clone)]
pub struct StateStoreRef {
    /// The RocksDB store.
    store: Arc<RocksDBStore>,
    /// Shared Kafka producer for changelog (None if disabled).
    changelog_producer: Option<Arc<KafkaProducer>>,
    /// Changelog topic name (None if disabled).
    changelog_topic: Option<String>,
}

impl StateStoreRef {
    /// Create a reference without changelog.
    pub fn new(store: Arc<RocksDBStore>) -> Self {
        Self {
            store,
            changelog_producer: None,
            changelog_topic: None,
        }
    }

    /// Create a reference with changelog support.
    pub fn with_changelog(
        store: Arc<RocksDBStore>,
        producer: Arc<KafkaProducer>,
        topic: String,
    ) -> Self {
        Self {
            store,
            changelog_producer: Some(producer),
            changelog_topic: Some(topic),
        }
    }

    /// Get the underlying RocksDB store.
    pub fn store(&self) -> &Arc<RocksDBStore> {
        &self.store
    }

    /// Begin a partition-scoped transaction.
    ///
    /// If changelog is enabled, the transaction will fire-and-forget
    /// all changes to the changelog topic on `commit()`.
    pub fn begin_transaction(&self, partition: i32) -> PartitionTransaction {
        let store_partition = if let (Some(ref producer), Some(ref topic)) =
            (&self.changelog_producer, &self.changelog_topic)
        {
            let changelog = ChangelogProducer::new(
                (**producer).clone(),
                topic.clone(),
                partition,
            );
            StorePartition::with_changelog(Arc::clone(&self.store), partition, changelog)
        } else {
            StorePartition::new(Arc::clone(&self.store), partition)
        };
        store_partition.begin_transaction()
    }

    /// Whether changelog is enabled for this store.
    pub fn has_changelog(&self) -> bool {
        self.changelog_producer.is_some()
    }
}

// ─── StateStoreManager ─────────────────────────────────────────

/// Manages the lifecycle of RocksDB stores for stateful operators.
///
/// Thread-safe: can be shared across multiple pipelines and partitions.
///
/// Each call to `map_stateful` with a unique `store_name` creates a
/// separate RocksDB instance, allowing independent tuning and cleanup.
pub struct StateStoreManager {
    /// Base directory for all state stores.
    state_dir: PathBuf,
    /// RocksDB options used when creating new stores.
    rocksdb_options: RocksDBOptions,
    /// Opened stores indexed by store_name.
    stores: Mutex<HashMap<String, Arc<RocksDBStore>>>,
    /// Changelog topic names indexed by store_name.
    changelog_topics: Mutex<HashMap<String, String>>,
    /// Changelog configuration (None = disabled).
    /// Uses Mutex so it can be set lazily after construction.
    changelog_config: Mutex<Option<ChangelogConfig>>,
}

impl StateStoreManager {
    /// Create a new manager without changelog.
    ///
    /// * `state_dir` — root directory under which per-store subdirectories are created.
    pub fn new(state_dir: impl Into<PathBuf>) -> Self {
        Self {
            state_dir: state_dir.into(),
            rocksdb_options: RocksDBOptions::default(),
            stores: Mutex::new(HashMap::new()),
            changelog_topics: Mutex::new(HashMap::new()),
            changelog_config: Mutex::new(None),
        }
    }

    /// Create a new manager with custom RocksDB options.
    pub fn with_options(state_dir: impl Into<PathBuf>, options: RocksDBOptions) -> Self {
        Self {
            state_dir: state_dir.into(),
            rocksdb_options: options,
            stores: Mutex::new(HashMap::new()),
            changelog_topics: Mutex::new(HashMap::new()),
            changelog_config: Mutex::new(None),
        }
    }

    /// Create a new manager with write-optimized RocksDB config.
    pub fn write_optimized(state_dir: impl Into<PathBuf>) -> Self {
        Self {
            state_dir: state_dir.into(),
            rocksdb_options: RocksDBOptions::write_optimized(),
            stores: Mutex::new(HashMap::new()),
            changelog_topics: Mutex::new(HashMap::new()),
            changelog_config: Mutex::new(None),
        }
    }

    /// Enable changelog integration after construction.
    ///
    /// Useful when the Kafka producer is created lazily (e.g., in `Application`).
    /// When enabled, every state mutation will be fire-and-forget written to a
    /// compacted Kafka changelog topic on `commit()`.
    pub fn enable_changelog(&self, config: ChangelogConfig) {
        if let Ok(mut cc) = self.changelog_config.lock() {
            let group = config.consumer_group.clone();
            *cc = Some(config);
            info!("Changelog enabled for consumer group '{}'", group);
        }
    }

    /// Get or create the RocksDB store for `store_name`.
    ///
    /// The store is opened lazily on first access. Subsequent calls
    /// return the same `Arc<RocksDBStore>`.
    pub fn get_or_create(&self, store_name: &str) -> Result<Arc<RocksDBStore>> {
        self.open_store_internal(store_name)
    }

    /// Get or create a `StateStoreRef` with optional changelog support.
    ///
    /// This is the preferred method for stateful operators. It returns
    /// a handle that can create partition-scoped transactions with
    /// automatic changelog writes (if changelog is enabled).
    pub fn get_or_create_stateful(&self, store_name: &str) -> Result<StateStoreRef> {
        let store = self.open_store_internal(store_name)?;

        let cc_guard = self.changelog_config.lock().map_err(|e| {
            QuixError::StateStore(format!("changelog_config lock poisoned: {}", e))
        })?;

        if let Some(ref cc) = *cc_guard {
            let topic = self.ensure_changelog_topic(store_name, cc)?;
            return Ok(StateStoreRef::with_changelog(
                store,
                Arc::clone(&cc.producer),
                topic,
            ));
        }

        Ok(StateStoreRef::new(store))
    }

    /// Create a partition-scoped transaction for a given store and partition.
    ///
    /// Convenience method. Returns a `PartitionTransaction` ready for reads/writes.
    /// Changelog writes are included if changelog is configured.
    pub fn begin_partition_transaction(
        &self,
        store_name: &str,
        partition: i32,
    ) -> Result<PartitionTransaction> {
        let state_ref = self.get_or_create_stateful(store_name)?;
        Ok(state_ref.begin_transaction(partition))
    }

    /// Recover state for a single partition by replaying its changelog.
    ///
    /// This is called during rebalance (`on_assign`) to rebuild RocksDB state
    /// from the compacted changelog topic before processing begins.
    ///
    /// # Arguments
    /// * `store_name` - The state store to recover.
    /// * `partition` - The partition being assigned.
    /// * `changelog_topic` - The Kafka changelog topic for this store.
    /// * `recovery_config` - Configuration for the recovery consumer.
    pub async fn recover_partition(
        &self,
        store_name: &str,
        partition: i32,
        changelog_topic: &str,
        recovery_config: &quix_kafka::changelog::ChangelogRecoveryConfig,
    ) -> Result<()> {
        let store = self.open_store_internal(store_name)?;
        let db = Arc::clone(store.inner());

        let mut handler =
            quix_kafka::changelog::RocksDBRecoveryHandler::new(db, partition);

        let recovery = quix_kafka::changelog::ChangelogRecovery::new(recovery_config.clone());

        recovery
            .recover_partition(changelog_topic, partition, &mut handler)
            .await
    }

    /// Recover all open stores for a given partition.
    ///
    /// Called during `on_assign` to replay changelogs for every store
    /// that has changelog enabled.
    pub async fn recover_all_stores_for_partition(
        &self,
        partition: i32,
        recovery_config: &quix_kafka::changelog::ChangelogRecoveryConfig,
    ) -> Result<()> {
        let cc_guard = self.changelog_config.lock().map_err(|e| {
            QuixError::StateStore(format!("changelog_config lock poisoned: {}", e))
        })?;

        let cc = match *cc_guard {
            Some(ref cc) => cc,
            None => {
                debug!("Changelog not enabled — skipping recovery");
                return Ok(());
            }
        };

        let store_names: Vec<String> = {
            let stores = self.stores.lock().map_err(|e| {
                QuixError::StateStore(format!("stores lock poisoned: {}", e))
            })?;
            stores.keys().cloned().collect()
        };

        for store_name in &store_names {
            let topic =
                quix_kafka::changelog::changelog_topic_name(&cc.consumer_group, store_name);
            info!(
                "Recovering store '{}' partition {} from changelog topic '{}'",
                store_name, partition, topic
            );
            self.recover_partition(store_name, partition, &topic, recovery_config)
                .await?;
        }

        Ok(())
    }

    /// Get the RocksDB store for a given store name.
    ///
    /// The caller can use `store.inner()` to access the raw `Arc<rocksdb::DB>`
    /// for constructing recovery handlers.
    pub fn get_store(&self, store_name: &str) -> Result<Arc<RocksDBStore>> {
        self.open_store_internal(store_name)
    }

    /// Flush all open stores (for checkpointing).
    pub fn flush_all(&self) -> Result<()> {
        let stores = self.stores.lock().map_err(|e| {
            QuixError::StateStore(format!("StateStoreManager lock poisoned: {}", e))
        })?;
        for (name, store) in stores.iter() {
            debug!("Flushing store '{}'", name);
            store.flush()?;
        }
        Ok(())
    }

    /// Close all open stores.
    pub fn close_all(&self) -> Result<()> {
        let mut stores = self.stores.lock().map_err(|e| {
            QuixError::StateStore(format!("StateStoreManager lock poisoned: {}", e))
        })?;
        for (name, store) in stores.drain() {
            debug!("Closing store '{}'", name);
            drop(store);
        }
        Ok(())
    }

    /// Number of open stores.
    pub fn store_count(&self) -> usize {
        self.stores.lock().map(|s| s.len()).unwrap_or(0)
    }

    /// Check if a store is open.
    pub fn has_store(&self, store_name: &str) -> bool {
        self.stores
            .lock()
            .map(|s| s.contains_key(store_name))
            .unwrap_or(false)
    }

    /// Whether changelog has been enabled.
    pub fn has_changelog_enabled(&self) -> bool {
        self.changelog_config
            .lock()
            .map(|cc| cc.is_some())
            .unwrap_or(false)
    }

    // ─── Internal ──────────────────────────────────────────────

    fn store_path(&self, store_name: &str) -> PathBuf {
        let safe_name = store_name.replace(['/', '\\', ':', '*', '?', '"', '<', '>', '|'], "_");
        self.state_dir.join(safe_name)
    }

    /// Open RocksDB store if not already open.
    fn open_store_internal(&self, store_name: &str) -> Result<Arc<RocksDBStore>> {
        {
            let stores = self.stores.lock().map_err(|e| {
                QuixError::StateStore(format!("StateStoreManager lock poisoned: {}", e))
            })?;
            if let Some(store) = stores.get(store_name) {
                return Ok(Arc::clone(store));
            }
        }

        let store_path = self.store_path(store_name);
        debug!(
            "Opening RocksDB for store '{}' at {}",
            store_name,
            store_path.display()
        );

        let store = Arc::new(RocksDBStore::open(&store_path, &self.rocksdb_options)?);

        let mut stores = self.stores.lock().map_err(|e| {
            QuixError::StateStore(format!("StateStoreManager lock poisoned: {}", e))
        })?;
        if let Some(existing) = stores.get(store_name) {
            return Ok(Arc::clone(existing));
        }
        stores.insert(store_name.to_string(), Arc::clone(&store));
        info!(
            "State store '{}' opened (approx {} keys, {} MB)",
            store_name,
            store.estimated_key_count(),
            store.estimated_size() / 1024 / 1024
        );
        Ok(store)
    }

    /// Ensure the changelog topic exists for a store.
    ///
    /// Spawns a background task to create the compacted changelog topic.
    /// The topic name is cached immediately so subsequent calls are no-ops,
    /// even if creation hasn't completed yet.
    fn ensure_changelog_topic(
        &self,
        store_name: &str,
        cc: &ChangelogConfig,
    ) -> Result<String> {
        let topic = changelog_topic_name(&cc.consumer_group, store_name);

        // Return cached topic name if already registered
        {
            let topics = self.changelog_topics.lock().map_err(|e| {
                QuixError::StateStore(format!("changelog_topics lock poisoned: {}", e))
            })?;
            if let Some(existing) = topics.get(store_name) {
                return Ok(existing.clone());
            }
        }

        // Cache the topic name immediately
        {
            let mut topics = self.changelog_topics.lock().map_err(|e| {
                QuixError::StateStore(format!("changelog_topics lock poisoned: {}", e))
            })?;
            topics.insert(store_name.to_string(), topic.clone());
        }

        // Spawn background task to create the topic
        let bootstrap = cc.producer.config().bootstrap_servers.clone();
        let topic_clone = topic.clone();
        let num_partitions = cc.num_partitions;
        let store_name_clone = store_name.to_string();

        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(async move {
                    let admin = match TopicAdmin::new(&bootstrap) {
                        Ok(a) => a,
                        Err(e) => {
                            error!("Failed to create admin client for changelog topic '{}': {}", topic_clone, e);
                            return;
                        }
                    };

                    // Check if already exists first
                    match admin.topic_exists(&topic_clone).await {
                        Ok(true) => {
                            debug!("Changelog topic '{}' already exists", topic_clone);
                            return;
                        }
                        Ok(false) => {}
                        Err(e) => {
                            error!("Failed to check existence of changelog topic '{}': {}", topic_clone, e);
                            return;
                        }
                    }

                    let mut extra_config = HashMap::new();
                    extra_config.insert("cleanup.policy".to_string(), "compact".to_string());

                    match admin.create_topic(&topic_clone, num_partitions, 1, Some(&extra_config)).await {
                        Ok(()) => {
                            info!(
                                "Changelog topic '{}' created (compact, {} partitions)",
                                topic_clone, num_partitions
                            );
                        }
                        Err(e) => {
                            // Topic might have been created concurrently — check again
                            match admin.topic_exists(&topic_clone).await {
                                Ok(true) => {
                                    debug!("Changelog topic '{}' already exists (concurrent create)", topic_clone);
                                }
                                _ => {
                                    error!(
                                        "Failed to create changelog topic '{}': {}. Changelog writes for store '{}' will fail until the topic is created.",
                                        topic_clone, e, store_name_clone
                                    );
                                }
                            }
                        }
                    }
                });
            }
            Err(_) => {
                debug!(
                    "No Tokio runtime available — skipping async changelog topic creation for '{}'. Changelog writes will fail until the topic is created.",
                    topic
                );
            }
        }

        Ok(topic)
    }
}

// ─── Tests ─────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn test_get_or_create_returns_same_store() {
        let tmp = TempDir::new().unwrap();
        let manager = StateStoreManager::new(tmp.path());

        let store1 = manager.get_or_create("test_store").unwrap();
        let store2 = manager.get_or_create("test_store").unwrap();

        store1.put(b"hello", b"world").unwrap();
        let val = store2.get(b"hello").unwrap();
        assert_eq!(val, Some(b"world".to_vec()));
    }

    #[test]
    fn test_different_store_names_are_isolated() {
        let tmp = TempDir::new().unwrap();
        let manager = StateStoreManager::new(tmp.path());

        let a = manager.get_or_create("store_a").unwrap();
        let b = manager.get_or_create("store_b").unwrap();

        a.put(b"key", b"value_a").unwrap();
        b.put(b"key", b"value_b").unwrap();

        assert_eq!(a.get(b"key").unwrap(), Some(b"value_a".to_vec()));
        assert_eq!(b.get(b"key").unwrap(), Some(b"value_b".to_vec()));
    }

    #[test]
    fn test_store_count() {
        let tmp = TempDir::new().unwrap();
        let manager = StateStoreManager::new(tmp.path());
        assert_eq!(manager.store_count(), 0);

        manager.get_or_create("a").unwrap();
        assert_eq!(manager.store_count(), 1);
        manager.get_or_create("b").unwrap();
        assert_eq!(manager.store_count(), 2);
    }

    #[test]
    fn test_begin_partition_transaction() {
        let tmp = TempDir::new().unwrap();
        let manager = StateStoreManager::new(tmp.path());

        let mut tx = manager.begin_partition_transaction("test", 0).unwrap();
        tx.set(b"counter".to_vec(), b"42".to_vec());
        assert_eq!(tx.get(b"counter").unwrap(), Some(b"42".to_vec()));
        tx.commit().unwrap();
    }

    #[test]
    fn test_partition_isolation_in_manager() {
        let tmp = TempDir::new().unwrap();
        let manager = StateStoreManager::new(tmp.path());

        let mut tx0 = manager.begin_partition_transaction("p", 0).unwrap();
        tx0.set(b"key".to_vec(), b"zero".to_vec());
        tx0.commit().unwrap();

        let mut tx1 = manager.begin_partition_transaction("p", 1).unwrap();
        tx1.set(b"key".to_vec(), b"one".to_vec());
        tx1.commit().unwrap();

        let tx0_check = manager.begin_partition_transaction("p", 0).unwrap();
        assert_eq!(tx0_check.get(b"key").unwrap(), Some(b"zero".to_vec()));
        tx0_check.commit().unwrap();
    }

    #[test]
    fn test_flush_all_does_not_crash() {
        let tmp = TempDir::new().unwrap();
        let manager = StateStoreManager::new(tmp.path());
        manager.get_or_create("s1").unwrap();
        manager.flush_all().unwrap();
    }

    #[test]
    fn test_has_store() {
        let tmp = TempDir::new().unwrap();
        let manager = StateStoreManager::new(tmp.path());
        assert!(!manager.has_store("unknown"));
        manager.get_or_create("known").unwrap();
        assert!(manager.has_store("known"));
    }

    #[test]
    fn test_state_store_ref_without_changelog() {
        let tmp = TempDir::new().unwrap();
        let manager = StateStoreManager::new(tmp.path());

        let state_ref = manager.get_or_create_stateful("no_cl").unwrap();
        assert!(!state_ref.has_changelog());

        let mut tx = state_ref.begin_transaction(0);
        tx.set(b"x".to_vec(), b"y".to_vec());
        tx.commit().unwrap();

        let tx2 = state_ref.begin_transaction(0);
        assert_eq!(tx2.get(b"x").unwrap(), Some(b"y".to_vec()));
        tx2.commit().unwrap();
    }
}
