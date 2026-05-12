//! Changelog producer and consumer for state persistence.
//!
//! The changelog is a compacted Kafka topic that records every state mutation.
//! During rebalance, a newly assigned partition replays the changelog to
//! reconstruct its RocksDB state.
//!
//! # Key format
//!
//! Changelog keys follow the RocksDB key layout:
//! `{store_name}/{partition}/{key}` → `{value}`
//!
//! Deletions are represented by `None` values (tombstones).

use quix_core::error::{QuixError, Result};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::{Message, TopicPartitionList};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, info, warn};

use crate::producer::KafkaProducer;

// ─── ChangelogProducer ─────────────────────────────────────────

/// Writes state changes to a compacted changelog Kafka topic.
///
/// Every mutation to the state store is also written to the changelog,
/// enabling recovery on rebalance.
///
/// Cheap to clone (wraps `KafkaProducer` which is `Arc`-backed).
#[derive(Clone)]
pub struct ChangelogProducer {
    producer: KafkaProducer,
    topic: String,
    partition: i32,
}

impl ChangelogProducer {
    /// Create a new changelog producer.
    ///
    /// # Arguments
    /// * `producer` - A Kafka producer (can be shared with the output producer).
    /// * `topic` - The changelog topic name (should be compacted).
    /// * `partition` - The partition this changelog is responsible for.
    pub fn new(producer: KafkaProducer, topic: impl Into<String>, partition: i32) -> Self {
        Self {
            producer,
            topic: topic.into(),
            partition,
        }
    }

    /// Write a key-value change to the changelog.
    ///
    /// `value = None` represents a deletion (tombstone). This is critical
    /// for compacted topics to eventually remove the key.
    pub async fn write_change(&self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        match value {
            Some(payload) => {
                self.producer
                    .send(&self.topic, Some(key), payload, None)
                    .await
            }
            None => {
                // Tombstone: write a null payload for log compaction
                self.producer
                    .send(&self.topic, Some(key), b"", None)
                    .await
            }
        }
    }

    /// Write a batch of changes atomically (best-effort) to reduce round-trips.
    pub async fn write_batch(&self, changes: &[(Vec<u8>, Option<Vec<u8>>)]) -> Result<()> {
        for (key, value) in changes {
            self.write_change(key, value.as_deref()).await?;
        }
        Ok(())
    }

    /// Flush outstanding changelog messages.
    pub async fn flush(&self) -> Result<()> {
        self.producer.flush().await.map(|_| ())
    }

    /// The topic this changelog writes to.
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// The partition this changelog handles.
    pub fn partition(&self) -> i32 {
        self.partition
    }
}

// ─── Changelog Recovery Consumer ───────────────────────────────

/// Callback for replaying changelog entries into a state store.
///
/// Implementations write each key-value pair into the target store,
/// typically a RocksDB instance for the assigned partition.
#[async_trait::async_trait]
pub trait ChangelogReplayHandler: Send {
    /// Called for each changelog entry during recovery.
    ///
    /// * `key` - The state key (in RocksDB key format).
    /// * `value` - The state value, or `None` for a tombstone.
    async fn apply_entry(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()>;

    /// Called when recovery is complete for the partition.
    async fn on_recovery_complete(&mut self) -> Result<()>;
}

/// Configuration for changelog recovery.
#[derive(Debug, Clone)]
pub struct ChangelogRecoveryConfig {
    /// Bootstrap servers for the changelog consumer.
    pub bootstrap_servers: String,
    /// Consumer group ID for changelog recovery.
    /// Should be unique per instance to avoid rebalance during recovery.
    pub group_id: String,
    /// Maximum time to wait for each poll during recovery.
    pub poll_timeout: Duration,
    /// Stop recovery after this many consecutive empty polls.
    pub max_empty_polls: usize,
}

impl Default for ChangelogRecoveryConfig {
    fn default() -> Self {
        Self {
            bootstrap_servers: "localhost:9092".to_string(),
            group_id: format!("quix-changelog-recovery-{}", uuid::Uuid::new_v4()),
            poll_timeout: Duration::from_secs(5),
            max_empty_polls: 3,
        }
    }
}

/// Recovers state for a single partition by replaying its changelog topic.
///
/// This is used during `on_assign` to rebuild RocksDB state before
/// starting to process source messages.
pub struct ChangelogRecovery {
    config: ChangelogRecoveryConfig,
}

impl ChangelogRecovery {
    /// Create a new recovery manager.
    pub fn new(config: ChangelogRecoveryConfig) -> Self {
        Self { config }
    }

    /// Replay all entries from a changelog topic into the given handler.
    ///
    /// # Arguments
    /// * `changelog_topic` - The compacted changelog topic to read from.
    /// * `partition` - The specific partition to recover.
    /// * `handler` - Callback that writes each entry to the state store.
    ///
    /// The recovery reads from the beginning of the changelog partition
    /// and replays every entry until reaching the current end.
    pub async fn recover_partition<H: ChangelogReplayHandler>(
        &self,
        changelog_topic: &str,
        partition: i32,
        handler: &mut H,
    ) -> Result<()> {
        let mut client_config = ClientConfig::new();
        client_config
            .set("bootstrap.servers", &self.config.bootstrap_servers)
            .set("group.id", &self.config.group_id)
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .set("enable.partition.eof", "true");

        let consumer: BaseConsumer = client_config
            .create()
            .map_err(|e| QuixError::Kafka(format!("Failed to create changelog recovery consumer: {}", e)))?;

        // Manually assign the partition (bypass consumer group)
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(
            changelog_topic,
            partition,
            rdkafka::Offset::Beginning,
        )
        .map_err(|e| QuixError::Kafka(format!("Failed to set partition offset: {}", e)))?;

        consumer
            .assign(&tpl)
            .map_err(|e| QuixError::Kafka(format!("Failed to assign changelog partition: {}", e)))?;

        info!(
            "Starting changelog recovery: topic={}, partition={}",
            changelog_topic, partition
        );

        let mut entry_count = 0u64;
        let mut empty_polls = 0usize;

        loop {
            match consumer.poll(self.config.poll_timeout) {
                Some(Ok(borrowed)) => {
                    empty_polls = 0;

                    // EOF signals we've caught up to the end of the partition
                    if borrowed.payload().is_none()
                        && borrowed.key().is_none()
                    {
                        debug!(
                            "Changelog recovery caught up (EOF) after {} entries",
                            entry_count
                        );
                        break;
                    }

                    let key: Option<Vec<u8>> = borrowed.key().map(|k: &[u8]| k.to_vec());
                    let value: Option<Vec<u8>> = borrowed.payload().map(|v: &[u8]| v.to_vec());

                    if let Some(ref k) = key {
                        handler.apply_entry(k, value.as_deref()).await?;
                        entry_count += 1;

                        if entry_count % 10000 == 0 {
                            debug!(
                                "Changelog recovery progress: {} entries replayed",
                                entry_count
                            );
                        }
                    }
                }
                Some(Err(e)) => {
                    warn!("Changelog poll error: {}", e);
                    empty_polls += 1;
                }
                None => {
                    empty_polls += 1;
                    if empty_polls >= self.config.max_empty_polls {
                        debug!(
                            "Changelog recovery finished ({} empty polls) after {} entries",
                            empty_polls, entry_count
                        );
                        break;
                    }
                }
            }
        }

        handler.on_recovery_complete().await?;

        info!(
            "Changelog recovery complete: topic={}, partition={}, entries_replayed={}",
            changelog_topic, partition, entry_count
        );

        Ok(())
    }
}

// ─── RocksDB Recovery Handler ──────────────────────────────────

/// A `ChangelogReplayHandler` that writes recovered state directly
/// into a RocksDB store.
///
/// During rebalance recovery, this handler receives each key-value
/// pair from the changelog and writes it into RocksDB. The keys
/// are already in the partition-prefixed format used by
/// `StorePartition` / `PartitionTransaction`.
pub struct RocksDBRecoveryHandler {
    store: Arc<rocksdb::DB>,
    partition: i32,
}

impl RocksDBRecoveryHandler {
    /// Create a handler that writes to the given RocksDB instance.
    ///
    /// * `store` - The RocksDB store to write recovered state into.
    /// * `partition` - The partition being recovered (for logging only;
    ///   the key already contains the partition prefix).
    pub fn new(store: Arc<rocksdb::DB>, partition: i32) -> Self {
        Self { store, partition }
    }
}

#[async_trait::async_trait]
impl ChangelogReplayHandler for RocksDBRecoveryHandler {
    async fn apply_entry(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        match value {
            Some(v) if v.is_empty() => {
                // Empty value = tombstone (deletion)
                self.store
                    .delete(key)
                    .map_err(|e| QuixError::StateStore(format!("Recovery delete: {}", e)))?;
            }
            Some(v) => {
                self.store
                    .put(key, v)
                    .map_err(|e| QuixError::StateStore(format!("Recovery put: {}", e)))?;
            }
            None => {
                // No payload = also a tombstone
                self.store
                    .delete(key)
                    .map_err(|e| QuixError::StateStore(format!("Recovery delete: {}", e)))?;
            }
        }
        Ok(())
    }

    async fn on_recovery_complete(&mut self) -> Result<()> {
        self.store
            .flush()
            .map_err(|e| QuixError::StateStore(format!("Recovery flush: {}", e)))?;
        info!(
            "Changelog recovery flushed to RocksDB (partition {})",
            self.partition
        );
        Ok(())
    }
}

// ─── Helper: Build changelog topic name ────────────────────────

/// Construct the changelog topic name for a given store.
///
/// Convention: `{consumer_group}__{store_name}__changelog`
pub fn changelog_topic_name(consumer_group: &str, store_name: &str) -> String {
    format!("{}__{}__changelog", consumer_group, store_name)
}

// ─── Tests ─────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_changelog_topic_naming() {
        let name = changelog_topic_name("my-group", "my-store");
        assert_eq!(name, "my-group__my-store__changelog");
    }

    #[test]
    fn test_default_recovery_config() {
        let config = ChangelogRecoveryConfig::default();
        assert_eq!(config.bootstrap_servers, "localhost:9092");
        assert_eq!(config.max_empty_polls, 3);
    }
}
