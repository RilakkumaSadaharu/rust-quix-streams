//! Kafka consumer with rebalance support.
//!
//! Wraps `rdkafka::BaseConsumer` to provide per-partition polling
//! with automatic rebalance handling via ConsumerGroup.

use quix_core::error::{QuixError, Result};
use quix_core::types::Message;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerGroupMetadata};
use rdkafka::message::{BorrowedMessage, Headers};
use rdkafka::{ClientConfig, Message as KafkaMessage, TopicPartitionList};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info, warn};

use quix_core::serde::Deserializer;

/// Configuration for a Kafka consumer.
#[derive(Debug, Clone)]
pub struct KafkaConsumerConfig {
    pub bootstrap_servers: String,
    pub group_id: String,
    pub auto_offset_reset: String,
    pub enable_auto_commit: bool,
    pub extra_config: HashMap<String, String>,
    pub poll_timeout: Duration,
}

impl Default for KafkaConsumerConfig {
    fn default() -> Self {
        Self {
            bootstrap_servers: "localhost:9092".to_string(),
            group_id: "quixstreams-default".to_string(),
            auto_offset_reset: "latest".to_string(),
            enable_auto_commit: false,
            extra_config: HashMap::new(),
            poll_timeout: Duration::from_millis(500),
        }
    }
}

/// Callbacks invoked during consumer group rebalance events.
#[async_trait::async_trait]
pub trait RebalanceHandler: Send + Sync {
    async fn on_assign(&self, partitions: Vec<(String, i32)>) -> Result<()>;
    async fn on_revoke(&self, partitions: Vec<(String, i32)>) -> Result<()>;
    async fn on_lost(&self, partitions: Vec<(String, i32)>) -> Result<()>;
}

pub struct NoopRebalanceHandler;

#[async_trait::async_trait]
impl RebalanceHandler for NoopRebalanceHandler {
    async fn on_assign(&self, _: Vec<(String, i32)>) -> Result<()> {
        Ok(())
    }
    async fn on_revoke(&self, _: Vec<(String, i32)>) -> Result<()> {
        Ok(())
    }
    async fn on_lost(&self, _: Vec<(String, i32)>) -> Result<()> {
        Ok(())
    }
}

/// A Kafka consumer using BaseConsumer for reliable rebalance handling.
pub struct KafkaConsumer {
    inner: Arc<BaseConsumer>,
    config: KafkaConsumerConfig,
}

impl KafkaConsumer {
    /// Create a new consumer.
    pub async fn new(config: KafkaConsumerConfig) -> Result<Self> {
        let mut client_config = ClientConfig::new();

        client_config
            .set("bootstrap.servers", &config.bootstrap_servers)
            .set("group.id", &config.group_id)
            .set("auto.offset.reset", &config.auto_offset_reset)
            .set("enable.auto.commit", config.enable_auto_commit.to_string())
            .set("enable.partition.eof", "false")
            .set("partition.assignment.strategy", "range");

        for (key, value) in &config.extra_config {
            client_config.set(key, value);
        }

        let consumer: BaseConsumer = client_config
            .create()
            .map_err(|e| QuixError::Kafka(format!("Failed to create consumer: {}", e)))?;

        Ok(Self {
            inner: Arc::new(consumer),
            config,
        })
    }

    pub fn config(&self) -> &KafkaConsumerConfig {
        &self.config
    }

    pub fn inner(&self) -> &Arc<BaseConsumer> {
        &self.inner
    }

    pub fn group_id(&self) -> &str {
        &self.config.group_id
    }

    /// Subscribe to topics via consumer group.
    /// This triggers the join group protocol on the next poll.
    pub fn subscribe(&self, topics: &[&str]) -> Result<()> {
        let topic_strs: Vec<&str> = topics.to_vec();
        self.inner
            .subscribe(&topic_strs)
            .map_err(|e| QuixError::Kafka(format!("Subscribe failed: {}", e)))?;

        info!(
            "Subscribed to topics {:?} with group '{}'",
            topic_strs, self.config.group_id
        );
        Ok(())
    }

    /// Assign partitions manually (bypasses consumer group).
    pub fn assign(&self, partitions: &[(String, i32)]) -> Result<()> {
        let mut tpl = TopicPartitionList::new();
        for (topic, partition) in partitions {
            tpl.add_partition(topic.as_str(), *partition);
        }
        self.inner
            .assign(&tpl)
            .map_err(|e| QuixError::Kafka(format!("Assign failed: {}", e)))?;
        Ok(())
    }

    /// Poll for a message. This also drives rebalance callbacks.
    ///
    /// Returns `Ok(None)` on timeout.
    pub fn poll(
        &self,
        deserializer: &dyn Deserializer,
    ) -> Result<Option<Message>> {
        let timeout = self.config.poll_timeout;

        match self.inner.poll(timeout) {
            Some(Ok(borrowed)) => {
                let msg = Self::borrowed_to_message(&borrowed, deserializer)?;
                Ok(Some(msg))
            }
            Some(Err(e)) => {
                error!("Kafka poll error: {}", e);
                Err(QuixError::Kafka(e.to_string()))
            }
            None => Ok(None),
        }
    }

    /// Poll for a message, also detecting partition assignment changes.
    ///
    /// This is the preferred method for the main processing loop when
    /// rebalance recovery is needed. It returns any received message
    /// along with a description of what partitions were newly assigned
    /// or revoked since the last call.
    ///
    /// `previous_assignment` is mutated in-place to reflect the current
    /// assignment after this poll.
    pub fn poll_detect_rebalance(
        &self,
        deserializer: &dyn Deserializer,
        previous_assignment: &mut Vec<(String, i32)>,
    ) -> Result<(Option<Message>, PartitionChange)> {
        let msg = self.poll(deserializer)?;
        let current = self.assigned_partitions();

        let change = detect_assignment_changes(&current, previous_assignment);

        if !change.newly_assigned.is_empty() || !change.revoked.is_empty() {
            info!(
                "Partition change detected: +{:?} -{:?} (now {:?})",
                change.newly_assigned, change.revoked, current
            );
        }

        *previous_assignment = current;
        Ok((msg, change))
    }

    /// Poll repeatedly until at least one partition is assigned.
    ///
    /// After `subscribe()`, the consumer group rebalance happens
    /// asynchronously. This method polls to drive the rebalance protocol
    /// and blocks until partitions are assigned (or `max_polls` is reached).
    ///
    /// Returns the initial assignment on success.
    pub fn wait_for_assignment(
        &self,
        deserializer: &dyn Deserializer,
        max_polls: usize,
    ) -> Vec<(String, i32)> {
        for i in 0..max_polls {
            let assigned = self.assigned_partitions();
            if !assigned.is_empty() {
                info!(
                    "Consumer assigned {} partitions after {} poll(s): {:?}",
                    assigned.len(),
                    i,
                    assigned
                );
                return assigned;
            }
            let _ = self.poll(deserializer);
        }
        let assigned = self.assigned_partitions();
        if assigned.is_empty() {
            warn!(
                "Consumer still not assigned any partitions after {} polls",
                max_polls
            );
        }
        assigned
    }

    /// Commit offsets.
    pub fn commit_offsets(&self, offsets: &HashMap<(String, i32), i64>) -> Result<()> {
        let mut tpl = TopicPartitionList::new();
        for ((topic, partition), offset) in offsets {
            tpl.add_partition_offset(
                topic.as_str(),
                *partition,
                rdkafka::Offset::Offset(*offset),
            )
            .map_err(|e| QuixError::Kafka(format!("Failed to add offset: {}", e)))?;
        }

        self.inner
            .commit(&tpl, CommitMode::Async)
            .map_err(|e| QuixError::Kafka(format!("Commit failed: {}", e)))?;

        debug!("Committed offsets: {:?}", offsets);
        Ok(())
    }

    /// Get assigned partitions.
    pub fn assigned_partitions(&self) -> Vec<(String, i32)> {
        self.inner
            .assignment()
            .map(|tpl| {
                tpl.elements()
                    .iter()
                    .map(|e| (e.topic().to_string(), e.partition()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Get the consumer group metadata for transactional offset commits.
    ///
    /// Returns `None` if the consumer has not yet joined a group or
    /// if no partitions are assigned.
    pub fn group_metadata(&self) -> Option<ConsumerGroupMetadata> {
        self.inner.group_metadata()
    }

    fn borrowed_to_message(
        msg: &BorrowedMessage<'_>,
        deserializer: &dyn Deserializer,
    ) -> Result<Message> {
        let key = msg.key().map(|k| k.to_vec());
        let payload = msg.payload();
        let value = deserializer.deserialize(payload)?;
        let timestamp = msg.timestamp().to_millis();

        let mut headers = HashMap::new();
        if let Some(hdrs) = msg.headers() {
            for h in hdrs.iter() {
                headers.insert(h.key.to_string(), h.value.unwrap_or(b"").to_vec());
            }
        }

        Ok(Message {
            key,
            value,
            timestamp,
            headers,
            topic: msg.topic().to_string(),
            partition: msg.partition(),
            offset: msg.offset(),
        })
    }
}

// ─── Partition Change Detection ───────────────────────────────

/// Describes partition assignment changes between two polls.
#[derive(Debug, Clone, Default)]
pub struct PartitionChange {
    /// Partitions that were assigned since the last poll.
    pub newly_assigned: Vec<(String, i32)>,
    /// Partitions that were revoked since the last poll.
    pub revoked: Vec<(String, i32)>,
}

impl PartitionChange {
    /// Whether any change occurred.
    pub fn is_empty(&self) -> bool {
        self.newly_assigned.is_empty() && self.revoked.is_empty()
    }
}

/// Compare current and previous partition assignments.
///
/// Returns newly assigned and revoked partitions.
pub fn detect_assignment_changes(
    current: &[(String, i32)],
    previous: &[(String, i32)],
) -> PartitionChange {
    let prev_set: HashSet<&(String, i32)> = previous.iter().collect();
    let curr_set: HashSet<&(String, i32)> = current.iter().collect();

    let newly_assigned: Vec<_> = current
        .iter()
        .filter(|p| !prev_set.contains(p))
        .cloned()
        .collect();

    let revoked: Vec<_> = previous
        .iter()
        .filter(|p| !curr_set.contains(p))
        .cloned()
        .collect();

    PartitionChange {
        newly_assigned,
        revoked,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_defaults() {
        let config = KafkaConsumerConfig::default();
        assert_eq!(config.bootstrap_servers, "localhost:9092");
        assert_eq!(config.group_id, "quixstreams-default");
    }

    #[tokio::test]
    async fn test_noop_rebalance_handler() {
        let handler = NoopRebalanceHandler;
        assert!(handler.on_assign(vec![]).await.is_ok());
    }
}
