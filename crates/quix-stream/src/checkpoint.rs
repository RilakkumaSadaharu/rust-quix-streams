//! Checkpoint — offset tracking and periodic commit.
//!
//! Accumulates processed offsets and commits them to Kafka when either
//! a time interval or message count threshold is reached.
//!
//! In future phases, checkpoint will also flush state store transactions
//! and support Exactly-Once via `TransactionalProducer`.

use quix_core::error::Result;
use quix_kafka::consumer::KafkaConsumer;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tracing::{debug, warn};

/// Manages offset tracking and periodic Kafka commits.
///
/// # Usage
///
/// ```ignore
/// let mut cp = Checkpoint::new(commit_interval, commit_every);
///
/// // In processing loop:
/// cp.store_offset("my-topic", 0, 42);
///
/// if cp.expired() {
///     cp.commit(&consumer).await?;
/// }
/// ```
pub struct Checkpoint {
    /// Minimum time between commits.
    commit_interval: Duration,
    /// Commit after processing this many messages (0 = disabled).
    commit_every: usize,
    /// When this checkpoint was created / last reset.
    created_at: Instant,
    /// Accumulated offsets: (topic, partition) → next offset to commit.
    offsets: HashMap<(String, i32), i64>,
    /// Total number of messages processed since last commit.
    total_processed: usize,
    /// Total number of commits performed (for observability).
    commits_performed: u64,
}

impl Checkpoint {
    /// Create a new checkpoint tracker.
    ///
    /// * `commit_interval` — commit at least this often.
    /// * `commit_every` — also commit after this many messages (0 = count disabled).
    pub fn new(commit_interval: Duration, commit_every: usize) -> Self {
        debug!(
            "Checkpoint created: interval={:?}, every={} msgs",
            commit_interval, commit_every
        );
        Self {
            commit_interval,
            commit_every,
            created_at: Instant::now(),
            offsets: HashMap::new(),
            total_processed: 0,
            commits_performed: 0,
        }
    }

    /// Record a processed offset.
    ///
    /// Stores offset + 1 because Kafka commit offset is the *next* expected offset.
    /// Multiple calls for the same partition keep the maximum offset.
    pub fn store_offset(&mut self, topic: &str, partition: i32, offset: i64) {
        let key = (topic.to_string(), partition);
        let next_offset = offset + 1;
        self.offsets
            .entry(key)
            .and_modify(|existing| {
                if next_offset > *existing {
                    *existing = next_offset;
                }
            })
            .or_insert(next_offset);
        self.total_processed += 1;
    }

    /// Record a batch of offsets from a message.
    ///
    /// Convenience method that extracts topic/partition/offset from a `Message`.
    pub fn store_message_offset(&mut self, topic: &str, partition: i32, offset: i64) {
        self.store_offset(topic, partition, offset);
    }

    /// Check whether a commit is due.
    ///
    /// Returns `true` if either:
    /// - The commit interval has elapsed AND we have offsets to commit.
    /// - We've processed `commit_every` messages (if > 0).
    pub fn expired(&self) -> bool {
        if self.offsets.is_empty() {
            return false;
        }

        if self.commit_every > 0 && self.total_processed >= self.commit_every {
            return true;
        }

        self.created_at.elapsed() >= self.commit_interval
    }

    /// Check whether no offsets have been stored yet.
    pub fn empty(&self) -> bool {
        self.offsets.is_empty()
    }

    /// Number of partition-offset pairs stored.
    pub fn partition_count(&self) -> usize {
        self.offsets.len()
    }

    /// Total messages processed since last commit.
    pub fn total_processed(&self) -> usize {
        self.total_processed
    }

    /// Total commits performed over the lifetime.
    pub fn commits_performed(&self) -> u64 {
        self.commits_performed
    }

    /// Commit accumulated offsets to Kafka.
    ///
    /// After a successful commit, the checkpoint resets (clears offsets,
    /// resets the timer and counter).
    pub fn commit(&mut self, consumer: &KafkaConsumer) -> Result<()> {
        if self.offsets.is_empty() {
            debug!("Checkpoint commit skipped: no offsets to commit");
            return Ok(());
        }

        let count = self.offsets.len();
        debug!(
            "Committing {} partition offsets ({} msgs processed)",
            count, self.total_processed
        );

        consumer.commit_offsets(&self.offsets)?;

        self.commits_performed += 1;
        self.reset();

        debug!("Checkpoint committed (#{})", self.commits_performed);
        Ok(())
    }

    /// Attempt to commit, logging a warning on failure (non-fatal).
    pub fn commit_or_warn(&mut self, consumer: &KafkaConsumer) {
        if let Err(e) = self.commit(consumer) {
            warn!("Offset commit failed (non-fatal): {}", e);
        }
    }

    /// Reset checkpoint state (clear offsets, reset timer and counter).
    pub fn reset(&mut self) {
        self.offsets.clear();
        self.total_processed = 0;
        self.created_at = Instant::now();
    }

    /// Close the checkpoint without committing.
    ///
    /// Called on shutdown when we want to discard partial progress.
    pub fn close(&mut self) {
        debug!(
            "Checkpoint closed ({} uncommitted offsets, {} msgs)",
            self.offsets.len(),
            self.total_processed
        );
        self.reset();
    }

    /// Get a snapshot of the current offsets (for testing/inspection).
    pub fn offsets_snapshot(&self) -> &HashMap<(String, i32), i64> {
        &self.offsets
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_store_offset_keeps_max() {
        let mut cp = Checkpoint::new(Duration::from_secs(10), 0);
        cp.store_offset("t", 0, 5);
        cp.store_offset("t", 0, 3);
        cp.store_offset("t", 0, 10);
        assert_eq!(cp.offsets.get(&("t".into(), 0)), Some(&11)); // offset + 1
    }

    #[test]
    fn test_empty_no_expire() {
        let cp = Checkpoint::new(Duration::from_secs(10), 0);
        assert!(!cp.expired());
        assert!(cp.empty());
    }

    #[test]
    fn test_count_based_expiry() {
        let mut cp = Checkpoint::new(Duration::from_secs(3600), 3);
        cp.store_offset("t", 0, 0);
        assert!(!cp.expired());
        cp.store_offset("t", 0, 1);
        assert!(!cp.expired());
        cp.store_offset("t", 0, 2);
        assert!(cp.expired());
        assert_eq!(cp.total_processed(), 3);
    }

    #[test]
    fn test_time_based_expiry() {
        let mut cp = Checkpoint::new(Duration::from_millis(1), 0);
        cp.store_offset("t", 0, 0);
        assert!(!cp.expired());
        std::thread::sleep(Duration::from_millis(5));
        assert!(cp.expired());
    }

    #[test]
    fn test_reset_after_empty() {
        let mut cp = Checkpoint::new(Duration::from_secs(10), 0);
        cp.store_offset("t", 0, 5);
        cp.reset();
        assert!(cp.empty());
        assert_eq!(cp.total_processed(), 0);
    }
}
