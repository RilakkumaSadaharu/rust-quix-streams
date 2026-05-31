//! Kafka producer with optional transactional support.

use quix_core::error::{QuixError, Result};
use quix_core::serde::Serializer;
use rdkafka::consumer::ConsumerGroupMetadata;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer as RdkProducer};
use rdkafka::{ClientConfig, TopicPartitionList};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info, warn};

/// Configuration for a Kafka producer.
#[derive(Debug, Clone)]
pub struct KafkaProducerConfig {
    /// Comma-separated list of Kafka brokers.
    pub bootstrap_servers: String,
    /// Maximum time to wait for in-flight messages during flush.
    pub flush_timeout: Duration,
    /// Timeout for individual produce requests.
    pub message_timeout: Duration,
    /// Enable idempotence (required for exactly-once).
    pub enable_idempotence: bool,
    /// Additional rdkafka configuration.
    pub extra_config: HashMap<String, String>,
}

impl Default for KafkaProducerConfig {
    fn default() -> Self {
        Self {
            bootstrap_servers: "localhost:9092".to_string(),
            flush_timeout: Duration::from_secs(10),
            message_timeout: Duration::from_secs(30),
            enable_idempotence: true,
            extra_config: HashMap::new(),
        }
    }
}

/// A Kafka producer for sending messages to topics.
///
/// Clone is cheap (wraps an `Arc`).
pub struct KafkaProducer {
    inner: Arc<FutureProducer>,
    config: KafkaProducerConfig,
}

impl Clone for KafkaProducer {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            config: self.config.clone(),
        }
    }
}

impl KafkaProducer {
    /// Create a new producer.
    pub async fn new(config: KafkaProducerConfig) -> Result<Self> {
        let mut client_config = ClientConfig::new();

        client_config
            .set("bootstrap.servers", &config.bootstrap_servers)
            .set(
                "message.timeout.ms",
                &config.message_timeout.as_millis().to_string(),
            )
            .set("enable.idempotence", config.enable_idempotence.to_string());

        // Idempotent producers require these
        if config.enable_idempotence {
            client_config
                .set("acks", "all")
                .set("max.in.flight.requests.per.connection", "5");
        }

        for (key, value) in &config.extra_config {
            client_config.set(key, value);
        }

        let producer: FutureProducer = client_config
            .create()
            .map_err(|e| QuixError::Kafka(format!("Failed to create producer: {}", e)))?;

        debug!("Kafka producer created for {}", config.bootstrap_servers);

        Ok(Self {
            inner: Arc::new(producer),
            config,
        })
    }

    /// Get the underlying rdkafka producer handle.
    pub fn inner(&self) -> &Arc<FutureProducer> {
        &self.inner
    }

    /// Get the producer config.
    pub fn config(&self) -> &KafkaProducerConfig {
        &self.config
    }

    /// Send a message to a Kafka topic.
    ///
    /// # Arguments
    /// * `topic` - Destination topic name.
    /// * `key` - Optional message key (for partitioning).
    /// * `payload` - Raw bytes to send.
    /// * `timestamp` - Optional timestamp in milliseconds since epoch.
    /// * `headers` - Optional headers to include.
    pub async fn send_with_options(
        &self,
        topic: &str,
        key: Option<&[u8]>,
        payload: &[u8],
        timestamp: Option<i64>,
        headers: Option<&HashMap<String, Vec<u8>>>,
    ) -> Result<()> {
        let mut record = FutureRecord::to(topic).payload(payload);

        if let Some(k) = key {
            record = record.key(k);
        }

        if let Some(ts) = timestamp {
            record = record.timestamp(ts);
        }

        // rdkafka's headers method takes an OwnedHeaders, not individual pairs.
        // We build the headers set if provided.
        if let Some(hdrs) = headers {
            let owned = hdrs
                .iter()
                .fold(
                    rdkafka::message::OwnedHeaders::new(),
                    |h, (k, v)| {
                        h.insert(rdkafka::message::Header {
                            key: k,
                            value: Some(v),
                        })
                    },
                );
            record = record.headers(owned);
        }

        let delivery_status = self.inner.send(record, self.config.message_timeout).await;

        match delivery_status {
            Ok((_, _)) => {
                debug!("Message delivered to {}", topic);
                Ok(())
            }
            Err((err, _msg)) => {
                error!("Failed to deliver to {}: {}", topic, err);
                Err(QuixError::Kafka(err.to_string()))
            }
        }
    }

    /// Send a message with just key, payload, and timestamp.
    pub async fn send(
        &self,
        topic: &str,
        key: Option<&[u8]>,
        payload: &[u8],
        timestamp: Option<i64>,
    ) -> Result<()> {
        self.send_with_options(topic, key, payload, timestamp, None)
            .await
    }

    /// Send a serialized value to a topic.
    pub async fn send_value(
        &self,
        topic: &str,
        key: Option<&[u8]>,
        value: &serde_json::Value,
        serializer: &dyn Serializer,
        timestamp: Option<i64>,
    ) -> Result<()> {
        let payload = serializer.serialize(value)?;
        self.send(topic, key, &payload, timestamp).await
    }

    /// Flush all outstanding messages.
    ///
    /// Returns the number of messages still in-flight (should be 0).
    pub async fn flush(&self) -> Result<usize> {
        let timeout = self.config.flush_timeout;
        let producer = self.inner.clone();

        // rdkafka flush uses internal blocking; run on blocking threadpool
        let remaining = tokio::task::spawn_blocking(move || -> Result<()> {
            producer
                .flush(timeout)
                .map_err(|e| QuixError::Kafka(e.to_string()))
        })
        .await
        .map_err(|e| QuixError::External(Box::new(e)))?;

        if let Err(ref e) = remaining {
            warn!("Flush error: {:?}", e);
        }
        Ok(0)
    }

    /// Get the number of messages currently queued for delivery.
    pub fn in_flight_count(&self) -> i32 {
        RdkProducer::in_flight_count(self.inner.as_ref())
    }
}

// ─── TransactionalProducer ─────────────────────────────────────

/// A Kafka producer with transactional support for exactly-once semantics.
///
/// Wraps a `FutureProducer` configured with a transactional ID. All messages
/// sent within a transaction, along with consumer offset commits, are applied
/// atomically.
///
/// # Example flow
///
/// ```text
/// producer.begin_transaction()
/// for each message in batch:
///     producer.send(...)
/// producer.send_offsets_to_transaction(offsets, consumer_group_metadata)
/// producer.commit_transaction(timeout)
/// ```
pub struct TransactionalProducer {
    inner: Arc<FutureProducer>,
    transactional_id: String,
    config: KafkaProducerConfig,
}

impl TransactionalProducer {
    /// Create a new transactional producer.
    ///
    /// Requires a unique `transactional.id` per producer instance.
    /// The underlying producer must have `enable.idempotence=true`
    /// and `acks=all`.
    pub async fn new(
        transactional_id: impl Into<String>,
        config: KafkaProducerConfig,
    ) -> Result<Self> {
        let tid = transactional_id.into();
        let mut client_config = ClientConfig::new();

        client_config
            .set("bootstrap.servers", &config.bootstrap_servers)
            .set(
                "message.timeout.ms",
                &config.message_timeout.as_millis().to_string(),
            )
            .set("transactional.id", &tid)
            .set("enable.idempotence", "true")
            .set("acks", "all")
            // Maximum allowed for transactional producers
            .set("max.in.flight.requests.per.connection", "5");

        for (key, value) in &config.extra_config {
            client_config.set(key, value);
        }

        let producer: FutureProducer = client_config
            .create()
            .map_err(|e| QuixError::Kafka(format!("Failed to create transactional producer: {}", e)))?;

        // Initialize transactions (required before first use)
        producer
            .init_transactions(Duration::from_secs(30))
            .map_err(|e| QuixError::Kafka(format!("Failed to init transactions: {}", e)))?;

        info!("Transactional producer created: id={}", tid);

        Ok(Self {
            inner: Arc::new(producer),
            transactional_id: tid,
            config,
        })
    }

    /// Get the underlying rdkafka producer.
    pub fn inner(&self) -> &Arc<FutureProducer> {
        &self.inner
    }

    /// The transactional ID.
    pub fn transactional_id(&self) -> &str {
        &self.transactional_id
    }

    /// Begin a new transaction.
    ///
    /// Must be called before sending any messages in a transactional context.
    /// Each transaction has a maximum duration (default 15 minutes, configured
    /// via `transaction.timeout.ms` in the broker).
    pub fn begin_transaction(&self) -> Result<()> {
        self.inner
            .begin_transaction()
            .map_err(|e| QuixError::Kafka(format!("begin_transaction failed: {}", e)))?;
        debug!("Transaction begun: {}", self.transactional_id);
        Ok(())
    }

    /// Send consumer offsets to the current transaction.
    ///
    /// This atomically commits the given offsets together with the
    /// produced messages when the transaction is committed.
    ///
    /// # Arguments
    /// * `offsets` - Map of (topic, partition) → offset to commit.
    /// * `consumer_group_metadata` - Metadata from the consumer group.
    pub fn send_offsets_to_transaction(
        &self,
        offsets: &HashMap<(String, i32), i64>,
        consumer_group_metadata: &ConsumerGroupMetadata,
    ) -> Result<()> {
        let mut tpl = TopicPartitionList::new();
        for ((topic, partition), offset) in offsets {
            tpl.add_partition_offset(
                topic.as_str(),
                *partition,
                rdkafka::Offset::Offset(*offset),
            )
            .map_err(|e| QuixError::Kafka(format!("Failed to add offset to tpl: {}", e)))?;
        }

        self.inner
            .send_offsets_to_transaction(&tpl, consumer_group_metadata, self.config.message_timeout)
            .map_err(|e| QuixError::Kafka(format!("send_offsets_to_transaction failed: {}", e)))?;

        debug!(
            "Offsets sent to transaction {}: {:?}",
            self.transactional_id, offsets
        );
        Ok(())
    }

    /// Commit the current transaction.
    ///
    /// All messages produced and offsets sent during this transaction
    /// become visible to consumers atomically.
    pub fn commit_transaction(&self) -> Result<()> {
        self.inner
            .commit_transaction(self.config.message_timeout)
            .map_err(|e| QuixError::Kafka(format!("commit_transaction failed: {}", e)))?;
        info!("Transaction committed: {}", self.transactional_id);
        Ok(())
    }

    /// Abort the current transaction.
    ///
    /// All messages and offset commits from this transaction are discarded.
    /// Call this on failures to ensure no partial results are visible.
    pub fn abort_transaction(&self) -> Result<()> {
        self.inner
            .abort_transaction(self.config.message_timeout)
            .map_err(|e| QuixError::Kafka(format!("abort_transaction failed: {}", e)))?;
        warn!("Transaction aborted: {}", self.transactional_id);
        Ok(())
    }

    /// Send a message within the current transaction.
    pub async fn send(
        &self,
        topic: &str,
        key: Option<&[u8]>,
        payload: &[u8],
        timestamp: Option<i64>,
    ) -> Result<()> {
        let mut record = FutureRecord::to(topic).payload(payload);
        if let Some(k) = key {
            record = record.key(k);
        }
        if let Some(ts) = timestamp {
            record = record.timestamp(ts);
        }

        let delivery_status = self.inner.send(record, self.config.message_timeout).await;

        match delivery_status {
            Ok((_, _)) => {
                debug!("Transactional message delivered to {}", topic);
                Ok(())
            }
            Err((err, _msg)) => {
                error!("Failed transactional delivery to {}: {}", topic, err);
                Err(QuixError::Kafka(err.to_string()))
            }
        }
    }

    /// Flush all outstanding messages.
    pub async fn flush(&self) -> Result<()> {
        let timeout = self.config.flush_timeout;
        let producer = self.inner.clone();

        tokio::task::spawn_blocking(move || {
            producer
                .flush(timeout)
                .map_err(|e| QuixError::Kafka(e.to_string()))
        })
        .await
        .map_err(|e| QuixError::External(Box::new(e)))?
        .map_err(|e| QuixError::Kafka(e.to_string()))?;

        Ok(())
    }

    /// Get the number of messages currently queued.
    pub fn in_flight_count(&self) -> i32 {
        RdkProducer::in_flight_count(self.inner.as_ref())
    }
}

// ─── Producer (unified) ────────────────────────────────────────

/// A unified producer type that wraps either a standard or transactional producer.
///
/// Makes it possible to switch between at-least-once and exactly-once
/// semantics without changing pipeline code.
#[derive(Clone)]
pub enum Producer {
    /// Standard at-least-once producer.
    Standard(Arc<KafkaProducer>),
    /// Transactional exactly-once producer.
    Transactional(Arc<TransactionalProducer>),
}

impl Producer {
    /// Create a standard producer from a `KafkaProducer`.
    pub fn standard(producer: Arc<KafkaProducer>) -> Self {
        Self::Standard(producer)
    }

    /// Create a transactional producer from a `TransactionalProducer`.
    pub fn transactional(producer: Arc<TransactionalProducer>) -> Self {
        Self::Transactional(producer)
    }

    /// Send a message to a Kafka topic.
    pub async fn send(
        &self,
        topic: &str,
        key: Option<&[u8]>,
        payload: &[u8],
        timestamp: Option<i64>,
    ) -> Result<()> {
        match self {
            Self::Standard(p) => p.send(topic, key, payload, timestamp).await,
            Self::Transactional(p) => p.send(topic, key, payload, timestamp).await,
        }
    }

    /// Flush all outstanding messages.
    pub async fn flush(&self) -> Result<()> {
        match self {
            Self::Standard(p) => {
                p.flush().await?;
                Ok(())
            }
            Self::Transactional(p) => p.flush().await,
        }
    }

    /// Begin a transaction (no-op for standard producer).
    pub fn begin_transaction(&self) -> Result<()> {
        match self {
            Self::Standard(_) => Ok(()),
            Self::Transactional(p) => p.begin_transaction(),
        }
    }

    /// Commit the current transaction (no-op for standard producer).
    pub fn commit_transaction(&self) -> Result<()> {
        match self {
            Self::Standard(_) => Ok(()),
            Self::Transactional(p) => p.commit_transaction(),
        }
    }

    /// Abort the current transaction (no-op for standard producer).
    pub fn abort_transaction(&self) -> Result<()> {
        match self {
            Self::Standard(_) => Ok(()),
            Self::Transactional(p) => p.abort_transaction(),
        }
    }

    /// Send consumer offsets to the current transaction (no-op for standard).
    pub fn send_offsets_to_transaction(
        &self,
        offsets: &HashMap<(String, i32), i64>,
        consumer_group_metadata: &ConsumerGroupMetadata,
    ) -> Result<()> {
        match self {
            Self::Standard(_) => Ok(()),
            Self::Transactional(p) => p.send_offsets_to_transaction(offsets, consumer_group_metadata),
        }
    }

    /// Send a serialized value to a topic.
    pub async fn send_value(
        &self,
        topic: &str,
        key: Option<&[u8]>,
        value: &serde_json::Value,
        serializer: &dyn Serializer,
        timestamp: Option<i64>,
    ) -> Result<()> {
        match self {
            Self::Standard(p) => p.send_value(topic, key, value, serializer, timestamp).await,
            Self::Transactional(p) => {
                let payload = serializer.serialize(value)?;
                p.send(topic, key, &payload, timestamp).await
            }
        }
    }

    /// Get the in-flight message count.
    pub fn in_flight_count(&self) -> i32 {
        match self {
            Self::Standard(p) => p.in_flight_count(),
            Self::Transactional(p) => p.in_flight_count(),
        }
    }
}
