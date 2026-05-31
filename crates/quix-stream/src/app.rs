//! `Application` — the main entry point for building and running streaming pipelines.
//!
//! The application manages Kafka consumer/producer lifecycle, topic registration,
//! pipeline assembly, and the main processing loop.

use quix_core::error::{QuixError, Result};
use quix_core::types::{ProcessingGuarantee, Topic};
use quix_kafka::consumer::{KafkaConsumer, KafkaConsumerConfig};
use quix_kafka::producer::{KafkaProducer, KafkaProducerConfig, Producer, TransactionalProducer};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info, warn};

use crate::checkpoint::Checkpoint;
use crate::dataframe::StreamingDataFrame;
use crate::pipeline::Pipeline;
use crate::state_store::{ChangelogConfig, StateStoreManager, StateStoreRef};
use crate::typed_dataframe::TypedDataFrame;
use quix_core::types::MessageValue;

// ─── ApplicationConfig ─────────────────────────────────────────

/// Configuration for a Quix Streams application.
#[derive(Debug, Clone)]
pub struct ApplicationConfig {
    /// Comma-separated list of Kafka broker addresses.
    pub broker_address: String,
    /// Kafka consumer group ID. All instances with the same group ID
    /// form a consumer group and share partitions.
    pub consumer_group: String,
    /// Auto offset reset policy: "earliest" or "latest".
    pub auto_offset_reset: String,
    /// Interval between offset commits.
    pub commit_interval: Duration,
    /// Processing guarantee level.
    pub processing_guarantee: ProcessingGuarantee,
    /// Directory for local state storage (RocksDB).
    pub state_dir: PathBuf,
    /// Whether to write state changes to Kafka changelog topics.
    /// Enables state recovery on rebalance (other instances can
    /// rebuild state from the changelog).
    pub use_changelog_topics: bool,
    /// Additional Kafka consumer configuration.
    pub extra_consumer_config: HashMap<String, String>,
    /// Additional Kafka producer configuration.
    pub extra_producer_config: HashMap<String, String>,
    /// Port for the Prometheus metrics HTTP endpoint.
    /// 0 = disabled. Default: 9090.
    pub metrics_port: u16,
}

impl Default for ApplicationConfig {
    fn default() -> Self {
        Self {
            broker_address: "localhost:9092".to_string(),
            consumer_group: "quixstreams-default".to_string(),
            auto_offset_reset: "latest".to_string(),
            commit_interval: Duration::from_secs(5),
            processing_guarantee: ProcessingGuarantee::AtLeastOnce,
            state_dir: PathBuf::from("/tmp/quix-state"),
            use_changelog_topics: false,
            extra_consumer_config: HashMap::new(),
            extra_producer_config: HashMap::new(),
            metrics_port: 9090,
        }
    }
}

// ─── Application ───────────────────────────────────────────────

/// The main application runner.
///
/// Manages topic registration, pipeline construction, state stores,
/// and the Kafka consume → process → produce loop.
pub struct Application {
    config: ApplicationConfig,
    /// Registered topics (by name).
    topics: HashMap<String, Topic>,
    /// Assembled pipelines ready for execution.
    pub pipelines: Vec<Pipeline>,
    /// Shared Kafka producer (created lazily).
    producer: Option<Arc<Producer>>,
    /// Manager for RocksDB state stores.
    pub state_store_manager: Arc<StateStoreManager>,
    /// Running flag for graceful shutdown.
    running: Arc<AtomicBool>,
}

impl Application {
    /// Create a new application with the given configuration.
    pub fn new(config: ApplicationConfig) -> Result<Self> {
        // Ensure state directory exists
        if !config.state_dir.exists() {
            std::fs::create_dir_all(&config.state_dir)
                .map_err(|e| QuixError::Config(format!("Cannot create state dir: {}", e)))?;
        }

        info!(
            "Application created: brokers={}, group={}",
            config.broker_address, config.consumer_group
        );

        let state_dir = config.state_dir.clone();

        Ok(Self {
            config,
            topics: HashMap::new(),
            pipelines: Vec::new(),
            producer: None,
            state_store_manager: Arc::new(StateStoreManager::new(state_dir)),
            running: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Register (or retrieve) a Kafka topic.
    ///
    /// The returned `Topic` handle is used with `dataframe()` and `to_topic()`.
    pub fn topic(&mut self, name: impl Into<String>) -> Topic {
        let name = name.into();
        self.topics
            .entry(name.clone())
            .or_insert_with(|| Topic::new(name))
            .clone()
    }

    /// Create a `StreamingDataFrame` from a source topic.
    ///
    /// The source topic must have been registered via `app.topic()`.
    ///
    /// # Example
    /// ```ignore
    /// let input = app.topic("sensor-readings");
    /// app.dataframe(&input)
    ///     .filter(|v| v["temp"].as_f64().unwrap() > 100.0)
    ///     .to_topic(&app.topic("alerts"), producer)?;
    /// ```
    pub fn dataframe(&mut self, topic: &Topic) -> StreamingDataFrame {
        // Ensure the topic exists in our registry
        let name = &topic.config.name;
        self.topics
            .entry(name.clone())
            .or_insert_with(|| topic.clone());

        StreamingDataFrame::new(topic.clone())
    }

    /// Create a strongly-typed `TypedDataFrame<T>` from a source topic.
    ///
    /// This provides compile-time type safety and better performance
    /// compared to the dynamic `StreamingDataFrame`.
    ///
    /// # Type Parameters
    /// * `T` - The message value type. Must implement `MessageValue`
    ///   (automatically implemented for any `serde::Serialize + Deserialize` type).
    ///
    /// # Example
    /// ```ignore
    /// use serde::{Serialize, Deserialize};
    ///
    /// #[derive(Debug, Clone, Serialize, Deserialize)]
    /// struct SensorReading {
    ///     sensor_id: String,
    ///     temperature: f64,
    ///     timestamp: i64,
    /// }
    ///
    /// let input = app.topic("sensor-readings");
    /// app.typed_dataframe::<SensorReading>(&input)
    ///     .filter(|r| r.temperature > 100.0)
    ///     .to_topic("alerts");
    /// ```
    pub fn typed_dataframe<T: MessageValue + std::fmt::Debug>(&mut self, topic: &Topic) -> TypedDataFrame<T> {
        // Ensure the topic exists in our registry
        let name = &topic.config.name;
        self.topics
            .entry(name.clone())
            .or_insert_with(|| topic.clone());

        TypedDataFrame::new(&topic.config.name)
    }

    /// Get or create the shared Kafka producer.
    ///
    /// The producer is lazily created on first use. If changelog topics
    /// are enabled, they will be wired up when the producer is first created.
    ///
    /// When `processing_guarantee` is `ExactlyOnce`, a `TransactionalProducer`
    /// is created instead of a standard producer.
    pub async fn producer(&mut self) -> Result<Arc<Producer>> {
        if let Some(ref p) = self.producer {
            return Ok(Arc::clone(p));
        }

        let producer_config = KafkaProducerConfig {
            bootstrap_servers: self.config.broker_address.clone(),
            extra_config: self.config.extra_producer_config.clone(),
            ..Default::default()
        };

        let producer = match self.config.processing_guarantee {
            ProcessingGuarantee::ExactlyOnce => {
                let transactional_id = format!(
                    "{}-{}",
                    self.config.consumer_group,
                    uuid::Uuid::new_v4()
                );
                info!("Creating transactional producer: id={}", transactional_id);
                let txn = TransactionalProducer::new(transactional_id, producer_config.clone()).await?;
                Producer::Transactional(Arc::new(txn))
            }
            ProcessingGuarantee::AtLeastOnce => {
                let prod = KafkaProducer::new(producer_config.clone()).await?;
                Producer::Standard(Arc::new(prod))
            }
        };

        let arc = Arc::new(producer);

        // Wire changelog if enabled
        // Note: In ExactlyOnce mode, changelog producer uses a separate standard producer.
        if self.config.use_changelog_topics {
            // Changelog uses a dedicated non-transactional producer for fire-and-forget writes
            let changelog_producer = match &*arc {
                Producer::Standard(p) => Arc::clone(p),
                Producer::Transactional(_) => {
                    // Create a separate standard producer for changelog
                    Arc::new(KafkaProducer::new(producer_config.clone()).await?)
                }
            };
            self.state_store_manager.enable_changelog(ChangelogConfig::new(
                changelog_producer,
                &self.config.consumer_group,
            ));
        }

        self.producer = Some(Arc::clone(&arc));
        Ok(arc)
    }

    /// Get or create a state store handle for stateful operations.
    ///
    /// Each distinct `store_name` gets its own RocksDB instance under
    /// `{state_dir}/{store_name}`. If changelog is enabled, a compacted
    /// Kafka topic is also created for state recovery.
    ///
    /// # Example
    /// ```ignore
    /// let store = app.state_store("my_counter")?;
    /// app.dataframe(&input)
    ///     .map_stateful(store, |value, tx| { ... })
    ///     .print()?;
    /// ```
    pub fn state_store(&self, store_name: &str) -> Result<StateStoreRef> {
        self.state_store_manager.get_or_create_stateful(store_name)
    }

    /// Register a pipeline for execution.
    ///
    /// Called internally when a `StreamingDataFrame` is finalized.
    pub fn add_pipeline(&mut self, pipeline: Pipeline) {
        info!(
            "Pipeline registered: source={}, operators={}",
            pipeline.source_topic,
            pipeline.operator_count()
        );
        self.pipelines.push(pipeline);
    }

    /// Run the application.
    ///
    /// Subscribes to all source topics, polls the Kafka consumer in a loop,
    /// dispatches messages to matching pipelines, and periodically commits offsets.
    ///
    /// This method blocks until `stop()` is called or a fatal error occurs.
    pub async fn run(&mut self) -> Result<()> {
        if self.pipelines.is_empty() {
            return Err(QuixError::Config(
                "No pipelines defined. Add at least one dataframe pipeline before calling run()."
                    .into(),
            ));
        }

        self.running.store(true, Ordering::SeqCst);

        // Collect all unique source topic names
        let source_topics: Vec<String> = self
            .pipelines
            .iter()
            .map(|p| p.source_topic.clone())
            .collect();

        let unique_topics: Vec<&str> = {
            let mut seen = std::collections::HashSet::new();
            source_topics
                .iter()
                .filter(|t| seen.insert((*t).to_string()))
                .map(|s| s.as_str())
                .collect()
        };

        info!("Starting consumer for topics: {:?}", unique_topics);

        // Build the Kafka consumer
        let consumer_config = KafkaConsumerConfig {
            bootstrap_servers: self.config.broker_address.clone(),
            group_id: self.config.consumer_group.clone(),
            auto_offset_reset: self.config.auto_offset_reset.clone(),
            extra_config: self.config.extra_consumer_config.clone(),
            ..Default::default()
        };

        let consumer = KafkaConsumer::new(consumer_config).await?;
        consumer
            .subscribe(&unique_topics)
            .map_err(|e| QuixError::Kafka(format!("Failed to subscribe: {}", e)))?;

        // ─── Initial assignment: wait for partitions + recover state ───
        let deserializer = quix_core::serde::JsonDeserializer;
        let initial_assignment = consumer.wait_for_assignment(&deserializer, 60);

        if self.config.use_changelog_topics {
            for (topic, partition) in &initial_assignment {
                info!(
                    "Recovering state for partition {}:{}",
                    topic, partition
                );
                let recovery_cfg = quix_kafka::changelog::ChangelogRecoveryConfig {
                    bootstrap_servers: self.config.broker_address.clone(),
                    group_id: format!(
                        "{}-recovery-{}",
                        self.config.consumer_group,
                        uuid::Uuid::new_v4()
                    ),
                    ..Default::default()
                };
                if let Err(e) = self
                    .state_store_manager
                    .recover_all_stores_for_partition(*partition, &recovery_cfg)
                    .await
                {
                    warn!("State recovery failed for partition {}: {}", partition, e);
                }
            }
            info!("Initial state recovery complete");
        }

        let mut previous_assignment = initial_assignment;

        // Build a lookup: topic name → list of pipeline indices
        let mut topic_pipelines: HashMap<String, Vec<usize>> = HashMap::new();
        for (i, pipeline) in self.pipelines.iter().enumerate() {
            topic_pipelines
                .entry(pipeline.source_topic.clone())
                .or_default()
                .push(i);
        }

        // ─── Main processing loop ──────────────────────────
        let mut checkpoint = Checkpoint::new(self.config.commit_interval, 0);
        let mut message_count: u64 = 0;

        // For ExactlyOnce: begin the first transaction
        let is_exactly_once = matches!(
            self.config.processing_guarantee,
            ProcessingGuarantee::ExactlyOnce
        );
        if is_exactly_once {
            if let Some(ref producer) = self.producer {
                producer.begin_transaction()?;
                info!("ExactlyOnce: first transaction begun");
            }
        }

        info!("Entering main processing loop");

        // Create Dead-Letter Queue
        let dlq = crate::dead_letter::DeadLetter::new(
            &self.config.broker_address,
            &self.config.consumer_group,
        )
        .await?;
        info!("Dead-Letter Queue topic: {}", dlq.topic());

        // Start metrics server (background task)
        if self.config.metrics_port > 0 {
            let addr: SocketAddr = ([0, 0, 0, 0], self.config.metrics_port).into();
            tokio::spawn(async move {
                crate::metrics::serve(addr).await;
            });
        }

        while self.running.load(Ordering::SeqCst) {
            let default_deserializer = quix_core::serde::JsonDeserializer;

            match consumer.poll_detect_rebalance(&default_deserializer, &mut previous_assignment) {
                Ok((Some(msg), change)) => {
                    // Handle rebalance events (non-blocking for revoked;
                    // newly-assigned partitions trigger recovery)
                    self.handle_rebalance_change(&change).await;

                    let topic = msg.topic.clone();
                    let partition = msg.partition;
                    let offset = msg.offset;

                    // Track offset via checkpoint
                    checkpoint.store_offset(&topic, partition, offset);

                    // Convert Message to Row (with partition for stateful ops)
                    let row = quix_core::types::Row {
                        key: msg.key.clone(),
                        value: msg.value.clone(),
                        timestamp: msg.timestamp,
                        headers: msg.headers.clone(),
                        partition: Some(partition),
                    };

                    // Dispatch to matching pipelines
                    if let Some(pipeline_indices) = topic_pipelines.get(&topic) {
                        for &idx in pipeline_indices {
                            let pipeline = &self.pipelines[idx];
                            let pipeline_name = pipeline.source_topic.clone();
                            let row_for_pipeline = row.clone();

                            // Retry transient errors; send permanent failures to DLQ
                            let _timer = crate::metrics::PROCESSING_LATENCY.start_timer();
                            if let Err(e) = crate::dead_letter::retry_default(
                                &pipeline_name,
                                || {
                                    let r = row_for_pipeline.clone();
                                    let p = pipeline;
                                    async move { p.process(r).await }
                                },
                            )
                            .await
                            {
                                error!(
                                    "Pipeline '{}' failed after retries: {}",
                                    pipeline_name, e
                                );
                                crate::metrics::PIPELINE_ERRORS.inc();
                                if let Err(dlq_err) =
                                    dlq.send(&row_for_pipeline, &e, &pipeline_name).await
                                {
                                    error!("Failed to send to DLQ: {}", dlq_err);
                                } else {
                                    crate::metrics::DLQ_MESSAGES.inc();
                                }
                            }
                        }
                    }

                    crate::metrics::MESSAGES_PROCESSED.inc();

                    message_count += 1;
                    if message_count % 10000 == 0 {
                        debug!("Processed {} messages", message_count);
                    }
                }
                Ok((None, change)) => {
                    // Poll timeout — no message, but check for rebalance
                    self.handle_rebalance_change(&change).await;
                }
                Err(e) => {
                    error!("Consumer poll error: {}", e);
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }

            // Periodic commit (ExactlyOnce: transactional; AtLeastOnce: consumer commit)
            if checkpoint.expired() {
                if is_exactly_once {
                    if let Some(ref producer) = self.producer {
                        // Abort if no offsets (empty transaction)
                        if checkpoint.empty() {
                            producer.abort_transaction()?;
                        } else {
                            // Flush all pending messages first
                            producer.flush().await?;
                            // Commit offsets atomically with produced messages
                            if let Some(group_metadata) = consumer.group_metadata() {
                                producer.send_offsets_to_transaction(
                                    checkpoint.offsets_snapshot(),
                                    &group_metadata,
                                )?;
                                producer.commit_transaction()?;
                                crate::metrics::CHECKPOINT_COMMITS.inc();
                                debug!(
                                    "ExactlyOnce: committed {} offsets",
                                    checkpoint.partition_count()
                                );
                            }
                        }
                        // Begin next transaction
                        producer.begin_transaction()?;
                    }
                } else {
                    checkpoint.commit_or_warn(&consumer);
                    crate::metrics::CHECKPOINT_COMMITS.inc();
                }
            }
        }

        // ─── Shutdown ──────────────────────────────────────
        info!("Shutting down...");

        // Final commit
        if is_exactly_once {
            if let Some(ref producer) = self.producer {
                if !checkpoint.empty() {
                    if let Err(e) = producer.flush().await {
                        warn!("Producer flush error on shutdown: {:?}", e);
                    }
                    if let Some(group_metadata) = consumer.group_metadata() {
                        if let Err(e) = producer.send_offsets_to_transaction(
                            checkpoint.offsets_snapshot(),
                            &group_metadata,
                        ) {
                            warn!("Failed to send offsets on shutdown: {}", e);
                            producer.abort_transaction()?;
                            return Err(e);
                        }
                        if let Err(e) = producer.commit_transaction() {
                            warn!("Transaction commit failed on shutdown: {}", e);
                            producer.abort_transaction()?;
                            return Err(e);
                        }
                    } else {
                        warn!("No consumer group metadata available on shutdown; aborting transaction");
                        producer.abort_transaction()?;
                    }
                } else {
                    producer.abort_transaction()?;
                }
            }
        } else {
            if !checkpoint.empty() {
                checkpoint.commit_or_warn(&consumer);
            }
        }

        // Flush all pipeline sinks
        for pipeline in &self.pipelines {
            if let Err(e) = pipeline.flush().await {
                warn!("Pipeline flush error: {}", e);
            }
        }

        // Flush producer
        if let Some(ref producer) = self.producer {
            if let Err(e) = producer.flush().await {
                warn!("Producer flush error: {:?}", e);
            }
        }

        info!(
            "Shutdown complete. Processed {} messages total.",
            message_count
        );
        Ok(())
    }

    /// Handle partition assignment changes detected during polling.
    ///
    /// For newly assigned partitions, replays changelog state into RocksDB.
    /// For revoked partitions, flushes state to ensure durability.
    async fn handle_rebalance_change(
        &self,
        change: &quix_kafka::consumer::PartitionChange,
    ) {
        if change.is_empty() {
            return;
        }

        // Flush all state stores on revoke to ensure durability
        // before partitions are handed to another consumer.
        if !change.revoked.is_empty() {
            info!(
                "Partitions revoked: {:?} — flushing state stores",
                change.revoked
            );
            if let Err(e) = self.state_store_manager.flush_all() {
                error!("Failed to flush state on revoke: {}", e);
            }
        }

        // Recover state for newly assigned partitions from changelog.
        if !change.newly_assigned.is_empty() && self.config.use_changelog_topics {
            for (topic, partition) in &change.newly_assigned {
                info!(
                    "Partition newly assigned: {}:{} — recovering state",
                    topic, partition
                );

                let recovery_cfg = quix_kafka::changelog::ChangelogRecoveryConfig {
                    bootstrap_servers: self.config.broker_address.clone(),
                    group_id: format!(
                        "{}-recovery-{}",
                        self.config.consumer_group,
                        uuid::Uuid::new_v4()
                    ),
                    ..Default::default()
                };

                if let Err(e) = self
                    .state_store_manager
                    .recover_all_stores_for_partition(*partition, &recovery_cfg)
                    .await
                {
                    error!(
                        "State recovery failed for newly assigned partition {}: {}",
                        partition, e
                    );
                }
            }
            info!("Rebalance recovery complete for newly assigned partitions");
        }
    }

    /// Signal the application to stop gracefully.
    ///
    /// The `run()` method will exit after finishing the current message
    /// and committing offsets.
    pub fn stop(&self) {
        info!("Stop requested");
        self.running.store(false, Ordering::SeqCst);
    }

    /// Check if the application is currently running.
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    /// Get the application configuration.
    pub fn config(&self) -> &ApplicationConfig {
        &self.config
    }
}
