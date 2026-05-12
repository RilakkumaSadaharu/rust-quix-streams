//! Core types used throughout the streaming pipeline.

use std::collections::HashMap;

/// A raw Kafka message after deserialization.
///
/// This is the fundamental unit of data flowing through a pipeline.
#[derive(Debug, Clone)]
pub struct Message {
    /// Message key (optional). Used for partitioning and window grouping.
    pub key: Option<Vec<u8>>,
    /// Deserialized value as a flexible JSON-like structure.
    pub value: Option<serde_json::Value>,
    /// Event timestamp in milliseconds since epoch.
    pub timestamp: Option<i64>,
    /// Kafka headers as key-value pairs.
    pub headers: HashMap<String, Vec<u8>>,
    /// Source topic name.
    pub topic: String,
    /// Kafka partition (0-based).
    pub partition: i32,
    /// Kafka offset within the partition.
    pub offset: i64,
}

/// A processed row emitted from a pipeline.
///
/// Carries the source partition so that stateful operators can
/// scope state operations per partition.
#[derive(Debug, Clone)]
pub struct Row {
    /// Output key. If None, the original key is preserved.
    pub key: Option<Vec<u8>>,
    /// Output value.
    pub value: Option<serde_json::Value>,
    /// Output timestamp in milliseconds.
    pub timestamp: Option<i64>,
    /// Output headers.
    pub headers: HashMap<String, Vec<u8>>,
    /// Source Kafka partition (0-based). Used by stateful operators
    /// to isolate per-partition state.
    pub partition: Option<i32>,
}

impl Row {
    /// Create a new row with just a value (everything else defaults).
    pub fn new(value: serde_json::Value) -> Self {
        Self {
            key: None,
            value: Some(value),
            timestamp: None,
            headers: HashMap::new(),
            partition: None,
        }
    }

    /// Create a new row with key and value.
    pub fn with_key(key: Vec<u8>, value: serde_json::Value) -> Self {
        Self {
            key: Some(key),
            value: Some(value),
            timestamp: None,
            headers: HashMap::new(),
            partition: None,
        }
    }

    /// Set the timestamp.
    pub fn with_timestamp(mut self, ts: i64) -> Self {
        self.timestamp = Some(ts);
        self
    }

    /// Add a header.
    pub fn with_header(mut self, key: impl Into<String>, value: Vec<u8>) -> Self {
        self.headers.insert(key.into(), value);
        self
    }
}

impl From<serde_json::Value> for Row {
    fn from(v: serde_json::Value) -> Self {
        Row::new(v)
    }
}

/// Configuration for a Kafka topic.
#[derive(Debug, Clone)]
pub struct TopicConfig {
    /// Topic name in Kafka.
    pub name: String,
    /// How to deserialize values: "json", "bytes", or resource identifier.
    pub value_deserializer: serde_json::Value,
    /// How to serialize values.
    pub value_serializer: serde_json::Value,
    /// Additional Kafka topic configuration (retention, partitions, etc.).
    pub extra_config: HashMap<String, String>,
}

impl TopicConfig {
    /// Create a topic with just a name (defaults to JSON serialization).
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value_deserializer: serde_json::json!("json"),
            value_serializer: serde_json::json!("json"),
            extra_config: HashMap::new(),
        }
    }
}

/// A registered topic handle returned by `Application::topic()`.
#[derive(Debug, Clone)]
pub struct Topic {
    /// The resolved topic config (name may be prefixed).
    pub config: TopicConfig,
}

impl Topic {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            config: TopicConfig::new(name),
        }
    }
}

/// A window result emitted by window operators.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WindowResult {
    /// Window start time in milliseconds.
    pub start: i64,
    /// Window end time in milliseconds.
    pub end: i64,
    /// Aggregated value(s) for this window.
    pub value: serde_json::Value,
}

/// The type of processing guarantee to use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessingGuarantee {
    /// Messages are processed at least once (may be duplicated on failure).
    AtLeastOnce,
    /// Messages are processed exactly once via Kafka transactions.
    ExactlyOnce,
}
