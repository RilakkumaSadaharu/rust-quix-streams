//! Core types used throughout the streaming pipeline.
//!
//! This module provides both dynamic types (`Row`, `Message` with `serde_json::Value`)
//! and strongly-typed variants (`TypedRow<T>`, `MessageValue`) for better performance
//! and compile-time type safety.

use std::collections::HashMap;
use crate::error::{QuixError, Result};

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

// ═══════════════════════════════════════════════════════════════════
// Strongly-Typed API (Phase 5)
// ═══════════════════════════════════════════════════════════════════

/// Trait for message values that can be serialized/deserialized.
///
/// This trait is automatically implemented for any type that implements
/// `serde::Serialize + serde::Deserialize + Send + Sync + Clone + 'static`.
///
/// # Example
/// ```rust
/// use serde::{Serialize, Deserialize};
///
/// #[derive(Debug, Clone, Serialize, Deserialize)]
/// struct SensorReading {
///     sensor_id: String,
///     temperature: f64,
///     timestamp: i64,
/// }
/// // SensorReading automatically implements MessageValue
/// ```
pub trait MessageValue: Send + Sync + Clone + 'static {
    /// Deserialize from bytes.
    fn from_bytes(data: &[u8]) -> Result<Self>
    where
        Self: Sized;

    /// Serialize to bytes.
    fn to_bytes(&self) -> Result<Vec<u8>>;
}

/// Blanket implementation for all serde-compatible types.
impl<T> MessageValue for T
where
    T: serde::Serialize + for<'de> serde::Deserialize<'de> + Send + Sync + Clone + 'static,
{
    fn from_bytes(data: &[u8]) -> Result<Self> {
        serde_json::from_slice(data).map_err(QuixError::Json)
    }

    fn to_bytes(&self) -> Result<Vec<u8>> {
        serde_json::to_vec(self).map_err(QuixError::Json)
    }
}

/// Metadata associated with a message (without the value).
///
/// Passed to `map_with_metadata` callbacks so operators can access
/// source topic, partition, offset, etc. without carrying the full `Row`.
#[derive(Debug, Clone)]
pub struct Metadata {
    /// Source Kafka topic.
    pub topic: String,
    /// Source partition (0-based).
    pub partition: i32,
    /// Source offset within the partition.
    pub offset: i64,
    /// Event timestamp in milliseconds since epoch.
    pub timestamp: Option<i64>,
    /// Message key (raw bytes).
    pub key: Option<Vec<u8>>,
}

impl Metadata {
    /// Create metadata from a message.
    pub fn from_message(msg: &Message) -> Self {
        Self {
            topic: msg.topic.clone(),
            partition: msg.partition,
            offset: msg.offset,
            timestamp: msg.timestamp,
            key: msg.key.clone(),
        }
    }
}

/// A strongly-typed processed row.
///
/// Similar to `Row`, but uses a concrete type `T` instead of `serde_json::Value`.
/// This provides:
/// - Compile-time type checking
/// - Direct field access (no string key lookup)
/// - Better memory layout (stack allocation for small types)
/// - Faster serialization/deserialization
///
/// # Example
/// ```rust
/// use quix_core::types::TypedRow;
/// use serde::{Serialize, Deserialize};
///
/// #[derive(Debug, Clone, Serialize, Deserialize)]
/// struct MyEvent {
///     id: u64,
///     name: String,
/// }
///
/// let row = TypedRow {
///     key: Some(b"event-1".to_vec()),
///     value: Some(MyEvent { id: 1, name: "test".into() }),
///     timestamp: Some(1234567890),
///     headers: Default::default(),
///     partition: Some(0),
/// };
/// ```
#[derive(Debug, Clone)]
pub struct TypedRow<T: MessageValue> {
    /// Output key. If None, the original key is preserved.
    pub key: Option<Vec<u8>>,
    /// Output value (strongly typed).
    pub value: Option<T>,
    /// Output timestamp in milliseconds.
    pub timestamp: Option<i64>,
    /// Output headers.
    pub headers: HashMap<String, Vec<u8>>,
    /// Source Kafka partition (0-based). Used by stateful operators
    /// to isolate per-partition state.
    pub partition: Option<i32>,
}

impl<T: MessageValue> TypedRow<T> {
    /// Create a new typed row with just a value.
    pub fn new(value: T) -> Self {
        Self {
            key: None,
            value: Some(value),
            timestamp: None,
            headers: HashMap::new(),
            partition: None,
        }
    }

    /// Create a new typed row with key and value.
    pub fn with_key(key: Vec<u8>, value: T) -> Self {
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

    /// Set the partition.
    pub fn with_partition(mut self, partition: i32) -> Self {
        self.partition = Some(partition);
        self
    }

    /// Convert to a dynamic `Row` by serializing the value.
    pub fn to_dynamic(&self) -> Result<Row>
    where
        T: serde::Serialize,
    {
        let value = match &self.value {
            Some(v) => Some(serde_json::to_value(v).map_err(QuixError::Json)?),
            None => None,
        };
        Ok(Row {
            key: self.key.clone(),
            value,
            timestamp: self.timestamp,
            headers: self.headers.clone(),
            partition: self.partition,
        })
    }
}

impl<T: MessageValue> From<T> for TypedRow<T> {
    fn from(v: T) -> Self {
        TypedRow::new(v)
    }
}

/// Extension trait for converting `Row` to `TypedRow<T>`.
pub trait RowExt {
    /// Convert a dynamic `Row` to a strongly-typed `TypedRow<T>`.
    fn try_into_typed<T: MessageValue>(&self) -> Result<TypedRow<T>>
    where
        T: for<'de> serde::Deserialize<'de>;
}

impl RowExt for Row {
    fn try_into_typed<T: MessageValue>(&self) -> Result<TypedRow<T>>
    where
        T: for<'de> serde::Deserialize<'de>,
    {
        let value = match &self.value {
            Some(v) => Some(serde_json::from_value(v.clone()).map_err(QuixError::Json)?),
            None => None,
        };
        Ok(TypedRow {
            key: self.key.clone(),
            value,
            timestamp: self.timestamp,
            headers: self.headers.clone(),
            partition: self.partition,
        })
    }
}
