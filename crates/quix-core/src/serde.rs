//! Serialization and deserialization traits and implementations.
//!
//! This module provides both dynamic serialization (`Serializer`/`Deserializer`
//! working with `serde_json::Value`) and strongly-typed serialization
//! (`TypedSerializer<T>`/`TypedDeserializer<T>`) for better performance.

use crate::error::Result;

/// Supported deserializer kinds.
#[derive(Debug, Clone)]
pub enum DeserializerKind {
    /// Deserialize values as UTF-8 JSON.
    Json,
    /// Pass raw bytes through for the value.
    Bytes,
    /// Custom deserializer name (e.g. "avro", "protobuf").
    Custom(String),
}

impl From<&str> for DeserializerKind {
    fn from(s: &str) -> Self {
        match s {
            "json" | "JSON" => DeserializerKind::Json,
            "bytes" | "Bytes" => DeserializerKind::Bytes,
            other => DeserializerKind::Custom(other.to_string()),
        }
    }
}

/// Supported serializer kinds.
#[derive(Debug, Clone)]
pub enum SerializerKind {
    /// Serialize values as UTF-8 JSON.
    Json,
    /// Pass raw bytes through.
    Bytes,
    /// Custom serializer name (e.g. "avro", "protobuf").
    Custom(String),
}

impl From<&str> for SerializerKind {
    fn from(s: &str) -> Self {
        match s {
            "json" | "JSON" => SerializerKind::Json,
            "bytes" | "Bytes" => SerializerKind::Bytes,
            other => SerializerKind::Custom(other.to_string()),
        }
    }
}

/// Deserializes raw Kafka message payloads into `serde_json::Value`.
pub trait Deserializer: Send + Sync {
    /// Deserialize bytes into a JSON value.
    fn deserialize(&self, data: Option<&[u8]>) -> Result<Option<serde_json::Value>>;

    /// The kind of this deserializer (for logging / introspection).
    fn kind(&self) -> DeserializerKind;
}

/// Serializes `serde_json::Value` into raw bytes for Kafka.
pub trait Serializer: Send + Sync {
    /// Serialize a JSON value into bytes.
    fn serialize(&self, value: &serde_json::Value) -> Result<Vec<u8>>;

    /// The kind of this serializer (for logging / introspection).
    fn kind(&self) -> SerializerKind;
}

// ─── JSON ────────────────────────────────────────────────────────

/// JSON serializer.
pub struct JsonSerializer;

impl Serializer for JsonSerializer {
    fn serialize(&self, value: &serde_json::Value) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(value)?)
    }

    fn kind(&self) -> SerializerKind {
        SerializerKind::Json
    }
}

/// JSON deserializer.
pub struct JsonDeserializer;

impl Deserializer for JsonDeserializer {
    fn deserialize(&self, data: Option<&[u8]>) -> Result<Option<serde_json::Value>> {
        match data {
            Some(bytes) if !bytes.is_empty() => {
                Ok(Some(serde_json::from_slice(bytes)?))
            }
            _ => Ok(None),
        }
    }

    fn kind(&self) -> DeserializerKind {
        DeserializerKind::Json
    }
}

// ─── Bytes (passthrough) ─────────────────────────────────────────

/// Bytes serializer — passes raw bytes through, wrapping in a JSON string.
pub struct BytesSerializer;

impl Serializer for BytesSerializer {
    fn serialize(&self, value: &serde_json::Value) -> Result<Vec<u8>> {
        match value {
            serde_json::Value::String(s) => Ok(s.as_bytes().to_vec()),
            _ => Ok(serde_json::to_vec(value)?),
        }
    }

    fn kind(&self) -> SerializerKind {
        SerializerKind::Bytes
    }
}

/// Bytes deserializer — returns raw bytes as a JSON string.
pub struct BytesDeserializer;

impl Deserializer for BytesDeserializer {
    fn deserialize(&self, data: Option<&[u8]>) -> Result<Option<serde_json::Value>> {
        match data {
            Some(bytes) => {
                // Try JSON first, fall back to treating as string
                if let Ok(v) = serde_json::from_slice::<serde_json::Value>(bytes) {
                    Ok(Some(v))
                } else {
                    Ok(Some(serde_json::Value::String(
                        String::from_utf8_lossy(bytes).into_owned(),
                    )))
                }
            }
            None => Ok(None),
        }
    }

    fn kind(&self) -> DeserializerKind {
        DeserializerKind::Bytes
    }
}

/// Helper to build a deserializer from a config value.
pub fn build_deserializer(config: &serde_json::Value) -> Box<dyn Deserializer> {
    let kind: DeserializerKind = match config {
        serde_json::Value::String(s) => s.as_str().into(),
        _ => DeserializerKind::Json,
    };

    match kind {
        DeserializerKind::Json => Box::new(JsonDeserializer),
        DeserializerKind::Bytes => Box::new(BytesDeserializer),
        DeserializerKind::Custom(name) => {
            tracing::warn!("Unknown deserializer '{}', falling back to bytes", name);
            Box::new(BytesDeserializer)
        }
    }
}

/// Helper to build a serializer from a config value.
pub fn build_serializer(config: &serde_json::Value) -> Box<dyn Serializer> {
    let kind: SerializerKind = match config {
        serde_json::Value::String(s) => s.as_str().into(),
        _ => SerializerKind::Json,
    };

    match kind {
        SerializerKind::Json => Box::new(JsonSerializer),
        SerializerKind::Bytes => Box::new(BytesSerializer),
        SerializerKind::Custom(name) => {
            tracing::warn!("Unknown serializer '{}', falling back to bytes", name);
            Box::new(BytesSerializer)
        }
    }
}

// ═══════════════════════════════════════════════════════════════════
// Strongly-Typed Serialization (Phase 5)
// ═══════════════════════════════════════════════════════════════════

/// Trait for serializing strongly-typed values to bytes.
///
/// Unlike `Serializer` which works with `serde_json::Value`,
/// this trait works directly with concrete types, avoiding
/// the intermediate JSON representation.
pub trait TypedSerializer<T>: Send + Sync {
    /// Serialize a value to bytes.
    fn serialize(&self, value: &T) -> Result<Vec<u8>>;
}

/// Trait for deserializing bytes into strongly-typed values.
///
/// Unlike `Deserializer` which produces `serde_json::Value`,
/// this trait produces concrete types directly.
pub trait TypedDeserializer<T>: Send + Sync {
    /// Deserialize bytes into a value.
    fn deserialize(&self, data: &[u8]) -> Result<T>;
}

/// JSON serializer for strongly-typed values.
///
/// Uses `serde_json` to serialize any `T: serde::Serialize` directly to bytes,
/// without going through an intermediate `serde_json::Value`.
pub struct TypedJsonSerializer;

impl<T: serde::Serialize> TypedSerializer<T> for TypedJsonSerializer {
    fn serialize(&self, value: &T) -> Result<Vec<u8>> {
        serde_json::to_vec(value).map_err(crate::error::QuixError::Json)
    }
}

/// JSON deserializer for strongly-typed values.
///
/// Uses `serde_json` to deserialize bytes directly into any
/// `T: for<'de> Deserialize<'de>`.
pub struct TypedJsonDeserializer;

impl<T: for<'de> serde::Deserialize<'de>> TypedDeserializer<T> for TypedJsonDeserializer {
    fn deserialize(&self, data: &[u8]) -> Result<T> {
        serde_json::from_slice(data).map_err(crate::error::QuixError::Json)
    }
}

/// A unified serde interface for strongly-typed values.
///
/// Combines both serialization and deserialization into a single trait,
/// which is convenient for passing around as a single object.
pub trait TypedSerde<T>: TypedSerializer<T> + TypedDeserializer<T> {}

/// Blanket implementation for any type that implements both traits.
impl<T, S> TypedSerde<T> for S where S: TypedSerializer<T> + TypedDeserializer<T> {}

/// JSON serde for strongly-typed values.
///
/// Combines `TypedJsonSerializer` and `TypedJsonDeserializer` into one.
pub struct TypedJsonSerde;

impl<T: serde::Serialize> TypedSerializer<T> for TypedJsonSerde {
    fn serialize(&self, value: &T) -> Result<Vec<u8>> {
        serde_json::to_vec(value).map_err(crate::error::QuixError::Json)
    }
}

impl<T: for<'de> serde::Deserialize<'de>> TypedDeserializer<T> for TypedJsonSerde {
    fn deserialize(&self, data: &[u8]) -> Result<T> {
        serde_json::from_slice(data).map_err(crate::error::QuixError::Json)
    }
}
