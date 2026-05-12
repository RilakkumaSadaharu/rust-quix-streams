//! Unified error types for the quix-streams ecosystem.

use std::result;

/// The main error type wrapping all possible failures.
#[derive(Debug, thiserror::Error)]
pub enum QuixError {
    /// Kafka-related errors (rdkafka)
    #[error("kafka error: {0}")]
    Kafka(String),

    /// Serialization / deserialization errors
    #[error("serialization error: {0}")]
    Serialization(String),

    /// Configuration errors
    #[error("configuration error: {0}")]
    Config(String),

    /// State store errors
    #[error("state store error: {0}")]
    StateStore(String),

    /// Pipeline processing errors
    #[error("processing error: {0}")]
    Processing(String),

    /// Timeout errors
    #[error("timeout: {0}")]
    Timeout(String),

    /// I/O errors
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    /// JSON errors
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    /// Catch-all for external errors
    #[error("external error: {0}")]
    External(#[from] Box<dyn std::error::Error + Send + Sync>),
}

impl QuixError {
    /// Whether this error is retryable.
    ///
    /// Transient errors (network, Kafka temporarily unavailable, timeouts)
    /// can be retried. Permanent errors (serialization, config, schema)
    /// should go to the dead-letter queue.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            QuixError::Kafka(_)       // broker 临时不可用
            | QuixError::Timeout(_)   // 网络超时
            | QuixError::Io(_)        // 磁盘 IO 瞬时故障
        )
    }
}

/// Convenience Result alias.
pub type Result<T> = result::Result<T, QuixError>;

impl From<String> for QuixError {
    fn from(s: String) -> Self {
        QuixError::External(s.into())
    }
}

impl From<&str> for QuixError {
    fn from(s: &str) -> Self {
        QuixError::External(s.to_string().into())
    }
}
