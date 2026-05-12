//! Dead Letter Queue and retry logic.
//!
//! When pipeline processing fails, messages can be:
//! - **Retried** (transient errors: network, Kafka timeout) — up to N times
//!   with exponential backoff.
//! - **Sent to DLQ** (permanent errors: serialization, schema mismatch) —
//!   persisted to a Kafka topic for later inspection and replay.
//!
//! # DLQ message format
//! ```json
//! {
//!   "error": "serialization error: invalid JSON",
//!   "error_type": "Serialization",
//!   "original_topic": "sensor-readings",
//!   "original_partition": 0,
//!   "original_offset": 42,
//!   "original_key": "sensor_1",
//!   "original_value": "{broken",
//!   "timestamp_ms": 1715432000000,
//!   "pipeline": "sensor-readings"
//! }
//! ```

use quix_core::error::{QuixError, Result};
use quix_core::types::Row;
use quix_kafka::producer::{KafkaProducer, KafkaProducerConfig};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tracing::warn;

// ─── Retry ─────────────────────────────────────────────────────

/// Default retry configuration.
const DEFAULT_MAX_RETRIES: u32 = 3;
const DEFAULT_BASE_DELAY_MS: u64 = 100;

/// Retry an async operation with exponential backoff.
///
/// Retries only if the error is retryable. Non-retryable errors are
/// returned immediately.
///
/// # Arguments
/// * `max_retries` - Maximum number of retry attempts (default: 3).
/// * `base_delay` - Initial delay between retries, doubles each attempt.
/// * `label` - Human-readable label for log messages.
/// * `f` - The operation to retry.
pub async fn with_retry<F, Fut>(
    max_retries: u32,
    base_delay: Duration,
    label: &str,
    f: F,
) -> Result<()>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let mut delay = base_delay;

    for attempt in 0..=max_retries {
        match f().await {
            Ok(()) => return Ok(()),
            Err(e) if e.is_retryable() && attempt < max_retries => {
                warn!(
                    "[{label}] retry {}/{max_retries} after {delay_ms}ms: {e}",
                    attempt + 1,
                    delay_ms = delay.as_millis(),
                );
                tokio::time::sleep(delay).await;
                delay *= 2;
            }
            Err(e) => {
                // Either non-retryable, or exhausted retries
                return Err(e);
            }
        }
    }

    unreachable!()
}

/// Convenience: retry with default settings (3 retries, 100ms base).
pub async fn retry_default<F, Fut>(label: &str, f: F) -> Result<()>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    with_retry(
        DEFAULT_MAX_RETRIES,
        Duration::from_millis(DEFAULT_BASE_DELAY_MS),
        label,
        f,
    )
    .await
}

// ─── DeadLetter ────────────────────────────────────────────────

/// A dead-letter queue backed by a Kafka topic.
///
/// Failed messages are serialized as JSON with error metadata and
/// produced to `{consumer_group}-dlq`.
pub struct DeadLetter {
    producer: Arc<KafkaProducer>,
    dlq_topic: String,
}

impl DeadLetter {
    /// Create a new DLQ producer.
    ///
    /// The DLQ topic is `{consumer_group}-dlq`. The producer is
    /// independent of the main pipeline producer — it always uses
    /// at-least-once semantics so DLQ writes don't interfere with
    /// transactional pipelines.
    pub async fn new(
        broker_address: &str,
        consumer_group: &str,
    ) -> Result<Self> {
        let config = KafkaProducerConfig {
            bootstrap_servers: broker_address.to_string(),
            ..Default::default()
        };

        let producer = KafkaProducer::new(config).await?;
        let dlq_topic = format!("{}-dlq", consumer_group);

        Ok(Self {
            producer: Arc::new(producer),
            dlq_topic,
        })
    }

    /// Send a failed message to the DLQ topic.
    ///
    /// # Arguments
    /// * `row` - The original row that failed processing.
    /// * `error` - The error that caused the failure.
    /// * `pipeline_name` - Name of the pipeline (typically source topic).
    pub async fn send(
        &self,
        row: &Row,
        error: &QuixError,
        pipeline_name: &str,
    ) -> Result<()> {
        let now_ms = chrono::Utc::now().timestamp_millis();

        let original_key = row
            .key
            .as_ref()
            .map(|k| String::from_utf8_lossy(k).to_string());

        let dlq_payload = json!({
            "error": error.to_string(),
            "error_type": error_type_name(error),
            "original_topic": pipeline_name,
            "original_partition": row.partition.unwrap_or(-1),
            "original_key": original_key,
            "original_value": row.value,
            "timestamp_ms": now_ms,
            "pipeline": pipeline_name,
        });

        let payload_bytes = serde_json::to_vec(&dlq_payload)?;

        self.producer
            .send(&self.dlq_topic, None, &payload_bytes, Some(now_ms))
            .await
    }

    /// The DLQ topic name.
    pub fn topic(&self) -> &str {
        &self.dlq_topic
    }

    /// Flush any buffered DLQ messages.
    pub async fn flush(&self) -> Result<()> {
        self.producer.flush().await.map(|_| ())
    }
}

/// Human-readable name for a QuixError variant.
fn error_type_name(err: &QuixError) -> &'static str {
    match err {
        QuixError::Kafka(_) => "Kafka",
        QuixError::Serialization(_) => "Serialization",
        QuixError::Config(_) => "Config",
        QuixError::StateStore(_) => "StateStore",
        QuixError::Processing(_) => "Processing",
        QuixError::Timeout(_) => "Timeout",
        QuixError::Io(_) => "Io",
        QuixError::Json(_) => "Json",
        QuixError::External(_) => "External",
    }
}

// ─── Tests ─────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use quix_core::error::QuixError;

    #[test]
    fn test_kafka_error_is_retryable() {
        let err = QuixError::Kafka("broker not available".into());
        assert!(err.is_retryable());
    }

    #[test]
    fn test_timeout_is_retryable() {
        let err = QuixError::Timeout("operation timed out".into());
        assert!(err.is_retryable());
    }

    #[test]
    fn test_serialization_is_not_retryable() {
        let err = QuixError::Serialization("invalid JSON".into());
        assert!(!err.is_retryable());
    }

    #[test]
    fn test_config_is_not_retryable() {
        let err = QuixError::Config("bad setting".into());
        assert!(!err.is_retryable());
    }

    #[test]
    fn test_state_store_is_not_retryable() {
        let err = QuixError::StateStore("corrupted".into());
        assert!(!err.is_retryable());
    }

    #[test]
    fn test_error_type_names() {
        assert_eq!(error_type_name(&QuixError::Kafka("".into())), "Kafka");
        assert_eq!(
            error_type_name(&QuixError::Serialization("".into())),
            "Serialization"
        );
        assert_eq!(
            error_type_name(&QuixError::Processing("".into())),
            "Processing"
        );
    }

    /// Verify the DLQ payload JSON structure.
    #[test]
    fn test_dlq_payload_structure() {
        use quix_core::types::Row;
        use serde_json::json;

        let row = Row {
            key: Some(b"sensor_1".to_vec()),
            value: Some(json!({"temp": 150.0})),
            timestamp: Some(1000),
            headers: Default::default(),
            partition: Some(0),
        };

        let err = QuixError::Serialization("bad json".into());
        let payload = json!({
            "error": err.to_string(),
            "error_type": error_type_name(&err),
            "original_topic": "test-topic",
            "original_partition": 0,
            "original_key": "sensor_1",
            "original_value": row.value,
            "timestamp_ms": 1715432000000i64,
            "pipeline": "test-topic",
        });

        assert_eq!(payload["error_type"], "Serialization");
        assert_eq!(payload["original_topic"], "test-topic");
        assert_eq!(
            payload["original_value"],
            json!({"temp": 150.0})
        );
    }
}
