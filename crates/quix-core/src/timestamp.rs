//! Timestamp extraction from messages.

use crate::types::Message;

/// Extract a timestamp from a deserialized message.
///
/// Implementations may read the timestamp from a field in the
/// message value, from Kafka metadata, or a combination.
pub trait TimestampExtractor: Send + Sync {
    /// Extract the timestamp in milliseconds since epoch.
    ///
    /// # Arguments
    /// * `message` - The deserialized message.
    ///
    /// Returns `None` if no timestamp can be determined.
    fn extract(&self, message: &Message) -> Option<i64>;
}

/// Uses Kafka's built-in message timestamp (`CreateTime` or `LogAppendTime`).
pub struct KafkaTimestampExtractor;

impl TimestampExtractor for KafkaTimestampExtractor {
    fn extract(&self, message: &Message) -> Option<i64> {
        message.timestamp
    }
}

/// Extracts the timestamp from a named field in the message value.
///
/// The field value should be a number (milliseconds since epoch).
pub struct FieldTimestampExtractor {
    field: String,
}

impl FieldTimestampExtractor {
    pub fn new(field: impl Into<String>) -> Self {
        Self {
            field: field.into(),
        }
    }
}

impl TimestampExtractor for FieldTimestampExtractor {
    fn extract(&self, message: &Message) -> Option<i64> {
        message
            .value
            .as_ref()
            .and_then(|v| v.get(&self.field))
            .and_then(|v| v.as_i64())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_message(timestamp: Option<i64>, value: serde_json::Value) -> Message {
        Message {
            key: None,
            value: Some(value),
            timestamp,
            headers: Default::default(),
            topic: "test".into(),
            partition: 0,
            offset: 0,
        }
    }

    #[test]
    fn test_kafka_timestamp_extractor() {
        let extractor = KafkaTimestampExtractor;
        let msg = make_message(Some(1715123400000), serde_json::json!({"x": 1}));
        assert_eq!(extractor.extract(&msg), Some(1715123400000));

        let msg_no_ts = make_message(None, serde_json::json!({"x": 1}));
        assert_eq!(extractor.extract(&msg_no_ts), None);
    }

    #[test]
    fn test_field_timestamp_extractor() {
        let extractor = FieldTimestampExtractor::new("occurred_at_ms");
        let msg = make_message(None, serde_json::json!({"occurred_at_ms": 1700000000000i64}));
        assert_eq!(extractor.extract(&msg), Some(1700000000000));

        let msg_missing = make_message(None, serde_json::json!({"other": 1}));
        assert_eq!(extractor.extract(&msg_missing), None);
    }
}
