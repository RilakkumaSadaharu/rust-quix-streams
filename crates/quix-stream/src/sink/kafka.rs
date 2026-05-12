//! Kafka sink — writes rows to a Kafka topic.

use quix_core::error::Result;
use quix_core::serde::Serializer;
use quix_core::types::Row;
use quix_kafka::producer::Producer;
use std::sync::Arc;

use super::super::operator::Sink;

/// A sink that writes each row to a Kafka topic.
pub struct KafkaSink {
    producer: Arc<Producer>,
    topic: String,
    serializer: Box<dyn Serializer>,
}

impl KafkaSink {
    /// Create a new Kafka sink.
    pub fn new(
        producer: Arc<Producer>,
        topic: impl Into<String>,
        serializer: Box<dyn Serializer>,
    ) -> Self {
        Self {
            producer,
            topic: topic.into(),
            serializer,
        }
    }

    /// The destination topic name.
    pub fn topic(&self) -> &str {
        &self.topic
    }
}

#[async_trait::async_trait]
impl Sink for KafkaSink {
    async fn write(&self, row: Row) -> Result<()> {
        let key: Option<&[u8]> = row.key.as_deref();

        let value = match &row.value {
            Some(v) => v,
            None => {
                tracing::debug!("Skipping row with null value for topic {}", self.topic);
                return Ok(());
            }
        };

        let payload = self.serializer.serialize(value)?;
        self.producer
            .send(&self.topic, key, &payload, row.timestamp)
            .await
    }

    async fn flush(&self) -> Result<()> {
        self.producer.flush().await
    }
}
