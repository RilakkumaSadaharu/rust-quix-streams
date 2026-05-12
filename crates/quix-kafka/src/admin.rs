//! Kafka topic administration.
//!
//! Provides the ability to create, delete, and inspect Kafka topics.

use quix_core::error::{QuixError, Result};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::FromClientConfig;
use rdkafka::ClientConfig;
use std::collections::HashMap;
use std::time::Duration;
use tracing::{debug, info};

/// Topic administrator for creating and managing Kafka topics.
pub struct TopicAdmin {
    client: AdminClient<DefaultClientContext>,
    default_timeout: Duration,
}

impl TopicAdmin {
    /// Create a new topic admin client.
    pub fn new(bootstrap_servers: &str) -> Result<Self> {
        let mut client_config = ClientConfig::new();
        client_config.set("bootstrap.servers", bootstrap_servers);

        let client = AdminClient::from_config(&client_config)
            .map_err(|e| QuixError::Kafka(format!("Failed to create admin client: {}", e)))?;

        Ok(Self {
            client,
            default_timeout: Duration::from_secs(30),
        })
    }

    /// Create a topic with explicit configuration.
    pub async fn create_topic(
        &self,
        name: &str,
        num_partitions: i32,
        replication_factor: i32,
        extra_config: Option<&HashMap<String, String>>,
    ) -> Result<()> {
        let mut topic =
            NewTopic::new(name, num_partitions, TopicReplication::Fixed(replication_factor));

        if let Some(config) = extra_config {
            for (key, value) in config {
                topic = topic.set(key, value);
            }
        }

        let opts = AdminOptions::new().operation_timeout(Some(self.default_timeout));

        // rdkafka AdminClient::create_topics takes &[NewTopic] by reference;
        // we just need to make sure `topic` lives long enough.
        self.client
            .create_topics(&[topic], &opts)
            .await
            .map_err(|e| QuixError::Kafka(format!("Failed to create topic '{}': {}", name, e)))?;

        info!(
            "Topic '{}' created (partitions={}, replication={})",
            name, num_partitions, replication_factor
        );
        Ok(())
    }

    /// Delete a topic by name.
    pub async fn delete_topic(&self, name: &str) -> Result<()> {
        let opts = AdminOptions::new().operation_timeout(Some(self.default_timeout));

        self.client
            .delete_topics(&[name], &opts)
            .await
            .map_err(|e| QuixError::Kafka(format!("Failed to delete topic '{}': {}", name, e)))?;

        info!("Topic '{}' deleted", name);
        Ok(())
    }

    /// Check if a topic exists.
    pub async fn topic_exists(&self, name: &str) -> Result<bool> {
        let metadata = self
            .client
            .inner()
            .fetch_metadata(Some(name), self.default_timeout)
            .map_err(|e| QuixError::Kafka(format!("Failed to fetch metadata: {}", e)))?;

        let exists = metadata.topics().iter().any(|t| t.name() == name);
        Ok(exists)
    }

    /// Get the number of partitions for a topic.
    pub async fn partition_count(&self, name: &str) -> Result<Option<i32>> {
        let metadata = self
            .client
            .inner()
            .fetch_metadata(Some(name), self.default_timeout)
            .map_err(|e| QuixError::Kafka(format!("Failed to fetch metadata: {}", e)))?;

        for topic in metadata.topics() {
            if topic.name() == name {
                return Ok(Some(topic.partitions().len() as i32));
            }
        }
        Ok(None)
    }

    /// Create a topic if it doesn't already exist.
    ///
    /// If the topic exists but has fewer partitions than requested,
    /// it will be recreated with the requested partition count.
    pub async fn ensure_topic(
        &self,
        name: &str,
        num_partitions: i32,
        replication_factor: i32,
    ) -> Result<()> {
        if self.topic_exists(name).await? {
            let current = self.partition_count(name).await?.unwrap_or(0);
            if current >= num_partitions {
                debug!(
                    "Topic '{}' already exists with {} partitions (need >= {})",
                    name, current, num_partitions
                );
                return Ok(());
            }
            info!(
                "Topic '{}' has {} partitions, need {}. Recreating...",
                name, current, num_partitions
            );
            self.delete_topic(name).await?;
            // Brief wait for topic deletion to propagate
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        self.create_topic(name, num_partitions, replication_factor, None)
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_admin_config() {
        let admin = TopicAdmin::new("localhost:9092");
        assert!(admin.is_ok());
    }
}
