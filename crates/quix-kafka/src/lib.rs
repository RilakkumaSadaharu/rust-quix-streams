//! quix-kafka: Kafka abstractions built on top of rdkafka.
//!
//! Provides consumer (with rebalance support), producer, topic admin,
//! changelog utilities, and transactional producer.

pub mod admin;
pub mod changelog;
pub mod consumer;
pub mod producer;

/// Re-export commonly used items.
pub mod prelude {
    pub use crate::admin::TopicAdmin;
    pub use crate::changelog::{ChangelogProducer, ChangelogRecovery, ChangelogRecoveryConfig,
        ChangelogReplayHandler, RocksDBRecoveryHandler, changelog_topic_name};
    pub use crate::consumer::{KafkaConsumer, KafkaConsumerConfig, PartitionChange,
        RebalanceHandler, detect_assignment_changes};
    pub use crate::producer::{KafkaProducer, KafkaProducerConfig, TransactionalProducer, Producer};
}
