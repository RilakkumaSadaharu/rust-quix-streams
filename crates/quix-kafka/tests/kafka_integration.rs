//! Integration tests for quix-kafka.
//!
//! These tests require a running Kafka instance. By default, they connect to
//! `localhost:9092`. Start Kafka with:
//!
//! ```bash
//! docker run --rm -p 9092:9092 \
//!   -e ALLOW_PLAINTEXT_LISTENER=yes \
//!   bitnami/kafka:latest
//! ```

use quix_core::serde::{JsonDeserializer, JsonSerializer, Serializer};
use quix_kafka::admin::TopicAdmin;
use quix_kafka::consumer::{KafkaConsumer, KafkaConsumerConfig};
use quix_kafka::producer::{KafkaProducer, KafkaProducerConfig};
use std::time::Duration;

/// Helper: initialize logging for tests.
fn init_logging() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("quix=debug,info")
        .try_init();
}

/// Helper: create test topic name with a random suffix.
fn test_topic(name: &str) -> String {
    let suffix = uuid::Uuid::new_v4()
        .to_string()
        .split('-')
        .next()
        .unwrap()
        .to_string();
    format!("quix-test-{}-{}", name, suffix)
}

/// Helper: poll the consumer repeatedly until it receives partition assignment.
///
/// After `subscribe()`, the consumer group rebalance happens asynchronously
/// in rdkafka's background thread. We must poll to drive the rebalance protocol
/// and confirm partitions are assigned before expecting messages.
fn wait_for_assignment(consumer: &KafkaConsumer, max_attempts: usize) {
    let deserializer = JsonDeserializer;
    for i in 0..max_attempts {
        let assigned = consumer.assigned_partitions();
        if !assigned.is_empty() {
            eprintln!(
                "Consumer assigned {} partitions after {} poll(s): {:?}",
                assigned.len(),
                i,
                assigned
            );
            return;
        }
        // Poll to drive rebalance (ignore any messages / timeouts)
        let _ = consumer.poll(&deserializer);
    }
    let assigned = consumer.assigned_partitions();
    eprintln!(
        "WARNING: Consumer still has {} assigned partitions after {} poll attempts",
        assigned.len(),
        max_attempts
    );
}

/// Helper: wait for Kafka to become available.
async fn wait_for_kafka() -> std::result::Result<(), String> {
    for i in 0..30 {
        match TopicAdmin::new("localhost:9092") {
            Ok(admin) => {
                if admin.topic_exists("__consumer_offsets").await.unwrap_or(false) {
                    return Ok(());
                }
            }
            Err(_) => {}
        }
        if i == 0 {
            eprintln!("Waiting for Kafka to be ready...");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    Err("Kafka did not become available within 30s".into())
}

// ─── Producer → Consumer Integration ────────────────────────────

#[tokio::test]
#[ignore = "requires running Kafka at localhost:9092"]
async fn test_produce_and_consume_json() {
    init_logging();
    wait_for_kafka().await.expect("Kafka not available");

    let topic = test_topic("produce-consume");
    let admin = TopicAdmin::new("localhost:9092").unwrap();
    admin.ensure_topic(&topic, 1, 1).await.unwrap();

    // Produce messages
    let producer_config = KafkaProducerConfig {
        bootstrap_servers: "localhost:9092".into(),
        ..Default::default()
    };
    let producer = KafkaProducer::new(producer_config).await.unwrap();

    let serializer = JsonSerializer;
    for i in 0..5 {
        let value = serde_json::json!({"id": i, "message": format!("hello_{}", i)});
        producer
            .send_value(
                &topic,
                Some(format!("key_{}", i).as_bytes()),
                &value,
                &serializer,
                None,
            )
            .await
            .unwrap();
    }
    producer.flush().await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Consume messages
    let consumer_config = KafkaConsumerConfig {
        bootstrap_servers: "localhost:9092".into(),
        group_id: format!("test-group-{}", uuid::Uuid::new_v4()),
        auto_offset_reset: "earliest".into(),
        poll_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let consumer = KafkaConsumer::new(consumer_config).await.unwrap();
    consumer.subscribe(&[&topic]).unwrap();

    let deserializer = JsonDeserializer;
    let mut received = Vec::new();

    // Wait for partition assignment (polls drive the rebalance)
    wait_for_assignment(&consumer, 20);

    // Poll for messages (up to 20 attempts, 500ms each = 10s max)
    for _ in 0..20 {
        match consumer.poll(&deserializer).unwrap() {
            Some(msg) => received.push(msg),
            None => continue,
        }
    }

    assert_eq!(
        received.len(),
        5,
        "Expected 5 messages, got {}",
        received.len()
    );
    for (i, msg) in received.iter().enumerate() {
        let value = msg.value.as_ref().unwrap();
        assert_eq!(value["id"], serde_json::json!(i));
        assert_eq!(msg.key.as_ref().unwrap(), format!("key_{}", i).as_bytes());
        assert_eq!(msg.topic, topic);
    }

    // Cleanup
    admin.delete_topic(&topic).await.ok();
}

// ─── Multiple Partitions ────────────────────────────────────────

#[tokio::test]
#[ignore = "requires running Kafka at localhost:9092"]
async fn test_multiple_partitions() {
    init_logging();
    wait_for_kafka().await.expect("Kafka not available");

    let topic = test_topic("multi-partition");
    let admin = TopicAdmin::new("localhost:9092").unwrap();
    admin.ensure_topic(&topic, 3, 1).await.unwrap();

    // Produce 15 messages (5 per partition with keys)
    let producer_config = KafkaProducerConfig::default();
    let producer = KafkaProducer::new(producer_config).await.unwrap();
    let serializer = JsonSerializer;

    for i in 0..15 {
        let value = serde_json::json!({"n": i});
        let payload = serializer.serialize(&value).unwrap();
        producer
            .send(
                &topic,
                Some(format!("k{}", i % 3).as_bytes()),
                &payload,
                None,
            )
            .await
            .unwrap();
    }
    producer.flush().await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Consume
    let consumer_config = KafkaConsumerConfig {
        bootstrap_servers: "localhost:9092".into(),
        group_id: format!("test-group-{}", uuid::Uuid::new_v4()),
        auto_offset_reset: "earliest".into(),
        poll_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let consumer = KafkaConsumer::new(consumer_config).await.unwrap();
    consumer.subscribe(&[&topic]).unwrap();

    let deserializer = JsonDeserializer;
    let mut received = Vec::new();

    // Wait for partition assignment (polls drive the rebalance)
    wait_for_assignment(&consumer, 20);

    for _ in 0..30 {
        match consumer.poll(&deserializer).unwrap() {
            Some(msg) => received.push(msg),
            None => continue,
        }
    }

    assert_eq!(received.len(), 15);
    admin.delete_topic(&topic).await.ok();
}

// ─── Consumer Group Rebalance ───────────────────────────────────

#[tokio::test]
#[ignore = "requires running Kafka at localhost:9092"]
async fn test_consumer_group_rebalance() {
    init_logging();
    wait_for_kafka().await.expect("Kafka not available");

    let topic = test_topic("rebalance");
    let admin = TopicAdmin::new("localhost:9092").unwrap();
    admin.ensure_topic(&topic, 2, 1).await.unwrap();

    let group_id = format!("test-rebalance-{}", uuid::Uuid::new_v4());

    // Produce 10 messages with varying keys
    let producer_config = KafkaProducerConfig::default();
    let producer = KafkaProducer::new(producer_config).await.unwrap();
    let serializer = JsonSerializer;
    for i in 0..10 {
        let value = serde_json::json!({"n": i});
        let payload = serializer.serialize(&value).unwrap();
        producer
            .send(
                &topic,
                Some(format!("key-{}", i).as_bytes()),
                &payload,
                None,
            )
            .await
            .unwrap();
    }
    producer.flush().await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Consumer 1: subscribe and get assigned
    let consumer1 = KafkaConsumer::new(KafkaConsumerConfig {
        bootstrap_servers: "localhost:9092".into(),
        group_id: group_id.clone(),
        auto_offset_reset: "earliest".into(),
        poll_timeout: Duration::from_millis(200),
        ..Default::default()
    })
    .await
    .unwrap();
    consumer1.subscribe(&[&topic]).unwrap();
    wait_for_assignment(&consumer1, 80);

    let assigned1 = consumer1.assigned_partitions();
    assert!(!assigned1.is_empty(), "Consumer 1 should get partitions");
    eprintln!("C1 assigned: {:?}", assigned1);

    // Consumer 2: join same group (triggers rebalance in background)
    let consumer2 = KafkaConsumer::new(KafkaConsumerConfig {
        bootstrap_servers: "localhost:9092".into(),
        group_id: group_id.clone(),
        auto_offset_reset: "earliest".into(),
        poll_timeout: Duration::from_millis(100),
        ..Default::default()
    })
    .await
    .unwrap();
    consumer2.subscribe(&[&topic]).unwrap();

    // Poll both consumers to drive the rebalance protocol.
    // BaseConsumer requires polling to drive the group coordination
    // callbacks (JoinGroup, SyncGroup) running in background threads.
    // We must continue polling after C2 is assigned, because C1 still
    // needs to complete its rejoin to get its new partition set.
    let deserializer = JsonDeserializer;
    for _ in 0..200 {
        let _ = consumer1.poll(&deserializer);
        let _ = consumer2.poll(&deserializer);
        let a1 = consumer1.assigned_partitions();
        let a2 = consumer2.assigned_partitions();
        let total = a1.len() + a2.len();
        // Wait until both have partitions AND total covers all 2 partitions
        if !a1.is_empty() && !a2.is_empty() && total >= 2 {
            eprintln!("Rebalance stabilised: C1={:?}, C2={:?}", a1, a2);
            break;
        }
    }

    let assigned1 = consumer1.assigned_partitions();
    let assigned2 = consumer2.assigned_partitions();
    eprintln!("C1 final assigned: {:?}", assigned1);
    eprintln!("C2 final assigned: {:?}", assigned2);

    // Both consumers together should cover all 2 partitions
    // (they may overlap briefly during rebalance, but should stabilize)
    let total_partitions = assigned1.len() + assigned2.len();
    eprintln!("Total partitions: {}", total_partitions);
    assert!(
        total_partitions >= 2,
        "Expected at least 2 partitions total across consumers, got {}",
        total_partitions
    );

    // Verify partitions don't overlap
    let mut all_parts: std::collections::HashSet<(String, i32)> =
        std::collections::HashSet::new();
    for p in &assigned1 {
        assert!(all_parts.insert(p.clone()), "Duplicate partition {:?}", p);
    }
    for p in &assigned2 {
        assert!(all_parts.insert(p.clone()), "Duplicate partition {:?}", p);
    }

    admin.delete_topic(&topic).await.ok();
}
