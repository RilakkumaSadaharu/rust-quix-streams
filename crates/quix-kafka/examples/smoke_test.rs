//! Smoke test: verify KafkaConsumer and KafkaProducer work end-to-end.

use quix_kafka::prelude::*;
use quix_core::serde::{JsonSerializer, JsonDeserializer};
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Init tracing
    tracing_subscriber::fmt()
        .with_env_filter("quix=info")
        .init();

    let topic = "quix-smoke-test";
    let group_id = "quix-smoke-group";

    println!("=== Step 1: Create topic '{}' ===", topic);
    let admin = TopicAdmin::new("localhost:9092")?;
    if admin.topic_exists(topic).await? {
        admin.delete_topic(topic).await?;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    admin.create_topic(topic, 3, 1, None).await?;
    println!("  Topic created with 3 partitions");

    // ─── Produce ───────────────────────────────────────────
    println!("\n=== Step 2: Produce 10 messages ===");
    let producer = KafkaProducer::new(KafkaProducerConfig {
        bootstrap_servers: "localhost:9092".into(),
        enable_idempotence: false,
        ..Default::default()
    })
    .await?;

    let serializer = JsonSerializer;
    for i in 0..10 {
        let value = serde_json::json!({
            "id": i,
            "sensor": format!("sensor_{}", i % 3),
            "reading": 20.0 + (i as f64) * 5.0,
            "timestamp": chrono::Utc::now().timestamp_millis(),
        });
        let key = format!("key_{}", i % 3);
        producer
            .send_value(topic, Some(key.as_bytes()), &value, &serializer, None)
            .await?;
        println!("  Produced: id={}, sensor=sensor_{}, reading={:.1}", i, i % 3, 20.0 + (i as f64) * 5.0);
    }
    producer.flush().await?;
    println!("  Done producing");

    // ─── Consume ───────────────────────────────────────────
    println!("\n=== Step 3: Consume messages ===");
    let consumer = KafkaConsumer::new(KafkaConsumerConfig {
        bootstrap_servers: "localhost:9092".into(),
        group_id: group_id.into(),
        auto_offset_reset: "earliest".into(),
        poll_timeout: Duration::from_millis(500),
        ..Default::default()
    })
    .await?;

    consumer.subscribe(&[topic])?;
    println!("  Subscribed, group='{}'", group_id);

    // Poll repeatedly until partition assignment is complete
    // (recv() internally calls poll() which triggers rebalance)
    let deserializer = JsonDeserializer;
    println!("  Waiting for partition assignment (polling to trigger rebalance)...");
    for i in 0..30 {
        match consumer.poll(&deserializer) {
            Ok(Some(msg)) => {
                println!("  (early msg during assignment: offset={})", msg.offset);
            }
            Ok(None) => {} // timeout, keep waiting
            Err(e) => println!("  Poll error: {}", e),
        }
        let assigned = consumer.assigned_partitions();
        if !assigned.is_empty() {
            println!("  Assigned partitions after {} polls: {:?}", i + 1, assigned);
            break;
        }
        if i == 29 {
            println!("  WARNING: No partitions assigned after 30 polls");
        }
    }

    // Now consume the actual messages
    let mut received = Vec::new();
    println!("  Polling for messages...");

    for attempt in 0..30 {
        match consumer.poll(&deserializer)? {
            Some(msg) => {
                let v = msg.value.as_ref().unwrap();
                println!(
                    "  ← [p{} @{}] id={}, sensor={}, reading={}",
                    msg.partition,
                    msg.offset,
                    v["id"],
                    v["sensor"],
                    v["reading"],
                );
                received.push(msg);
            }
            None => {
                if received.is_empty() {
                    println!("  (no message on attempt {})", attempt + 1);
                } else {
                    println!("  (timeout after {} messages — stream done)", received.len());
                    break;
                }
            }
        }
        if received.len() >= 10 {
            break;
        }
    }

    // ─── Verify ────────────────────────────────────────────
    println!("\n=== Step 4: Verify ===");
    assert_eq!(received.len(), 10, "Expected 10 messages, got {}", received.len());

    let mut partitions_seen = std::collections::HashSet::new();
    let mut ids_seen = std::collections::HashSet::new();
    for msg in &received {
        partitions_seen.insert(msg.partition);
        ids_seen.insert(msg.value.as_ref().unwrap()["id"].as_i64().unwrap());
    }

    println!("  Received {} messages across {} partitions", received.len(), partitions_seen.len());
    println!("  Partitions: {:?}", partitions_seen);

    let mut sorted_ids: Vec<i64> = ids_seen.into_iter().collect();
    sorted_ids.sort();
    assert_eq!(sorted_ids, (0..10).collect::<Vec<i64>>(), "All 10 unique IDs should be present");

    // ─── Commit ────────────────────────────────────────────
    println!("\n=== Step 5: Commit offsets ===");
    let mut max_offsets: std::collections::HashMap<(String, i32), i64> = std::collections::HashMap::new();
    for msg in &received {
        let key = (msg.topic.clone(), msg.partition);
        let entry = max_offsets.entry(key).or_insert(0);
        *entry = (*entry).max(msg.offset);
    }
    consumer.commit_offsets(&max_offsets)?;
    println!("  Committed: {:?}", max_offsets);

    // ─── Cleanup ───────────────────────────────────────────
    println!("\n=== Step 6: Cleanup ===");
    admin.delete_topic(topic).await?;
    println!("  Topic deleted");

    println!("\n✅ ALL CHECKS PASSED — Consumer & Producer work correctly!");
    Ok(())
}
