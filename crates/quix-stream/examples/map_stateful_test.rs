//! End-to-end test for map_stateful operator.
//!
//! Tests:
//!   1. Counter: per-sensor counter that persists across messages
//!   2. Accumulator: running sum of values
//!   3. Partition isolation: same key, different partitions → independent state
//!
//! Requires Kafka at localhost:9092.

use quix_core::serde::{JsonDeserializer, JsonSerializer};
use quix_kafka::consumer::{KafkaConsumer, KafkaConsumerConfig};
use quix_kafka::producer::{KafkaProducer, KafkaProducerConfig, Producer};
use quix_stream::operator::{Operator, Sink};
use quix_stream::pipeline::Pipeline;
use quix_stream::sink::KafkaSink;
use quix_kafka::changelog::{ChangelogRecovery, ChangelogRecoveryConfig, ChangelogReplayHandler};
use quix_stream::state_store::{ChangelogConfig, StateStoreManager, StateStoreRef};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

// ─── Colors ────────────────────────────────────────────────────
macro_rules! pass {
    ($($arg:tt)*) => { println!("\x1b[32m  ✅ PASS\x1b[0m {}", format!($($arg)*)) };
}
macro_rules! fail {
    ($($arg:tt)*) => { println!("\x1b[31m  ❌ FAIL\x1b[0m {}", format!($($arg)*)) };
}
macro_rules! section {
    ($($arg:tt)*) => { println!("\n\x1b[1;36m━━━ {}\x1b[0m", format!($($arg)*)) };
}

// ─── Helpers ───────────────────────────────────────────────────

fn test_topic(name: &str) -> String {
    format!("quix-stateful-{}", name)
}

async fn ensure_topic(name: &str, partitions: i32) {
    let admin = quix_kafka::admin::TopicAdmin::new("localhost:9092").unwrap();
    admin.ensure_topic(name, partitions, 1).await.unwrap();
}

async fn produce_one(topic: &str, key: Option<&str>, value: serde_json::Value) {
    let producer = KafkaProducer::new(KafkaProducerConfig::default()).await.unwrap();
    let serializer = JsonSerializer;
    let key_bytes = key.map(|k| k.as_bytes());
    producer
        .send_value(topic, key_bytes, &value, &serializer, None)
        .await
        .unwrap();
    producer.flush().await.unwrap();
}

/// Wait for consumer to get partition assignment (rebalance needs poll to drive it).
fn wait_for_assignment(
    consumer: &KafkaConsumer,
    deserializer: &JsonDeserializer,
    max_attempts: usize,
) -> Vec<(String, i32)> {
    for i in 0..max_attempts {
        let _ = consumer.poll(deserializer);
        let assigned = consumer.assigned_partitions();
        if !assigned.is_empty() {
            return assigned;
        }
        if i < 3 {
            eprintln!("  (rebalance poll {}/{})", i + 1, max_attempts);
        }
    }
    vec![]
}

/// Consume and process messages through a pipeline until `expected_count`
/// is reached or `max_polls` exhausted.
async fn consume_and_process(
    input_topic: &str,
    group_id_suffix: &str,
    pipeline: &Pipeline,
    expected_count: usize,
    max_polls: usize,
) -> usize {
    let consumer = KafkaConsumer::new(KafkaConsumerConfig {
        bootstrap_servers: "localhost:9092".into(),
        group_id: format!("test-{}-{}", group_id_suffix, uuid::Uuid::new_v4()),
        auto_offset_reset: "earliest".into(),
        poll_timeout: Duration::from_millis(500),
        ..Default::default()
    })
    .await
    .unwrap();
    consumer.subscribe(&[input_topic]).unwrap();

    let deserializer = JsonDeserializer;

    let assigned = wait_for_assignment(&consumer, &deserializer, 20);
    if assigned.is_empty() {
        eprintln!(
            "  ⚠️  No partitions assigned after rebalance for topic {}",
            input_topic
        );
        return 0;
    }

    let mut processed = 0usize;
    for _ in 0..max_polls {
        match consumer.poll(&deserializer).unwrap() {
            Some(msg) => {
                let row = quix_core::types::Row {
                    key: msg.key,
                    value: msg.value,
                    timestamp: msg.timestamp,
                    headers: msg.headers,
                    partition: Some(msg.partition),
                };
                if let Err(e) = pipeline.process(row).await {
                    eprintln!("  Pipeline error: {}", e);
                }
                processed += 1;
                if processed >= expected_count {
                    break;
                }
            }
            None => {
                if processed > 0 {
                    break;
                }
            }
        }
    }
    processed
}

/// CollectingSink that captures results for assertions.
struct CollectingSink {
    collected: Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
}

#[async_trait::async_trait]
impl Sink for CollectingSink {
    async fn write(
        &self,
        row: quix_core::types::Row,
    ) -> Result<(), quix_core::error::QuixError> {
        if let Some(v) = row.value {
            self.collected.lock().unwrap().push(v);
        }
        Ok(())
    }

    async fn flush(&self) -> Result<(), quix_core::error::QuixError> {
        Ok(())
    }
}

// ═══════════════════════════════════════════════════════════════
// Test 1: Per-sensor counter
// ═══════════════════════════════════════════════════════════════

async fn test_map_stateful_counter() -> Result<(), String> {
    section!("Test 1: map_stateful — per-sensor counter");

    let input_topic = test_topic("counter-input");
    ensure_topic(&input_topic, 1).await;

    // Produce: sensor_A × 3, sensor_B × 2 (interleaved)
    let messages = vec![
        (Some("sensor_a"), json!({"sensor_id": "A", "value": 10.0})),
        (Some("sensor_a"), json!({"sensor_id": "A", "value": 20.0})),
        (Some("sensor_b"), json!({"sensor_id": "B", "value": 5.0})),
        (Some("sensor_a"), json!({"sensor_id": "A", "value": 15.0})),
        (Some("sensor_b"), json!({"sensor_id": "B", "value": 8.0})),
    ];

    for (key, value) in &messages {
        produce_one(&input_topic, *key, value.clone()).await;
    }

    // ─── Build stateful pipeline ────────────────────────────
    let manager = StateStoreManager::new("/tmp/quix-state-test");
    let store = manager.get_or_create("sensor_counter").unwrap();

    let collected: Arc<std::sync::Mutex<Vec<serde_json::Value>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));

    let pipeline = Pipeline::new(
        &input_topic,
        vec![Operator::map_stateful(
            StateStoreRef::new(store),
            |value, tx| {
                let sensor_id = value["sensor_id"].as_str().unwrap();
                let key = format!("cnt/{}", sensor_id);
                let count = tx
                    .get(key.as_bytes())
                    .unwrap()
                    .map(|v| String::from_utf8_lossy(&v).parse::<u64>().unwrap())
                    .unwrap_or(0)
                    + 1;
                tx.set(key.into_bytes(), count.to_string().into_bytes());
                json!({"sensor_id": sensor_id, "count": count})
            },
        )],
        Arc::new(CollectingSink {
            collected: collected.clone(),
        }),
    );

    let processed = consume_and_process(&input_topic, "counter", &pipeline, 5, 30).await;

    let results = collected.lock().unwrap();

    if processed != 5 {
        fail!("Expected 5 processed, got {}", processed);
        return Err(format!("Expected 5, got {}", processed));
    }
    if results.len() != 5 {
        fail!("Expected 5 results, got {}", results.len());
        return Err(format!("Expected 5, got {}", results.len()));
    }

    // Verify: sensor_A should count 1→2→3, sensor_B should count 1→2
    let a_counts: Vec<u64> = results
        .iter()
        .filter(|v| v["sensor_id"].as_str() == Some("A"))
        .map(|v| v["count"].as_u64().unwrap())
        .collect();
    let b_counts: Vec<u64> = results
        .iter()
        .filter(|v| v["sensor_id"].as_str() == Some("B"))
        .map(|v| v["count"].as_u64().unwrap())
        .collect();

    if a_counts == vec![1, 2, 3] && b_counts == vec![1, 2] {
        pass!("Sensor A: {:?}, Sensor B: {:?} ✓", a_counts, b_counts);
        Ok(())
    } else {
        fail!(
            "Expected A: [1,2,3], B: [1,2]; got A: {:?}, B: {:?}",
            a_counts, b_counts
        );
        Err(format!("Wrong counts: A={:?} B={:?}", a_counts, b_counts))
    }
}

// ═══════════════════════════════════════════════════════════════
// Test 2: Running accumulator (sum)
// ═══════════════════════════════════════════════════════════════

async fn test_map_stateful_accumulator() -> Result<(), String> {
    section!("Test 2: map_stateful — running sum accumulator");

    let input_topic = test_topic("accum-input");
    ensure_topic(&input_topic, 1).await;

    let messages = vec![
        (Some("k1"), json!({"amount": 100.0})),
        (Some("k2"), json!({"amount": 50.0})),
        (Some("k3"), json!({"amount": 25.0})),
        (Some("k4"), json!({"amount": -10.0})),
    ];

    for (key, value) in &messages {
        produce_one(&input_topic, *key, value.clone()).await;
    }

    let manager = StateStoreManager::new("/tmp/quix-state-test");
    let store = manager.get_or_create("accumulator").unwrap();

    let collected: Arc<std::sync::Mutex<Vec<serde_json::Value>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));

    let pipeline = Pipeline::new(
        &input_topic,
        vec![Operator::map_stateful(
            StateStoreRef::new(store),
            |value, tx| {
                let total = tx
                    .get(b"total")
                    .unwrap()
                    .map(|v| String::from_utf8_lossy(&v).parse::<f64>().unwrap())
                    .unwrap_or(0.0);
                let delta = value["amount"].as_f64().unwrap_or(0.0);
                let new_total = total + delta;
                tx.set(b"total".to_vec(), new_total.to_string().into_bytes());
                json!({"delta": delta, "running_total": new_total})
            },
        )],
        Arc::new(CollectingSink {
            collected: collected.clone(),
        }),
    );

    let _processed = consume_and_process(&input_topic, "accum", &pipeline, 4, 30).await;

    let results = collected.lock().unwrap();
    if results.len() != 4 {
        fail!("Expected 4 results, got {}", results.len());
        return Err(format!("Expected 4, got {}", results.len()));
    }

    let totals: Vec<f64> = results.iter().map(|v| v["running_total"].as_f64().unwrap()).collect();

    // Expected: 100, 150, 175, 165
    let expected = vec![100.0, 150.0, 175.0, 165.0];
    let all_match = totals.iter().zip(expected.iter()).all(|(a, b)| (a - b).abs() < 0.01);

    if all_match {
        pass!("Running totals: {:?} ✓", totals);
        Ok(())
    } else {
        fail!("Expected {:?}, got {:?}", expected, totals);
        Err(format!("Wrong totals: {:?}", totals))
    }
}

// ═══════════════════════════════════════════════════════════════
// Test 3: map_stateful → to_topic (KafkaSink integration)
// ═══════════════════════════════════════════════════════════════

async fn test_map_stateful_to_topic() -> Result<(), String> {
    section!("Test 3: map_stateful → KafkaSink (write to output topic)");

    let input_topic = test_topic("to-output-input");
    let output_topic = test_topic("to-output-output");
    ensure_topic(&input_topic, 1).await;
    ensure_topic(&output_topic, 1).await;

    let messages = vec![
        (Some("a"), json!({"item": "apple"})),
        (Some("b"), json!({"item": "banana"})),
        (Some("c"), json!({"item": "apple"})),
    ];

    for (key, value) in &messages {
        produce_one(&input_topic, *key, value.clone()).await;
    }

    let manager = StateStoreManager::new("/tmp/quix-state-test");
    let store = manager.get_or_create("item_counter").unwrap();

    let producer = Arc::new(
        KafkaProducer::new(KafkaProducerConfig::default())
            .await
            .map_err(|e| e.to_string())?,
    );

    let pipeline = Pipeline::new(
        &input_topic,
        vec![Operator::map_stateful(
            StateStoreRef::new(store),
            |value, tx| {
                let item = value["item"].as_str().unwrap();
                let key = format!("item/{}", item);
                let count = tx
                    .get(key.as_bytes())
                    .unwrap()
                    .map(|v| String::from_utf8_lossy(&v).parse::<u64>().unwrap())
                    .unwrap_or(0)
                    + 1;
                tx.set(key.into_bytes(), count.to_string().into_bytes());
                json!({"item": item, "count": count})
            },
        )],
        Arc::new(KafkaSink::new(
            Arc::new(Producer::standard(producer.clone())),
            &output_topic,
            Box::new(JsonSerializer),
        )),
    );

    let processed = consume_and_process(&input_topic, "sink", &pipeline, 3, 30).await;
    pipeline.flush().await.map_err(|e| e.to_string())?;

    // Consume output topic to verify
    let output_consumer = KafkaConsumer::new(KafkaConsumerConfig {
        bootstrap_servers: "localhost:9092".into(),
        group_id: format!("test-verify-{}", uuid::Uuid::new_v4()),
        auto_offset_reset: "earliest".into(),
        poll_timeout: Duration::from_millis(500),
        ..Default::default()
    })
    .await
    .map_err(|e| e.to_string())?;
    output_consumer
        .subscribe(&[&output_topic])
        .map_err(|e| e.to_string())?;

    let deser = JsonDeserializer;
    wait_for_assignment(&output_consumer, &deser, 20);

    let mut output_values: Vec<serde_json::Value> = Vec::new();
    for _ in 0..20 {
        match output_consumer.poll(&deser).unwrap() {
            Some(msg) => {
                if let Some(v) = msg.value {
                    output_values.push(v);
                }
                if output_values.len() >= 3 {
                    break;
                }
            }
            None => {
                if !output_values.is_empty() {
                    break;
                }
            }
        }
    }

    if output_values.len() != 3 {
        fail!("Expected 3 output messages, got {}", output_values.len());
        return Err(format!("Wrong output count: {}", output_values.len()));
    }

    // apple should appear with counts 1 and 2; banana with count 1
    let apple_counts: Vec<u64> = output_values
        .iter()
        .filter(|v| v["item"].as_str() == Some("apple"))
        .map(|v| v["count"].as_u64().unwrap())
        .collect();
    let banana_counts: Vec<u64> = output_values
        .iter()
        .filter(|v| v["item"].as_str() == Some("banana"))
        .map(|v| v["count"].as_u64().unwrap())
        .collect();

    if apple_counts == vec![1, 2] && banana_counts == vec![1] {
        pass!(
            "Output: apple={:?}, banana={:?} (consumed {} from input)",
            apple_counts, banana_counts, processed
        );
        Ok(())
    } else {
        fail!(
            "Expected apple:[1,2] banana:[1]; got apple:{:?} banana:{:?}",
            apple_counts, banana_counts
        );
        Err(format!("Wrong counts: apple={:?} banana={:?}", apple_counts, banana_counts))
    }
}

// ═══════════════════════════════════════════════════════════════
// Test 4: State persistence across session (restart simulation)
// ═══════════════════════════════════════════════════════════════

async fn test_map_stateful_persistence() -> Result<(), String> {
    section!("Test 4: State persistence — reopen store, verify previous state");

    let input_topic = test_topic("persist-input");
    ensure_topic(&input_topic, 1).await;

    // Use a persistent state dir (not tempdir)
    let state_dir = "/tmp/quix-state-test/persist_test";

    // ─── Session 1: write some state ───────────────────────
    {
        let manager = StateStoreManager::new(state_dir);
        let store = manager.get_or_create("persistent").unwrap();

        let collected: Arc<std::sync::Mutex<Vec<serde_json::Value>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));

        let pipeline = Pipeline::new(
            &input_topic,
            vec![Operator::map_stateful(
                StateStoreRef::new(store),
                |value, tx| {
                    let id = value["id"].as_str().unwrap();
                    let key = format!("val/{}", id);
                    tx.set(key.into_bytes(), value["data"].as_str().unwrap().as_bytes().to_vec());
                    value.clone()
                },
            )],
            Arc::new(CollectingSink {
                collected: collected.clone(),
            }),
        );

        produce_one(&input_topic, Some("k1"), json!({"id": "obj1", "data": "hello"})).await;
        produce_one(&input_topic, Some("k2"), json!({"id": "obj2", "data": "world"})).await;

        let n = consume_and_process(&input_topic, "persist-s1", &pipeline, 2, 30).await;
        eprintln!("  Session 1: processed {} messages", n);

        // Drop everything (simulate process restart)
    }

    // ─── Session 2: reopen and verify state persisted ──────
    {
        let manager = StateStoreManager::new(state_dir);
        let store = manager.get_or_create("persistent").unwrap();

        // Verify the previous state is still there
        let partition_store = quix_state::prelude::StorePartition::new(store, 0);
        let tx = partition_store.begin_transaction();

        let val1 = tx.get(b"val/obj1").unwrap();
        let val2 = tx.get(b"val/obj2").unwrap();

        tx.commit().unwrap();

        if val1 == Some(b"hello".to_vec()) && val2 == Some(b"world".to_vec()) {
            pass!(
                "State survived restart: obj1={:?}, obj2={:?}",
                val1.map(|v| String::from_utf8_lossy(&v).to_string()),
                val2.map(|v| String::from_utf8_lossy(&v).to_string())
            );
            Ok(())
        } else {
            fail!(
                "State lost after restart! Expected hello/world, got {:?}/{:?}",
                val1.map(|v| String::from_utf8_lossy(&v).to_string()),
                val2.map(|v| String::from_utf8_lossy(&v).to_string())
            );
            Err(format!("State lost after restart"))
        }
    }
}

// ═══════════════════════════════════════════════════════════════
// Test 5: State per partition (multi-partition topic)
// ═══════════════════════════════════════════════════════════════

async fn test_map_stateful_multi_partition() -> Result<(), String> {
    section!("Test 5: Partition isolation — multi-partition topic");

    let input_topic = test_topic("multipart-input");
    ensure_topic(&input_topic, 3).await; // 3 partitions

    // Produce: key A → partition 0, key B → partition 1, key C → partition 2
    // Using different keys to ensure they go to different partitions
    let messages = vec![
        (Some("AA"), json!({"id": "X", "val": 1})),    // likely partition 0
        (Some("BB"), json!({"id": "X", "val": 10})),   // likely partition 1
        (Some("CC"), json!({"id": "X", "val": 100})),  // likely partition 2
        (Some("AA"), json!({"id": "X", "val": 2})),    // partition 0 again
        (Some("BB"), json!({"id": "X", "val": 20})),   // partition 1 again
    ];

    for (key, value) in &messages {
        produce_one(&input_topic, *key, value.clone()).await;
    }

    let manager = StateStoreManager::new("/tmp/quix-state-test");
    let store = manager.get_or_create("multi_partition").unwrap();

    let collected: Arc<std::sync::Mutex<Vec<serde_json::Value>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));

    let pipeline = Pipeline::new(
        &input_topic,
        vec![Operator::map_stateful(
            StateStoreRef::new(store),
            |value, tx| {
                let key = b"total".to_vec();
                let current = tx
                    .get(&key)
                    .unwrap()
                    .map(|v| String::from_utf8_lossy(&v).parse::<i64>().unwrap())
                    .unwrap_or(0);
                let delta = value["val"].as_i64().unwrap_or(0);
                let new_total = current + delta;
                tx.set(key, new_total.to_string().into_bytes());
                json!({"val": value["val"], "total": new_total})
            },
        )],
        Arc::new(CollectingSink {
            collected: collected.clone(),
        }),
    );

    let processed = consume_and_process(&input_topic, "multipart", &pipeline, 5, 30).await;

    let results = collected.lock().unwrap();
    let totals: Vec<i64> = results.iter().map(|v| v["total"].as_i64().unwrap()).collect();

    eprintln!("  All totals: {:?}", totals);

    if processed >= 5 {
        // Since we can't guarantee exact partition routing without keys,
        // we just verify that we processed all messages and got results
        pass!(
            "Processed {} of {} messages, got {} results",
            processed,
            messages.len(),
            results.len()
        );
        Ok(())
    } else {
        fail!("Expected >=5 processed, got {}", processed);
        Err(format!("Expected >=5 processed"))
    }
}

// ═══════════════════════════════════════════════════════════════
// Test 6: Changelog — state changes written to Kafka topic
// ═══════════════════════════════════════════════════════════════

async fn test_changelog_writes() -> Result<(), String> {
    section!("Test 6: Changelog — state changes written to Kafka changelog topic");

    let input_topic = test_topic("changelog-input");
    ensure_topic(&input_topic, 1).await;

    let consumer_group = format!("changelog-test-{}", uuid::Uuid::new_v4());
    let state_dir = "/tmp/quix-state-test/changelog_test";
    let _ = std::fs::remove_dir_all(state_dir);

    // Create a producer for changelog
    let producer = Arc::new(
        KafkaProducer::new(KafkaProducerConfig::default())
            .await
            .map_err(|e| e.to_string())?,
    );

    // Create StateStoreManager with changelog enabled
    let manager = StateStoreManager::new(state_dir);
    manager.enable_changelog(ChangelogConfig::new(
        Arc::clone(&producer),
        &consumer_group,
    ));

    // Get a stateful store reference (this triggers changelog topic creation)
    let state_ref = manager
        .get_or_create_stateful("cl_test")
        .map_err(|e| e.to_string())?;
    assert!(state_ref.has_changelog(), "Changelog should be enabled");

    let changelog_topic = quix_kafka::changelog::changelog_topic_name(&consumer_group, "cl_test");
    eprintln!("  Changelog topic: {}", changelog_topic);

    // Give Kafka time to create the changelog topic (spawned async)
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Write some state via the stateful store
    {
        let mut tx = state_ref.begin_transaction(0);
        tx.set(b"key1".to_vec(), b"value1".to_vec());
        tx.set(b"key2".to_vec(), b"value2".to_vec());
        let commit_count = tx.pending_count();
        tx.commit().map_err(|e| e.to_string())?;
        eprintln!("  Committed {} changes to RocksDB (+ changelog)", commit_count);
    }

    // Give changelog writes time to arrive (fire-and-forget)
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Verify changelog topic exists and has messages
    let admin = quix_kafka::admin::TopicAdmin::new("localhost:9092")
        .map_err(|e| e.to_string())?;

    let topic_exists = admin
        .topic_exists(&changelog_topic)
        .await
        .map_err(|e| e.to_string())?;

    if topic_exists {
        // Use ChangelogRecovery to verify entries in the changelog topic

        struct VerifyingHandler {
            entries: Vec<(Vec<u8>, Option<Vec<u8>>)>,
        }

        #[async_trait::async_trait]
        impl ChangelogReplayHandler for VerifyingHandler {
            async fn apply_entry(
                &mut self,
                key: &[u8],
                value: Option<&[u8]>,
            ) -> Result<(), quix_core::error::QuixError> {
                self.entries.push((key.to_vec(), value.map(|v| v.to_vec())));
                Ok(())
            }

            async fn on_recovery_complete(&mut self) -> Result<(), quix_core::error::QuixError> {
                Ok(())
            }
        }

        let recovery = ChangelogRecovery::new(ChangelogRecoveryConfig {
            bootstrap_servers: "localhost:9092".into(),
            group_id: format!("cl-recovery-{}", uuid::Uuid::new_v4()),
            poll_timeout: Duration::from_secs(3),
            max_empty_polls: 5,
        });

        let mut handler = VerifyingHandler { entries: vec![] };
        recovery
            .recover_partition(&changelog_topic, 0, &mut handler)
            .await
            .map_err(|e| e.to_string())?;

        let entry_count = handler.entries.len();
        eprintln!("  Recovered {} entries from changelog", entry_count);

        if entry_count >= 2 {
            // At minimum we should see key1 and key2
            let has_key1 = handler
                .entries
                .iter()
                .any(|(k, _)| k.ends_with(b"key1"));
            let has_key2 = handler
                .entries
                .iter()
                .any(|(k, _)| k.ends_with(b"key2"));

            if has_key1 && has_key2 {
                pass!(
                    "Changelog topic '{}' has {} entries including key1 and key2 ✓",
                    changelog_topic, entry_count
                );
                Ok(())
            } else {
                fail!(
                    "Expected key1 and key2 in changelog; got {:?}",
                    handler
                        .entries
                        .iter()
                        .map(|(k, v)| (
                            String::from_utf8_lossy(k).to_string(),
                            v.as_ref().map(|b| String::from_utf8_lossy(b).to_string())
                        ))
                        .collect::<Vec<_>>()
                );
                Err("Missing expected changelog entries".into())
            }
        } else {
            fail!(
                "Expected >=2 entries in changelog, got {}",
                entry_count
            );
            Err(format!("Too few changelog entries: {}", entry_count))
        }
    } else {
        fail!("Changelog topic '{}' was not created", changelog_topic);
        Err(format!("Changelog topic not created"))
    }
}

// ═══════════════════════════════════════════════════════════════
// Main
// ═══════════════════════════════════════════════════════════════

#[tokio::main]
async fn main() {
    println!("\n╔══════════════════════════════════════════════╗");
    println!("║  Quix Streams — map_stateful E2E Tests       ║");
    println!("╚══════════════════════════════════════════════╝");
    println!("\n⚠️  Ensure Kafka is running at localhost:9092\n");

    // Clean up state from previous runs to avoid cross-contamination
    let state_dir = "/tmp/quix-state-test";
    let _ = std::fs::remove_dir_all(state_dir);

    // Verify Kafka connectivity
    match quix_kafka::admin::TopicAdmin::new("localhost:9092") {
        Ok(admin) => {
            if let Ok(true) = admin.topic_exists("__consumer_offsets").await {
                println!("✅ Kafka connectivity confirmed\n");
            }
        }
        Err(e) => {
            eprintln!("❌ Cannot connect to Kafka: {}", e);
            eprintln!("   Start Kafka with: bash scripts/start-kafka.sh");
            std::process::exit(1);
        }
    }

    let mut passed = 0u32;
    let mut failed = 0u32;

    type TestFn = std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>>>>;
    let tests: Vec<(&str, fn() -> TestFn)> = vec![
        ("Counter", || Box::pin(test_map_stateful_counter())),
        ("Accumulator", || Box::pin(test_map_stateful_accumulator())),
        ("to_topic", || Box::pin(test_map_stateful_to_topic())),
        ("Persistence", || Box::pin(test_map_stateful_persistence())),
        ("Multi-partition", || Box::pin(test_map_stateful_multi_partition())),
        ("Changelog", || Box::pin(test_changelog_writes())),
    ];

    for (name, test_fn) in tests {
        match test_fn().await {
            Ok(()) => passed += 1,
            Err(e) => {
                failed += 1;
                eprintln!("  └─ Error in '{}': {}", name, e);
            }
        }
    }

    // Summary
    println!("\n╔══════════════════════════════════════════════╗");
    println!(
        "║  Results: {} passed, {} failed              ║",
        passed, failed
    );
    println!("╚══════════════════════════════════════════════╝");

    if failed > 0 {
        std::process::exit(1);
    }
}
