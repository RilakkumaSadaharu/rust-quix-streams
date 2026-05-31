//! End-to-end test program for StreamingDataFrame operators.
//!
//! Tests: filter, map, flat_map, to_topic, and multi-pipeline execution.
//! This requires a running Kafka at localhost:9092.

use quix_core::serde::{JsonDeserializer, JsonSerializer};
use quix_kafka::consumer::{KafkaConsumer, KafkaConsumerConfig};
use quix_kafka::producer::{KafkaProducer, KafkaProducerConfig, Producer};
use quix_stream::operator::{Operator, PrintSink, Sink};
use quix_stream::pipeline::Pipeline;
use quix_stream::sink::KafkaSink;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

// ─── Colors for test output ────────────────────────────────────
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
    format!("quix-test-{}", name)
}

async fn ensure_topic(name: &str, partitions: i32) {
    let admin = quix_kafka::admin::TopicAdmin::new("localhost:9092").unwrap();
    admin.ensure_topic(name, partitions, 1).await.unwrap();
}

async fn produce_messages(
    topic: &str,
    messages: &[(Option<&str>, serde_json::Value)],
) {
    let producer = KafkaProducer::new(KafkaProducerConfig::default()).await.unwrap();
    let serializer = JsonSerializer;
    for (key, value) in messages {
        let key_bytes = key.map(|k| k.as_bytes());
        producer
            .send_value(topic, key_bytes, value, &serializer, None)
            .await
            .unwrap();
    }
    producer.flush().await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
}

/// Wait for consumer to get partition assignment (rebalance needs poll to drive it).
/// Returns the assigned partitions.
fn wait_for_assignment(
    consumer: &KafkaConsumer,
    deserializer: &JsonDeserializer,
    max_attempts: usize,
) -> Vec<(String, i32)> {
    for i in 0..max_attempts {
        // Poll to drive rebalance callbacks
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

    // Drive rebalance until we have partitions assigned
    let assigned = wait_for_assignment(&consumer, &deserializer, 20);
    if assigned.is_empty() {
        eprintln!("  ⚠️  No partitions assigned after rebalance for topic {}", input_topic);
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
                // Timeout with no message — if we already have some messages, we're done
                if processed > 0 {
                    break;
                }
                // Otherwise keep polling (rebalance may still be in progress)
            }
        }
    }
    processed
}

async fn consume_all(topic: &str, max_wait_secs: u64) -> Vec<quix_core::types::Message> {
    let consumer = KafkaConsumer::new(KafkaConsumerConfig {
        bootstrap_servers: "localhost:9092".into(),
        group_id: format!("test-consumer-{}", uuid::Uuid::new_v4()),
        auto_offset_reset: "earliest".into(),
        poll_timeout: Duration::from_millis(500),
        ..Default::default()
    })
    .await
    .unwrap();
    consumer.subscribe(&[topic]).unwrap();

    let deserializer = JsonDeserializer;

    // Wait for assignment
    wait_for_assignment(&consumer, &deserializer, 20);

    let mut received = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(max_wait_secs);
    while tokio::time::Instant::now() < deadline {
        match consumer.poll(&deserializer).unwrap() {
            Some(msg) => received.push(msg),
            None => {
                if !received.is_empty() {
                    break;
                }
            },
        }
    }
    received
}

// ─── Test 1: Filter ────────────────────────────────────────────

async fn test_filter() -> Result<(), String> {
    section!("Test 1: Filter — keep rows where temperature > 100");

    let input_topic = test_topic("filter-input");
    ensure_topic(&input_topic, 1).await;

    produce_messages(
        &input_topic,
        &[
            (Some("s1"), json!({"sensor": "A", "temp": 150.0})),
            (Some("s2"), json!({"sensor": "B", "temp": 52.0})),
            (Some("s3"), json!({"sensor": "C", "temp": 120.0})),
            (Some("s4"), json!({"sensor": "D", "temp": 30.0})),
            (Some("s5"), json!({"sensor": "E", "temp": 200.0})),
        ],
    )
    .await;

    let collected: Arc<std::sync::Mutex<Vec<serde_json::Value>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));

    let pipeline = Pipeline::new(
        &input_topic,
        vec![Operator::filter(|v| {
            v["temp"].as_f64().unwrap_or(0.0) > 100.0
        })],
        Arc::new(CollectingSink {
            collected: collected.clone(),
        }),
    );

    let processed = consume_and_process(&input_topic, "filter", &pipeline, 5, 30).await;

    let results = collected.lock().unwrap();
    if results.len() == 3 {
        let temps: Vec<f64> = results.iter().map(|v| v["temp"].as_f64().unwrap()).collect();
        pass!("3 rows passed filter (temps: {:?})", temps);
        Ok(())
    } else {
        fail!(
            "Expected 3 rows, got {} (processed {})",
            results.len(),
            processed
        );
        Err(format!("Expected 3, got {}", results.len()))
    }
}

// ─── Test 2: Map ───────────────────────────────────────────────

async fn test_map() -> Result<(), String> {
    section!("Test 2: Map — transform sensor readings into Celsius→Fahrenheit");

    let input_topic = test_topic("map-input");
    ensure_topic(&input_topic, 1).await;

    produce_messages(
        &input_topic,
        &[
            (Some("k1"), json!({"sensor": "A", "celsius": 0.0})),
            (Some("k2"), json!({"sensor": "B", "celsius": 100.0})),
            (Some("k3"), json!({"sensor": "C", "celsius": -40.0})),
        ],
    )
    .await;

    let collected: Arc<std::sync::Mutex<Vec<serde_json::Value>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));

    let pipeline = Pipeline::new(
        &input_topic,
        vec![Operator::map(|v| {
            let c = v["celsius"].as_f64().unwrap_or(0.0);
            json!({"sensor": v["sensor"], "fahrenheit": c * 9.0 / 5.0 + 32.0})
        })],
        Arc::new(CollectingSink {
            collected: collected.clone(),
        }),
    );

    let _processed = consume_and_process(&input_topic, "map", &pipeline, 3, 30).await;

    let results = collected.lock().unwrap();
    if results.len() == 3 {
        let f0 = results[0]["fahrenheit"].as_f64().unwrap();
        let f1 = results[1]["fahrenheit"].as_f64().unwrap();
        let f2 = results[2]["fahrenheit"].as_f64().unwrap();
        if (f0 - 32.0).abs() < 0.1 && (f1 - 212.0).abs() < 0.1 && (f2 + 40.0).abs() < 0.1 {
            pass!("0°C→{}°F, 100°C→{}°F, -40°C→{}°F", f0, f1, f2);
        } else {
            fail!("Wrong conversions: {} {} {}", f0, f1, f2);
            return Err("Wrong conversions".into());
        }
        Ok(())
    } else {
        fail!("Expected 3 rows, got {}", results.len());
        Err(format!("Expected 3, got {}", results.len()))
    }
}

// ─── Test 3: FlatMap ───────────────────────────────────────────

async fn test_flatmap() -> Result<(), String> {
    section!("Test 3: FlatMap — explode array of readings into individual rows");

    let input_topic = test_topic("flatmap-input");
    ensure_topic(&input_topic, 1).await;

    produce_messages(
        &input_topic,
        &[(
            Some("batch1"),
            json!({"sensor": "A", "readings": [10.0, 20.0, 30.0]}),
        )],
    )
    .await;

    let collected: Arc<std::sync::Mutex<Vec<serde_json::Value>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));

    let pipeline = Pipeline::new(
        &input_topic,
        vec![Operator::flat_map(|v| {
            v["readings"]
                .as_array()
                .map(|arr| arr.clone())
                .unwrap_or_default()
        })],
        Arc::new(CollectingSink {
            collected: collected.clone(),
        }),
    );

    let _processed = consume_and_process(&input_topic, "flatmap", &pipeline, 1, 30).await;

    let results = collected.lock().unwrap();
    if results.len() == 3 {
        let vals: Vec<f64> = results.iter().map(|v| v.as_f64().unwrap()).collect();
        if vals == vec![10.0, 20.0, 30.0] {
            pass!("1 array → 3 rows: {:?}", vals);
        } else {
            fail!("Expected [10,20,30], got {:?}", vals);
            return Err("Wrong values".into());
        }
        Ok(())
    } else {
        fail!("Expected 3 rows, got {}", results.len());
        Err(format!("Expected 3, got {}", results.len()))
    }
}

// ─── Test 4: to_topic (KafkaSink) ──────────────────────────────

async fn test_to_topic() -> Result<(), String> {
    section!("Test 4: to_topic — write filtered results to another Kafka topic");

    let input_topic = test_topic("sink-input");
    let output_topic = test_topic("sink-output");
    ensure_topic(&input_topic, 1).await;
    ensure_topic(&output_topic, 1).await;

    produce_messages(
        &input_topic,
        &[
            (Some("a"), json!({"name": "alpha", "score": 50})),
            (Some("b"), json!({"name": "beta", "score": 90})),
            (Some("c"), json!({"name": "gamma", "score": 85})),
        ],
    )
    .await;

    let producer = Arc::new(
        KafkaProducer::new(KafkaProducerConfig::default())
            .await
            .map_err(|e| e.to_string())?,
    );

    let pipeline = Pipeline::new(
        &input_topic,
        vec![
            Operator::filter(|v| v["score"].as_f64().unwrap_or(0.0) >= 80.0),
            Operator::map(|v| {
                json!({"name": v["name"], "passed": true, "score": v["score"]})
            }),
        ],
        Arc::new(KafkaSink::new(
            Arc::new(Producer::standard(producer.clone())),
            &output_topic,
            Box::new(JsonSerializer),
        )),
    );

    let processed = consume_and_process(&input_topic, "sink", &pipeline, 3, 30).await;
    pipeline.flush().await.map_err(|e| e.to_string())?;

    // Verify output topic
    let output_msgs = consume_all(&output_topic, 10).await;
    if output_msgs.len() == 2 {
        let names: Vec<String> = output_msgs
            .iter()
            .map(|m| m.value.as_ref().unwrap()["name"].as_str().unwrap().to_string())
            .collect();
        pass!("2 rows written to output topic: {:?} (consumed {} from input)", names, processed);
        Ok(())
    } else {
        fail!(
            "Expected 2 rows in output topic, got {} (consumed {} from input)",
            output_msgs.len(),
            processed
        );
        Err(format!("Expected 2, got {}", output_msgs.len()))
    }
}

// ─── Test 5: Chained operators ─────────────────────────────────

async fn test_chained() -> Result<(), String> {
    section!("Test 5: Chained filter → map → filter pipeline");

    let input_topic = test_topic("chain-input");
    ensure_topic(&input_topic, 1).await;

    produce_messages(
        &input_topic,
        &[
            (Some("a"), json!({"type": "sensor", "value": 50})),
            (Some("b"), json!({"type": "sensor", "value": 150})),
            (Some("c"), json!({"type": "alert", "value": 10})),
            (Some("d"), json!({"type": "sensor", "value": 200})),
            (Some("e"), json!({"type": "alert", "value": 5})),
        ],
    )
    .await;

    let collected: Arc<std::sync::Mutex<Vec<serde_json::Value>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));

    let pipeline = Pipeline::new(
        &input_topic,
        vec![
            Operator::filter(|v| v["type"].as_str() == Some("sensor")),
            Operator::map(|v| {
                json!({"tag": v["type"], "val": v["value"], "high": v["value"].as_f64().unwrap_or(0.0) > 100.0})
            }),
            Operator::filter(|v| v["high"].as_bool().unwrap_or(false)),
        ],
        Arc::new(CollectingSink {
            collected: collected.clone(),
        }),
    );

    let processed = consume_and_process(&input_topic, "chain", &pipeline, 5, 30).await;

    let results = collected.lock().unwrap();
    if results.len() == 2 {
        let vals: Vec<f64> = results.iter().map(|v| v["val"].as_f64().unwrap()).collect();
        pass!("sensor→high filter: {} rows (values: {:?}, consumed: {})", results.len(), vals, processed);
        Ok(())
    } else {
        fail!("Expected 2 rows, got {} (consumed: {})", results.len(), processed);
        Err(format!("Expected 2, got {}", results.len()))
    }
}

// ─── Test 6: PrintSink ─────────────────────────────────────────

async fn test_print() -> Result<(), String> {
    section!("Test 6: PrintSink — output to stdout via pipeline");

    let input_topic = test_topic("print-input");
    ensure_topic(&input_topic, 1).await;

    produce_messages(
        &input_topic,
        &[(
            Some("p1"),
            json!({"msg": "hello from print sink!"}),
        )],
    )
    .await;

    let pipeline = Pipeline::new(
        &input_topic,
        vec![Operator::map(|v| {
            json!({"output": format!("received: {}", v["msg"].as_str().unwrap_or("?"))})
        })],
        Arc::new(PrintSink::new("[test]")),
    );

    let processed = consume_and_process(&input_topic, "print", &pipeline, 1, 30).await;

    if processed >= 1 {
        pass!("PrintSink processed {} row(s) (see stdout above)", processed);
        Ok(())
    } else {
        fail!("Expected at least 1 row, got {}", processed);
        Err(format!("Expected >=1, got {}", processed))
    }
}

// ─── CollectingSink (for test assertions) ──────────────────────

struct CollectingSink {
    collected: Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
}

#[async_trait::async_trait]
impl Sink for CollectingSink {
    async fn write(&self, row: quix_core::types::Row) -> Result<(), quix_core::error::QuixError> {
        if let Some(v) = row.value {
            self.collected.lock().unwrap().push(v);
        }
        Ok(())
    }

    async fn flush(&self) -> Result<(), quix_core::error::QuixError> {
        Ok(())
    }
}

// ─── Main ──────────────────────────────────────────────────────

#[tokio::main]
async fn main() {
    println!("\n╔══════════════════════════════════════════════╗");
    println!("║  Quix Streams — DataFrame Operator Tests     ║");
    println!("╚══════════════════════════════════════════════╝");
    println!("\n⚠️  Ensure Kafka is running at localhost:9092\n");

    // Verify Kafka connectivity
    match quix_kafka::admin::TopicAdmin::new("localhost:9092") {
        Ok(admin) => {
            if let Ok(true) = admin.topic_exists("__consumer_offsets").await {
                println!("✅ Kafka connectivity confirmed\n");
            } else {
                println!("⚠️  Kafka connected but __consumer_offsets not found");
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

    type TestFn = Box<dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>>>>>;
    let tests: Vec<(&str, TestFn)> = vec![
        ("Filter", Box::new(|| Box::pin(test_filter()))),
        ("Map", Box::new(|| Box::pin(test_map()))),
        ("FlatMap", Box::new(|| Box::pin(test_flatmap()))),
        ("to_topic (KafkaSink)", Box::new(|| Box::pin(test_to_topic()))),
        ("Chained operators", Box::new(|| Box::pin(test_chained()))),
        ("PrintSink", Box::new(|| Box::pin(test_print()))),
    ];

    for (_name, test_fn) in &tests {
        match test_fn().await {
            Ok(()) => passed += 1,
            Err(e) => {
                failed += 1;
                eprintln!("  └─ Error: {}", e);
            }
        }
    }

    // ─── Summary ──────────────────────────────────────────────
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
