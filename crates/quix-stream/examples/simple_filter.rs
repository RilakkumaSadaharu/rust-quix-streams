//! Simple filter pipeline example: produce → consume → filter → map → produce.
//!
//! Requires Kafka at localhost:9092.
//!
//! ```bash
//! # Start Kafka
//! docker run --rm -p 9092:9092 -e ALLOW_PLAINTEXT_LISTENER=yes bitnami/kafka:latest
//!
//! # In another terminal, run this example
//! cargo run --example simple_filter
//! ```

use quix_stream::prelude::*;
use serde_json::json;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter("quix=info")
        .init();

    // ─── 1. Create application ─────────────────────────────
    let mut app = Application::new(ApplicationConfig {
        broker_address: "localhost:9092".into(),
        consumer_group: "simple-filter-example".into(),
        auto_offset_reset: "earliest".into(),
        commit_interval: Duration::from_secs(5),
        ..Default::default()
    })?;

    let input = app.topic("sensor-readings");
    let _output = app.topic("sensor-alerts");

    let producer = app.producer().await?;

    // ─── 2. Produce test data ──────────────────────────────
    println!("=== Producing 10 sensor readings ===");
    let serializer = quix_core::serde::JsonSerializer;
    for i in 0..10 {
        let temp = 20.0 + (i as f64) * 15.0;
        let value = json!({
            "sensor_id": format!("sensor_{}", i % 3),
            "temperature": temp,
            "timestamp": chrono::Utc::now().timestamp_millis(),
        });
        let key = format!("sensor_{}", i % 3);
        producer
            .send_value("sensor-readings", Some(key.as_bytes()), &value, &serializer, None)
            .await?;
        let flag = if temp > 100.0 { "🔥 ALERT" } else { "✅ OK" };
        println!("  [{flag}] sensor_{}: {:.1}°C", i % 3, temp);
    }
    producer.flush().await?;
    println!("  Produced 10 messages.\n");

    // ─── 3. Build pipeline ─────────────────────────────────
    //   Filter: keep only temperature > 100.0
    //   Map:    transform into alert format
    //   Sink:   write to sensor-alerts topic
    let pipeline = app
        .dataframe(&input)
        .filter(|v| v["temperature"].as_f64().unwrap_or(0.0) > 100.0)
        .map(|v| {
            json!({
                "alert": format!(
                    "HIGH TEMP: {:.1}°C at sensor {}",
                    v["temperature"].as_f64().unwrap_or(0.0),
                    v["sensor_id"].as_str().unwrap_or("unknown")
                ),
                "sensor_id": v["sensor_id"],
                "temperature": v["temperature"],
            })
        })
        .print()?; // Print to stdout instead of producing to Kafka

    app.add_pipeline(pipeline);

    // ─── 4. Consume and verify ─────────────────────────────
    println!("=== Running pipeline (consume + process) ===");

    // Manually run the consumer side to process messages
    let consumer = quix_kafka::consumer::KafkaConsumer::new(
        quix_kafka::consumer::KafkaConsumerConfig {
            bootstrap_servers: "localhost:9092".into(),
            group_id: "simple-filter-example-consumer".into(),
            auto_offset_reset: "earliest".into(),
            poll_timeout: Duration::from_secs(3),
            ..Default::default()
        },
    )
    .await?;

    consumer.subscribe(&["sensor-readings"])?;
    let deserializer = quix_core::serde::JsonDeserializer;

    tokio::time::sleep(Duration::from_secs(1)).await;

    let mut processed = 0u64;
    for _ in 0..20 {
        match consumer.poll(&deserializer)? {
            Some(msg) => {
                processed += 1;
                // Convert to Row and run through the pipeline
                let row = quix_core::types::Row {
                    key: msg.key,
                    value: msg.value,
                    timestamp: msg.timestamp,
                    headers: msg.headers,
                    partition: Some(msg.partition),
                };
                if let Some(p) = app.pipelines.first() {
                    p.process(row).await?;
                }
            }
            None => {
                break;
            }
        }
    }

    println!("  Processed {} messages.", processed);
    println!("\n✅ Example complete!");

    Ok(())
}
