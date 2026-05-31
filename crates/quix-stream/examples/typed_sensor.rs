//! Strongly-typed sensor pipeline example.
//!
//! Demonstrates how to use `TypedDataFrame<T>` with user-defined structs
//! for compile-time type safety and better performance.
//!
//! This example shows two approaches:
//!
//! 1. Standalone `TypedDataFrame` (for unit testing and simple pipelines)
//! 2. Application-integrated `typed_dataframe()` (for production use)
//!
//! # Run
//!
//! ```bash
//! cargo run --example typed_sensor
//! ```

use quix_stream::prelude::*;
use serde::{Deserialize, Serialize};

/// User-defined sensor reading type.
///
/// This struct automatically implements `MessageValue` via the blanket impl.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct SensorReading {
    sensor_id: String,
    temperature: f64,
    humidity: f64,
    timestamp: i64,
}

/// Alert type for high temperature readings.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Alert {
    sensor_id: String,
    message: String,
    severity: Severity,
    timestamp: i64,
}

/// Alert severity levels.
#[derive(Debug, Clone, Serialize, Deserialize)]
enum Severity {
    Low,
    Medium,
    High,
    Critical,
}

/// Statistics for processed readings.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Stats {
    sensor_id: String,
    reading_count: u64,
    avg_temperature: f64,
    max_temperature: f64,
}

fn main() {
    println!("🦀 Strongly-Typed Sensor Pipeline Example");
    println!("==========================================\n");

    // Example 1: Simple filter + map pipeline
    println!("Example 1: Filter + Map Pipeline");
    println!("--------------------------------");

    let pipeline = TypedDataFrame::<SensorReading>::new("sensor-readings")
        // ✅ Compile-time type check: reading.temperature is f64
        .filter(|reading| reading.temperature > 30.0)
        // ✅ Type-safe transformation
        .map_same(|reading| SensorReading {
            sensor_id: reading.sensor_id.clone(),
            temperature: reading.temperature * 1.8 + 32.0, // Convert to Fahrenheit
            humidity: reading.humidity,
            timestamp: reading.timestamp,
        })
        .to_topic("sensor-readings-fahrenheit");

    println!("Pipeline created with {} operators", pipeline.operator_count());
    println!("Source topic: {}", pipeline.source_topic);
    println!("Sink topic: {:?}\n", pipeline.sink_topic);

    // Example 2: Transformation to different type
    println!("Example 2: Transformation to Different Type");
    println!("-------------------------------------------");

    // Since TypedDataFrame doesn't support type-changing map directly,
    // we demonstrate the recommended pattern: filter first, then convert
    let filter_pipeline = TypedDataFrame::<SensorReading>::new("sensor-readings")
        .filter(|reading| reading.temperature > 100.0)
        .to_topic("high-temp-readings");

    println!("Filter pipeline created with {} operators", filter_pipeline.operator_count());
    println!("Source topic: {}", filter_pipeline.source_topic);
    println!("Sink topic: {:?}\n", filter_pipeline.sink_topic);

    // Example 3: Using Metadata
    println!("Example 3: Using Metadata");
    println!("-------------------------");

    let metadata_pipeline = TypedDataFrame::<SensorReading>::new("sensor-readings")
        .filter(|reading| reading.humidity > 60.0)
        .map_with_metadata(|reading, meta| {
            println!(
                "Processing reading from partition {} at offset {}",
                meta.partition, meta.offset
            );
            SensorReading {
                sensor_id: reading.sensor_id,
                temperature: reading.temperature,
                humidity: reading.humidity * 100.0, // Convert to percentage
                timestamp: reading.timestamp,
            }
        })
        .to_topic("processed-readings");

    println!("Metadata pipeline created with {} operators", metadata_pipeline.operator_count());
    println!("Source topic: {}", metadata_pipeline.source_topic);
    println!("Sink topic: {:?}\n", metadata_pipeline.sink_topic);

    // Example 4: Type conversions
    println!("Example 4: Type Conversions");
    println!("---------------------------");

    // Show how to convert between dynamic and typed rows
    let reading = SensorReading {
        sensor_id: "sensor-1".to_string(),
        temperature: 25.5,
        humidity: 60.0,
        timestamp: 1234567890,
    };

    // Convert to TypedRow
    let typed_row = TypedRow::new(reading.clone());
    println!("Created TypedRow with value: {:?}", typed_row.value);

    // Convert to dynamic Row
    let dynamic_row = typed_row.to_dynamic().unwrap();
    println!("Converted to dynamic Row: {:?}", dynamic_row.value);

    // Convert back to TypedRow
    let typed_row_again: TypedRow<SensorReading> = dynamic_row.try_into_typed().unwrap();
    println!("Converted back to TypedRow: {:?}\n", typed_row_again.value);

    // Example 5: Compile-time type safety
    println!("Example 5: Compile-time Type Safety");
    println!("-----------------------------------");

    // The following would cause a compile-time error:
    // let bad_pipeline = TypedDataFrame::<SensorReading>::new("sensor-readings")
    //     .filter(|reading| reading.nonexistent_field > 0.0); // ❌ Compile error!

    // Instead, we get compile-time safety:
    let good_pipeline = TypedDataFrame::<SensorReading>::new("sensor-readings")
        .filter(|reading| reading.temperature > 0.0) // ✅ Compile-time check
        .map_same(|reading| SensorReading {
            sensor_id: reading.sensor_id,
            temperature: reading.temperature,
            humidity: reading.humidity,
            timestamp: reading.timestamp,
        })
        .to_topic("output");

    println!("Type-safe pipeline created with {} operators", good_pipeline.operator_count());

    println!("\n✅ All examples completed successfully!");
    println!("\nKey benefits of TypedDataFrame<T>:");
    println!("  • Compile-time type checking (no runtime panics)");
    println!("  • Direct field access (no string key lookup)");
    println!("  • Better performance (no heap allocation for small types)");
    println!("  • IDE support (autocomplete, refactoring)");

    // Example 6: Application Integration
    // ─────────────────────────────────
    // This shows how to use typed_dataframe() with Application:
    //
    // let mut app = Application::new(ApplicationConfig {
    //     broker_address: "localhost:9092".into(),
    //     consumer_group: "typed-sensor-app".into(),
    //     ..Default::default()
    // })?;
    //
    // let input = app.topic("sensor-readings");
    //
    // // Create a strongly-typed pipeline
    // app.typed_dataframe::<SensorReading>(&input)
    //     .filter(|reading| reading.temperature > 100.0)
    //     .map_same(|reading| SensorReading {
    //         sensor_id: reading.sensor_id,
    //         temperature: reading.temperature * 1.8 + 32.0,
    //         humidity: reading.humidity,
    //         timestamp: reading.timestamp,
    //     })
    //     .to_topic("alerts");
    //
    // app.run().await?;

    println!("\nExample 6: Application Integration (see code comments)");
    println!("----------------------------------------------------");
    println!("See the source code for Application integration example.");
}
