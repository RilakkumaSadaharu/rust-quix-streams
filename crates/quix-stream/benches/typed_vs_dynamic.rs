//! Benchmark: TypedDataFrame vs StreamingDataFrame
//!
//! Compares the performance of strongly-typed pipelines vs dynamic
//! serde_json::Value pipelines for common streaming operations.
//!
//! Run with:
//!   cargo bench --bench typed_vs_dynamic

use std::time::Instant;

// ─── Benchmark harness ─────────────────────────────────────────

fn bench<F>(name: &str, iterations: u64, mut f: F) -> (f64, f64)
where
    F: FnMut() -> (),
{
    // Warmup (10% of iterations, at least 1)
    let warmup = (iterations / 10).max(1);
    for _ in 0..warmup {
        f();
    }

    let start = Instant::now();
    for _ in 0..iterations {
        f();
    }
    let elapsed = start.elapsed();
    let avg_ns = elapsed.as_nanos() as f64 / iterations as f64;
    let throughput = iterations as f64 / elapsed.as_secs_f64();
    println!(
        "  {:<40} {:>12.0} ns/op   ({:>10.0} ops/s)",
        name, avg_ns, throughput
    );
    (avg_ns, throughput)
}

fn compare(name: &str, typed_ns: f64, dynamic_ns: f64) {
    let speedup = dynamic_ns / typed_ns;
    let pct = ((dynamic_ns - typed_ns) / dynamic_ns) * 100.0;
    println!(
        "  {:<40} {:.2}x faster ({:.1}% improvement)\n",
        name, speedup, pct
    );
}

// ─── Test data types ───────────────────────────────────────────

/// Strongly-typed sensor reading (matches JSON structure)
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct SensorReading {
    sensor_id: String,
    temperature: f64,
    humidity: f64,
    timestamp: i64,
    status: String,
    location: Location,
    readings: Vec<i32>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct Location {
    lat: f64,
    lon: f64,
}

impl SensorReading {
    fn new() -> Self {
        Self {
            sensor_id: "sensor-42".to_string(),
            temperature: 23.5,
            humidity: 0.67,
            timestamp: 1715123400000,
            status: "ok".to_string(),
            location: Location {
                lat: 51.5074,
                lon: -0.1278,
            },
            readings: vec![1, 2, 3],
        }
    }

    fn to_json_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).unwrap()
    }

    fn to_json_value(&self) -> serde_json::Value {
        serde_json::to_value(self).unwrap()
    }
}

// ─── Deserialization benchmarks ────────────────────────────────

fn bench_deserialize_typed(bytes: &[u8]) {
    let _: SensorReading = serde_json::from_slice(bytes).unwrap();
}

fn bench_deserialize_dynamic(bytes: &[u8]) {
    let _: serde_json::Value = serde_json::from_slice(bytes).unwrap();
}

// ─── Serialization benchmarks ──────────────────────────────────

fn bench_serialize_typed(reading: &SensorReading) {
    let _bytes = serde_json::to_vec(reading).unwrap();
}

fn bench_serialize_dynamic(value: &serde_json::Value) {
    let _bytes = serde_json::to_vec(value).unwrap();
}

// ─── Field access benchmarks ───────────────────────────────────

fn bench_field_access_typed(reading: &SensorReading) -> f64 {
    reading.temperature
}

fn bench_field_access_dynamic(value: &serde_json::Value) -> f64 {
    value["temperature"].as_f64().unwrap_or(0.0)
}

// ─── Nested field access benchmarks ────────────────────────────

fn bench_nested_access_typed(reading: &SensorReading) -> f64 {
    reading.location.lat
}

fn bench_nested_access_dynamic(value: &serde_json::Value) -> f64 {
    value["location"]["lat"].as_f64().unwrap_or(0.0)
}

// ─── Filter operation benchmarks ───────────────────────────────

fn bench_filter_typed(readings: &[SensorReading]) -> usize {
    readings.iter().filter(|r| r.temperature > 20.0).count()
}

fn bench_filter_dynamic(values: &[serde_json::Value]) -> usize {
    values
        .iter()
        .filter(|v| v["temperature"].as_f64().unwrap_or(0.0) > 20.0)
        .count()
}

// ─── Map operation benchmarks ──────────────────────────────────

fn bench_map_typed(readings: &[SensorReading]) -> Vec<f64> {
    readings
        .iter()
        .map(|r| r.temperature * 1.8 + 32.0)
        .collect()
}

fn bench_map_dynamic(values: &[serde_json::Value]) -> Vec<f64> {
    values
        .iter()
        .map(|v| v["temperature"].as_f64().unwrap_or(0.0) * 1.8 + 32.0)
        .collect()
}

// ─── Filter + Map combined benchmarks ──────────────────────────

fn bench_filter_map_typed(readings: &[SensorReading]) -> Vec<f64> {
    readings
        .iter()
        .filter(|r| r.temperature > 20.0)
        .map(|r| r.temperature * 1.8 + 32.0)
        .collect()
}

fn bench_filter_map_dynamic(values: &[serde_json::Value]) -> Vec<f64> {
    values
        .iter()
        .filter(|v| v["temperature"].as_f64().unwrap_or(0.0) > 20.0)
        .map(|v| v["temperature"].as_f64().unwrap_or(0.0) * 1.8 + 32.0)
        .collect()
}

// ─── Roundtrip benchmarks (serialize + deserialize) ────────────

fn bench_roundtrip_typed(reading: &SensorReading) {
    let bytes = serde_json::to_vec(reading).unwrap();
    let _: SensorReading = serde_json::from_slice(&bytes).unwrap();
}

fn bench_roundtrip_dynamic(value: &serde_json::Value) {
    let bytes = serde_json::to_vec(value).unwrap();
    let _: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
}

// ─── Memory allocation benchmarks ──────────────────────────────

fn bench_create_typed() -> SensorReading {
    SensorReading::new()
}

fn bench_create_dynamic() -> serde_json::Value {
    serde_json::json!({
        "sensor_id": "sensor-42",
        "temperature": 23.5,
        "humidity": 0.67,
        "timestamp": 1715123400000i64,
        "status": "ok",
        "location": {
            "lat": 51.5074,
            "lon": -0.1278
        },
        "readings": [1, 2, 3]
    })
}

// ─── Main ──────────────────────────────────────────────────────

fn main() {
    println!("🦀 TypedDataFrame vs StreamingDataFrame Performance Comparison");
    println!("=============================================================\n");

    let iterations = 100_000;
    let batch_size = 1000;

    // Prepare test data
    let reading = SensorReading::new();
    let json_bytes = reading.to_json_bytes();
    let json_value = reading.to_json_value();

    let typed_batch: Vec<SensorReading> = (0..batch_size).map(|_| SensorReading::new()).collect();
    let dynamic_batch: Vec<serde_json::Value> = (0..batch_size).map(|_| reading.to_json_value()).collect();

    // ─── 1. Deserialization ────────────────────────────────────
    println!("1. Deserialization (bytes → typed/value)");
    println!("----------------------------------------");

    let (typed_ns, _) = bench("Typed (SensorReading)", iterations, || {
        bench_deserialize_typed(&json_bytes);
    });
    let (dynamic_ns, _) = bench("Dynamic (serde_json::Value)", iterations, || {
        bench_deserialize_dynamic(&json_bytes);
    });
    compare("Deserialization", typed_ns, dynamic_ns);

    // ─── 2. Serialization ──────────────────────────────────────
    println!("2. Serialization (typed/value → bytes)");
    println!("--------------------------------------");

    let (typed_ns, _) = bench("Typed (SensorReading)", iterations, || {
        bench_serialize_typed(&reading);
    });
    let (dynamic_ns, _) = bench("Dynamic (serde_json::Value)", iterations, || {
        bench_serialize_dynamic(&json_value);
    });
    compare("Serialization", typed_ns, dynamic_ns);

    // ─── 3. Field Access ───────────────────────────────────────
    println!("3. Field Access (single field)");
    println!("------------------------------");

    let (typed_ns, _) = bench("Typed (reading.temperature)", iterations, || {
        bench_field_access_typed(&reading);
    });
    let (dynamic_ns, _) = bench("Dynamic (value[\"temperature\"])", iterations, || {
        bench_field_access_dynamic(&json_value);
    });
    compare("Field Access", typed_ns, dynamic_ns);

    // ─── 4. Nested Field Access ────────────────────────────────
    println!("4. Nested Field Access (location.lat)");
    println!("-------------------------------------");

    let (typed_ns, _) = bench("Typed (reading.location.lat)", iterations, || {
        bench_nested_access_typed(&reading);
    });
    let (dynamic_ns, _) = bench("Dynamic (value[\"location\"][\"lat\"])", iterations, || {
        bench_nested_access_dynamic(&json_value);
    });
    compare("Nested Access", typed_ns, dynamic_ns);

    // ─── 5. Filter Operation ───────────────────────────────────
    println!("5. Filter Operation ({} items)", batch_size);
    println!("------------------------------");

    let (typed_ns, _) = bench("Typed (filter temperature > 20)", iterations, || {
        bench_filter_typed(&typed_batch);
    });
    let (dynamic_ns, _) = bench("Dynamic (filter temperature > 20)", iterations, || {
        bench_filter_dynamic(&dynamic_batch);
    });
    compare("Filter", typed_ns, dynamic_ns);

    // ─── 6. Map Operation ──────────────────────────────────────
    println!("6. Map Operation ({} items, C→F conversion)", batch_size);
    println!("----------------------------------------------");

    let (typed_ns, _) = bench("Typed (map temperature → fahrenheit)", iterations, || {
        bench_map_typed(&typed_batch);
    });
    let (dynamic_ns, _) = bench("Dynamic (map temperature → fahrenheit)", iterations, || {
        bench_map_dynamic(&dynamic_batch);
    });
    compare("Map", typed_ns, dynamic_ns);

    // ─── 7. Filter + Map Combined ──────────────────────────────
    println!("7. Filter + Map Combined ({} items)", batch_size);
    println!("-----------------------------------");

    let (typed_ns, _) = bench("Typed (filter + map)", iterations, || {
        bench_filter_map_typed(&typed_batch);
    });
    let (dynamic_ns, _) = bench("Dynamic (filter + map)", iterations, || {
        bench_filter_map_dynamic(&dynamic_batch);
    });
    compare("Filter + Map", typed_ns, dynamic_ns);

    // ─── 8. Roundtrip (serialize + deserialize) ────────────────
    println!("8. Roundtrip (serialize + deserialize)");
    println!("--------------------------------------");

    let (typed_ns, _) = bench("Typed (SensorReading)", iterations, || {
        bench_roundtrip_typed(&reading);
    });
    let (dynamic_ns, _) = bench("Dynamic (serde_json::Value)", iterations, || {
        bench_roundtrip_dynamic(&json_value);
    });
    compare("Roundtrip", typed_ns, dynamic_ns);

    // ─── 9. Object Creation ────────────────────────────────────
    println!("9. Object Creation");
    println!("------------------");

    let (typed_ns, _) = bench("Typed (SensorReading::new())", iterations, || {
        bench_create_typed();
    });
    let (dynamic_ns, _) = bench("Dynamic (serde_json::json!())", iterations, || {
        bench_create_dynamic();
    });
    compare("Creation", typed_ns, dynamic_ns);

    // ─── Summary ───────────────────────────────────────────────
    println!("═══════════════════════════════════════════════════════════════");
    println!("Summary");
    println!("═══════════════════════════════════════════════════════════════");
    println!();
    println!("Strongly-typed API (TypedDataFrame<T>) advantages:");
    println!("  • Direct field access (no string key lookup)");
    println!("  • Stack allocation for small types");
    println!("  • Compile-time type checking");
    println!("  • Better cache locality");
    println!();
    println!("Dynamic API (StreamingDataFrame) advantages:");
    println!("  • Schema flexibility (no struct definition needed)");
    println!("  • Quick prototyping");
    println!("  • Works with heterogeneous data");
    println!();
    println!("Recommendation:");
    println!("  • Use TypedDataFrame<T> for production workloads with known schemas");
    println!("  • Use StreamingDataFrame for prototyping or dynamic data");
}
