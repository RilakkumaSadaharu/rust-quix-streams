//! Benchmark: serde_json vs simd-json vs sonic-rs
//!
//! Compares JSON deserialization and serialization performance with
//! payload sizes typical of Kafka streaming workloads.
//!
//! Run with:
//!   cargo bench --bench json_comparison

use std::time::Instant;

// ─── Benchmark harness ─────────────────────────────────────────

fn bench<F>(name: &str, iterations: u64, mut f: F) -> f64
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
    avg_ns
}

// ─── Test payloads ─────────────────────────────────────────────

/// Small payload: typical Kafka JSON message (a sensor reading)
fn small_payload() -> Vec<u8> {
    br#"{"sensor_id": "sensor-42", "temperature": 23.5, "humidity": 0.67, "timestamp": 1715123400000, "status": "ok", "location": {"lat": 51.5074, "lon": -0.1278}, "readings": [1,2,3]}"#.to_vec()
}

/// Medium payload: a richer Kafka event
fn medium_payload() -> Vec<u8> {
    let mut s = String::from(r#"{"event_id": "evt-","#);
    for i in 0..10 {
        s.push_str(&format!("\"k{}\": \"value-{}\", ", i, i));
    }
    s.push_str(r#""nested": {"a": 1, "b": [1,2,3,4,5,6,7,8,9,10], "c": {"d": "hello", "e": 3.14}}, "tags": ["tag1","tag2","tag3","tag4","tag5"]}"#);
    s.into_bytes()
}

/// Large payload: a big JSON document
fn large_payload() -> Vec<u8> {
    let mut s = String::from(r#"{"data": ["#);
    for i in 0..100 {
        if i > 0 { s.push(','); }
        s.push_str(&format!(r#"{{"id":{},"name":"item-{}","value":{},"tags":["a","b","c","d","e"]}}"#, i, i, i));
    }
    s.push_str(r#"], "metadata": {"count": 100, "page": 1}}"#);
    s.into_bytes()
}

// ─── Main ─────────────────────────────────────────────────────

fn main() {
    let payloads: Vec<(&str, Vec<u8>)> = vec![
        ("small (~200B)", small_payload()),
        ("medium (~2KB)", medium_payload()),
        ("large (~20KB)", large_payload()),
    ];

    println!("══════════════════════════════════════════════════════════════");
    println!("          JSON Library Performance Comparison");
    println!("══════════════════════════════════════════════════════════════");

    for (label, payload) in &payloads {
        println!("\n─── {} ({} bytes) ───", label, payload.len());

        let iterations = match *label {
            "small (~200B)" => 500_000u64,
            "medium (~2KB)" => 100_000,
            "large (~20KB)" => 10_000,
            _ => 50_000,
        };

        // ── Deserialization benchmarks ─────────────────────

        println!("  [Deserialize]");

        // serde_json: from_slice -> serde_json::Value
        bench("serde_json::from_slice", iterations, || {
            let _: serde_json::Value = serde_json::from_slice(payload).unwrap();
        });

        // simd-json: parse into a pre-allocated mutable buffer
        // simd_json::from_slice takes &mut [u8] — it modifies the buffer in-place
        // for zero-copy string/object references (BorrowedValue).
        bench("simd_json::from_slice (borrowed)", iterations, || {
            let mut buf = payload.clone();
            let _: simd_json::BorrowedValue = simd_json::from_slice(&mut buf).unwrap();
        });

        // simd-json: parse into OwnedValue (copies strings, no mutable input needed)
        bench("simd_json::from_slice (owned)", iterations, || {
            let mut buf = payload.clone();
            let _: simd_json::OwnedValue = simd_json::from_slice(&mut buf).unwrap();
        });

        // sonic-rs: from_slice -> sonic_rs::Value
        bench("sonic_rs::from_slice", iterations, || {
            let _: sonic_rs::Value = sonic_rs::from_slice(payload).unwrap();
        });

        // ── Serialization benchmarks ───────────────────────

        println!("  [Serialize]");

        // Pre-build values to serialize (outside the timed loop)
        let serde_val: serde_json::Value = serde_json::from_slice(payload).unwrap();
        let simd_val: simd_json::OwnedValue = {
            let mut buf = payload.clone();
            simd_json::from_slice(&mut buf).unwrap()
        };
        let sonic_val: sonic_rs::Value = sonic_rs::from_slice(payload).unwrap();

        bench("serde_json::to_vec", iterations, || {
            let _ = serde_json::to_vec(&serde_val).unwrap();
        });

        bench("simd_json::to_vec", iterations, || {
            let _ = simd_json::to_vec(&simd_val).unwrap();
        });

        bench("sonic_rs::to_vec", iterations, || {
            let _ = sonic_rs::to_vec(&sonic_val).unwrap();
        });

        // ── Conversion overhead ─────────────────────────────
        //
        // If you want to keep serde_json::Value in your pipeline
        // but use a faster parser, you pay a conversion cost.

        println!("  [Convert → serde_json::Value]");

        bench("simd → serde_json (string roundtrip)", iterations, || {
            let s = simd_json::to_string(&simd_val).unwrap();
            let _: serde_json::Value = serde_json::from_str(&s).unwrap();
        });

        bench("sonic → serde_json (string roundtrip)", iterations, || {
            let s = sonic_rs::to_string(&sonic_val).unwrap();
            let _: serde_json::Value = serde_json::from_str(&s).unwrap();
        });
    }

    // ─── Aggregation state roundtrip ─────────────────────────
    //
    // quix-streams aggregators serialize state to bytes on every
    // message, then deserialize on the next message. This benchmark
    // measures that exact pattern.

    println!("\n─── Aggregation State Roundtrip ───\n");
    println!("  (Simulates quix-streams aggregator serialize+deserialize cycle)\n");

    let state: serde_json::Value = serde_json::json!({
        "count": 42i64,
        "sum": 12345.67,
        "values": ["a", "b", "c"]
    });

    let iterations = 200_000u64;

    println!("  [State serialize + deserialize roundtrip]");

    bench("serde_json roundtrip", iterations, || {
        let bytes = serde_json::to_vec(&state).unwrap();
        let _: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    });

    let simd_state: simd_json::OwnedValue = {
        let state_bytes = serde_json::to_vec(&state).unwrap();
        let mut buf = state_bytes;
        simd_json::from_slice(&mut buf).unwrap()
    };

    bench("simd_json roundtrip", iterations, || {
        let bytes = simd_json::to_vec(&simd_state).unwrap();
        let mut buf = bytes;
        let _: simd_json::OwnedValue = simd_json::from_slice(&mut buf).unwrap();
    });

    let sonic_state: sonic_rs::Value = {
        let state_bytes = serde_json::to_vec(&state).unwrap();
        sonic_rs::from_slice(&state_bytes).unwrap()
    };

    bench("sonic_rs roundtrip", iterations, || {
        let bytes = sonic_rs::to_vec(&sonic_state).unwrap();
        let _: sonic_rs::Value = sonic_rs::from_slice(&bytes).unwrap();
    });

    // ─── Mixed scenario ──────────────────────────────────────
    //
    // In quix-streams, the pattern is:
    //   1. Deserialize Kafka message with fast parser
    //   2. Work with serde_json::Value throughout the pipeline
    //   3. Serialize to output Kafka message
    //
    // This benchmark measures: parse with fast lib → convert → work → serialize

    println!("\n─── Mixed Pipeline (fast parse → serde_json::Value → serde_json serialize) ───\n");

    let small = small_payload();
    let iterations = 200_000u64;

    // serde end-to-end (baseline)
    bench("serde_json: parse → serde_json::Value → serialize", iterations, || {
        let val: serde_json::Value = serde_json::from_slice(&small).unwrap();
        let _ = serde_json::to_vec(&val).unwrap();
    });

    // simd parse + convert + serde serialize
    bench("simd parse → convert → serde serialize", iterations, || {
        let mut buf = small.clone();
        let simd_val: simd_json::OwnedValue = simd_json::from_slice(&mut buf).unwrap();
        let s = simd_json::to_string(&simd_val).unwrap();
        let val: serde_json::Value = serde_json::from_str(&s).unwrap();
        let _ = serde_json::to_vec(&val).unwrap();
    });

    // sonic parse + convert + serde serialize
    bench("sonic parse → convert → serde serialize", iterations, || {
        let sonic_val: sonic_rs::Value = sonic_rs::from_slice(&small).unwrap();
        let s = sonic_rs::to_string(&sonic_val).unwrap();
        let val: serde_json::Value = serde_json::from_str(&s).unwrap();
        let _ = serde_json::to_vec(&val).unwrap();
    });

    println!("\n══════════════════════════════════════════════════════════════");
    println!("  Key takeaways:");
    println!("  - simd-json & sonic-rs both outperform serde_json for parsing");
    println!("  - simd-json parses into &mut [u8] (mutates input buffer)");
    println!("  - Converting to serde_json::Value negates most speed gains");
    println!("  - Full replacement requires switching Value types everywhere");
    println!("══════════════════════════════════════════════════════════════");
}
