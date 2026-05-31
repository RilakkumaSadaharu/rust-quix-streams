# JSON Library Benchmark: serde_json vs simd-json vs sonic-rs

## Overview

Compared three JSON libraries for use in `rust-quix-streams`, which currently uses `serde_json` for all Kafka message parsing/serialization and aggregation state roundtrips.

- **serde_json**: Current baseline, pure Rust, well-maintained
- **simd-json**: Rust port of simdjson, SIMD-accelerated parsing
- **sonic-rs**: Cloudflare's SIMD JSON library, fastest parser in benchmarks

> Note: Python's `orjson` library uses **yyjson** (a C library) internally. `yyjson` has Rust bindings at v0.1.0 (too immature). `simd-json` and `sonic-rs` are the closest production-ready equivalents in Rust.

## Results (release mode, Intel x86_64)

### 1. Deserialization (parsing bytes → Value)

| Payload size | serde_json | simd-json (borrowed) | sonic-rs | Winner |
|---|---|---|---|---|
| 176 B (small) | 1,033 ns | 915 ns (1.1x) | **397 ns (2.6x)** | sonic-rs |
| 316 B (medium) | 3,291 ns | 1,527 ns (2.2x) | **676 ns (4.9x)** | sonic-rs |
| 6.7 KB (large) | 100,353 ns | 50,766 ns (2.0x) | **15,269 ns (6.6x)** | sonic-rs |

### 2. Serialization (Value → bytes)

| Payload size | serde_json | simd-json | sonic-rs | Winner |
|---|---|---|---|---|
| 176 B | **378 ns** | 495 ns | 472 ns | serde_json |
| 316 B | **665 ns** | 778 ns | 916 ns | serde_json |
| 6.7 KB | **12,596 ns** | 20,536 ns | 23,027 ns | serde_json |

### 3. Aggregation State Roundtrip (serialize + deserialize)

This is the **hottest path** in quix-streams — every window aggregation serializes state to bytes on each message, then deserializes on the next.

| Library | Time | vs baseline |
|---|---|---|
| serde_json | 590 ns | baseline |
| **sonic-rs** | **433 ns** | **1.4x faster** |
| simd-json | 736 ns | 1.2x slower |

### 4. Conversion Overhead (fast parse → serde_json::Value)

If you try to keep `serde_json::Value` in the pipeline but use a faster parser, you must convert:

| Method | Time | vs pure serde |
|---|---|---|
| serde_json (baseline) | 1,033 ns | — |
| sonic parse → convert → serde_json | 1,580 ns | **1.5x slower** |
| simd parse → convert → serde_json | 1,485 ns | **1.4x slower** |

**Converting between Value types is more expensive than the parsing gains.**

### 5. Mixed Pipeline (parse → serde_json::Value → serialize)

| Method | Time |
|---|---|
| serde_json end-to-end | **1,561 ns** |
| sonic parse → convert → serde serialize | 2,381 ns (1.5x slower) |
| simd parse → convert → serde serialize | 3,609 ns (2.3x slower) |

## Key Findings

1. **sonic-rs is the fastest parser** — 2.6x to 6.6x faster than serde_json
2. **serde_json is the fastest serializer** — 1.2x to 1.8x faster than alternatives
3. **Conversion is the bottleneck** — converting between different Value types (simd → serde, sonic → serde) costs more than the parsing gain
4. **To benefit, you must switch Value types everywhere** — `Message::value`, `Row::value`, all aggregator states, etc.
5. **For aggregation state roundtrip** (the hottest path), sonic-rs is 1.4x faster than serde_json

## Practical Implications for quix-streams

### Option A: Stay with serde_json (recommended for now)

- Most balanced performance (best serializer, adequate parser)
- No code changes needed
- Best ecosystem compatibility
- Works with all serde derives out of the box

### Option B: Switch to sonic-rs

- 2-6x faster parsing
- 1.4x faster aggregation roundtrip
- BUT: requires replacing `serde_json::Value` with `sonic_rs::Value` everywhere
- sonic-rs does NOT implement serde Serialize/Deserialize
- All `#[derive(Serialize, Deserialize)]` types need to switch to sonic-rs serialization
- Estimated effort: significant refactor across all crates

### Option C: Switch to simd-json

- 2x faster parsing
- Has serde compatibility (serde_impl feature)
- BUT: requires `&mut [u8]` for parsing (mutates buffer in place)
- OwnedValue conversion still has overhead
- Kafka message bytes need to be mutable

### Option D: Hybrid approach

- Use sonic-rs for the deserialization hot path in `JsonDeserializer`
- Keep serde_json::Value as the internal type
- But benchmark shows this is **slower** due to conversion overhead

## Running the benchmark

```bash
cd rust-quix-streams
cargo bench --bench json_comparison
```

## Reference: orjson

Python's `orjson` uses **yyjson** (a C library) via FFI, compiled directly into the extension. It achieves speed through:

1. In-place JSON parsing (mutates the input buffer, like simd-json)
2. Direct construction of Python objects (no intermediate Value type)
3. Custom fast-path for common Python types (datetime, UUID, numpy)

The Rust equivalent would be using `yyjson` FFI bindings (immature) or `simd-json` (which uses the same SIMD approach as yyjson).

## Conclusion

For **quix-streams** currently, `serde_json` is the right choice. The parsing speed advantage of sonic-rs (2-6x) is real, but switching costs are high (full Value type migration, no serde compatibility). The serialization speed advantage of serde_json (1.2-1.8x) works in its favor for the output path.

If future profiling shows JSON parsing is a bottleneck (e.g., high-throughput Kafka topics with large JSON payloads), sonic-rs is the best candidate for a targeted migration.
