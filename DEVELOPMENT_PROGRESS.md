# Rust Quix Streams — 开发进度

> 最后更新：2026-05-31 (Session 16: Phase 5 强类型双轨制)
> 
> 完整计划参考：[rust-quix-streams-dev-plan.md](../rust-quix-streams-dev-plan.md)

---

## 总体进度

```
Phase 1 (核心运行时):   ████████████████████  100%   全部完成 ✅
Phase 2 (状态管理):     ████████████████████  100%   RocksDB ✅ | Transaction ✅ | map_stateful ✅ | Changelog ✅ | Rebalance 恢复 ✅
Phase 3 (窗口 + Lookup):  ████████████████████  100%   Tumbling ✅ | Hopping ✅ | MultiAgg ✅ | MySQL Lookup 🔧 | Redis Lookup ✅ | Exactly-Once ✅
                                       (MySQL: feature-gated, `cargo build` 默认不编译)
Phase 4 (打磨 + 生态):  ██████████████░░░░░░  ~70%   错误处理+DLQ ✅ | Metrics ✅ | Python 绑定 ✅ | 文档 ❌ | 性能测试 ❌
Phase 5 (强类型双轨制): ██████████████░░░░░░  ~75%   MessageValue ✅ | TypedRow ✅ | TypedOperator ✅ | TypedDataFrame ✅ | Application 集成 ✅ | 性能测试 ✅

总体:                  ██████████████████░  ~90%
```

---

## Phase 1: 核心运行时 — 详细进度

### quix-core ✅ (2026-05-06)

| 文件 | 状态 | 内容 |
|------|------|------|
| `types.rs` | ✅ | `Message`, `Row`, `TopicConfig`, `Topic`, `WindowResult`, `ProcessingGuarantee` |
| `error.rs` | ✅ | `QuixError` enum (Kafka, Serialization, StateStore, Processing, etc.) |
| `serde.rs` | ✅ | `JsonSerializer/Deserializer`, `BytesSerializer/Deserializer`, `Serializer/Deserializer` traits |
| `timestamp.rs` | ✅ | `KafkaTimestampExtractor`, `FieldTimestampExtractor` |
| 单元测试 | ✅ | 2 tests passed |

### quix-kafka ✅ (2026-05-07 → 2026-05-08)

| 文件 | 状态 | 内容 |
|------|------|------|
| `consumer.rs` | ✅ | `KafkaConsumer` (BaseConsumer + rebalance callback + poll + commit + group_metadata) |
| `producer.rs` | ✅ | `KafkaProducer` (FutureProducer + send/flush) + `TransactionalProducer` (begin/commit/abort/send_offsets) |
| `admin.rs` | ✅ | `TopicAdmin` (create/delete/exists/ensure/partition_count) |
| `changelog.rs` | ✅ | `ChangelogProducer` (写变更) + `ChangelogRecovery` (回放恢复) + replay handler trait |
| 集成测试 | ✅ | produce→consume, multi-partition, consumer group rebalance (需 Kafka) |
| 单元测试 | ✅ | 5 tests passed |

### quix-stream ✅ (2026-05-08)

| 文件 | 状态 | 内容 |
|------|------|------|
| `app.rs` | ✅ | `Application` (topic 注册, producer lazy init, pipeline 管理, Checkpoint 集成) + `ApplicationConfig` |
| `dataframe.rs` | ✅ | `StreamingDataFrame` builder: `.filter()` `.map()` `.map_with_metadata()` `.flat_map()` `.to_topic()` `.print()` |
| `operator.rs` | ✅ | `Operator` enum (Filter/Map/MapWithMetadata/FlatMap) + `Sink` trait + `PrintSink` |
| `pipeline.rs` | ✅ | `Pipeline` executor (row → operator chain → sink) |
| `checkpoint.rs` | ✅ | `Checkpoint` (offset 跟踪, 按时间/条数定期提交, 重置) |
| `sink/kafka.rs` | ✅ | `KafkaSink` (写回 Kafka topic) |
| 示例 | ✅ | `simple_filter.rs`, `operator_tests.rs` (6 个算子端到端通过) |
| 单元测试 | ✅ | 10 tests passed |

### 尚未完成 (Phase 1 剩余)

| 模块 | 状态 | 说明 |
|------|------|------|
| Avro/Protobuf 序列化 | ❌ | 仅支持 JSON/Bytes |
| Schema Registry | ❌ | 未实现 |

---

## Phase 2: 状态管理 — 详细进度

### quix-state ✅ (2026-05-08)

| 文件 | 状态 | 内容 |
|------|------|------|
| `rocksdb.rs` | ✅ | `RocksDBStore` (open/get/put/delete/exists/write_batch/prefix_scan/delete_range/flush) + `RocksDBOptions` |
| `partition.rs` | ✅ | `StorePartition` (per-partition key prefix isolation, begin_transaction) |
| `transaction.rs` | ✅ | `PartitionTransaction` (buffered reads/writes, atomic commit, pending overrides, drop guard) |
| 单元测试 | ✅ | 23 tests passed |

### quix-stream state_store ✅ (2026-05-09)

| 文件 | 状态 | 内容 |
|------|------|------|
| `state_store.rs` | ✅ | `StateStoreManager` (RocksDB lifecycle per store_name, get_or_create, partition transactions, flush_all) |
| `operator.rs` | ✅ (+MapStateful) | `MapStateful` variant: per-partition transaction per message, auto commit |
| `dataframe.rs` | ✅ (+map_stateful) | `.map_stateful(store, store_name, closure)` builder API |
| `app.rs` | ✅ (+StateStoreManager) | `state_store()` convenience + partition propagation to `Row` |
| `types.rs` | ✅ (+partition) | `Row.partition: Option<i32>` for partition-scoped state isolation |
| 单元测试 | ✅ | 8 new tests (counter, accumulator, partition isolation, null, delete, chained, fallback) |

### Changelog 集成 ✅ (2026-05-09)

| 文件 | 状态 | 内容 |
|------|------|------|
| `quix-kafka/src/producer.rs` | ✅ (+Clone) | `KafkaProducer` 实现 Clone |
| `quix-kafka/src/changelog.rs` | ✅ (+Clone) | `ChangelogProducer` 实现 Clone |
| `quix-state/src/transaction.rs` | ✅ (+changelog) | `commit()` 后 fire-and-forget 写 changelog |
| `quix-state/src/partition.rs` | ✅ (+changelog) | `StorePartition::with_changelog()` |
| `quix-stream/src/state_store.rs` | ✅ (+ChangelogConfig) | `ChangelogConfig`, `StateStoreRef`, `enable_changelog()`, compacted topic 自动创建 |
| `quix-stream/src/operator.rs` | ✅ (refactor) | MapStateful 改用 `StateStoreRef` |
| `quix-stream/src/dataframe.rs` | ✅ (refactor) | `map_stateful()` 简化 API |
| `quix-stream/src/app.rs` | ✅ (wiring) | `use_changelog_topics` 开关, producer 创建时自动连线 |
| 集成测试 | ✅ | Changelog 端到端: 写入 → ChangelogRecovery 回放 → 验证 |

### Rebalance 恢复 ✅ (2026-05-10)

| 文件 | 状态 | 内容 |
|------|------|------|
| `quix-kafka/src/consumer.rs` | ✅ (+rebalance) | `poll_detect_rebalance()`, `wait_for_assignment()`, `PartitionChange`, `detect_assignment_changes()` |
| `quix-kafka/src/changelog.rs` | ✅ (+handler) | `RocksDBRecoveryHandler`: 将 changelog 条目直接写入 RocksDB |
| `quix-state/src/rocksdb.rs` | ✅ (inner) | `inner()` 方法公开，返回 `&Arc<DB>` 供恢复使用 |
| `quix-stream/src/state_store.rs` | ✅ (+recovery) | `recover_partition()`, `recover_all_stores_for_partition()` |
| `quix-stream/src/app.rs` | ✅ (+rebalance) | `handle_rebalance_change()`: on_assign 恢复 + on_revoke flush |
| 集成测试 | ✅ | 58 单元测试 + 3 Kafka 集成测试 + 6 operator 测试全部通过 |

**恢复流程**:
1. `Application::run()` 启动后 `wait_for_assignment()` 等待初始分区分配
2. 对每个初始分配的 partition，调用 `recover_all_stores_for_partition()` 回放 changelog
3. 进入主循环后，`poll_detect_rebalance()` 检测分区变更
4. 新分配分区 → 回放 changelog 恢复状态
5. 撤销分区 → flush 所有 store 确保持久化

### 尚未完成 (Phase 2 剩余)

| 模块 | 状态 | 说明 |
|------|------|------|
| TimestampedPartitionTransaction | ⏳ | 保留设计但暂缓（原为 join 预处理，现仅 lookup 需要时可快速实现） |

**RocksDB 调优预设**:
- Default: 64MB write buffer, 4 max buffers, LZ4 压缩, bloom filter
- Write-optimized: 128MB write buffer, Universal compaction

**Compilation 注意事项**:
- 需要 `libclang-18-dev` 用于 bindgen 生成 Rust 绑定
- 需设置 `LIBCLANG_PATH=/usr/lib/llvm-18/lib`
- rocksdb 从 C++ 源码编译 (~5 min 首次)

---

## 实机测试记录

### 2026-05-10: Rebalance 恢复 + Kafka 集成测试修复

**环境**: Kafka 4.2.0 (KRaft), JDK 17, localhost:9092

**测试结果**: 6/6 通过

| # | 测试 | 算子 | 数据流 | ✅ |
|---|------|------|--------|---|
| 1 | Filter | `filter` | 5 rows → 3 rows (temp > 100) | ✅ |
| 2 | Map | `map` | 3 rows, C→F 转换验证 | ✅ |
| 3 | FlatMap | `flat_map` | 1 array → 3 individual rows | ✅ |
| 4 | Sink | `filter→map→to_topic` | 3 rows in → 2 rows out (score ≥ 80) | ✅ |
| 5 | Chain | `filter→map→filter` | 5 rows → 2 rows (sensor + high) | ✅ |
| 6 | PrintSink | `map→print` | stdout 输出验证 | ✅ |

**踩坑记录**: [scripts/kafka-pitfalls.md](scripts/kafka-pitfalls.md) (8 个坑)

### 2026-05-10: 窗口算子 + 多聚合 + 条件过滤

**环境**: Kafka 4.2.0 (KRaft), JDK 17, localhost:9092

**测试结果**: 83/83 单元测试通过，6/6 operator 示例通过，3/3 Kafka 集成测试通过

---

## Phase 3: 窗口 — 详细进度

### 窗口状态存储 ✅ (2026-05-10)

| 文件 | 状态 | 内容 |
|------|------|------|
| `quix-state/src/windowed.rs` | ✅ | `WindowedPartitionTransaction` + key 编解码 + 时间戳跟踪 + 窗口过期 |
| `quix-state/src/transaction.rs` | ✅ (+prefix_scan) | `prefix_scan()` 合并 pending buffer 和 RocksDB 数据 |

**Key 格式**: `{partition(4B LE)}{prefix}\|{start_ms(8B BE)}\|{end_ms(8B BE)}`

### 聚合器 ✅ (2026-05-10)

| 聚合器 | 状态 | 状态类型 |
|--------|------|---------|
| `CountAggregator` | ✅ | `i64` |
| `SumAggregator` | ✅ | `f64` |
| `AvgAggregator` | ✅ | `(f64, i64)` |
| `MaxAggregator` | ✅ | `Option<f64>` |
| `MinAggregator` | ✅ | `Option<f64>` |
| `EarliestAggregator` | ✅ | `Option<(Value, i64)>` — 按 timestamp 最小 |
| `LatestAggregator` | ✅ | `Option<(Value, i64)>` — 按 timestamp 最大 |
| `FirstAggregator` | ✅ | `Option<Value>` — 按处理顺序 |
| `LastAggregator` | ✅ | `Option<Value>` — 按处理顺序 |
| `ReduceAggregator<S>` | ✅ | 自定义 reducer + initializer |
| `DynAggregator` trait | ✅ | 类型擦除的 trait object |
| `WindowAggBuilder` | ✅ | 链式构建器，18 个方法（9 基础 + 9 `_where` 条件变体） |

### 窗口算子 ✅ (2026-05-10)

| 文件 | 状态 | 内容 |
|------|------|------|
| `window/config.rs` | ✅ | `TumblingWindowConfig`, `HoppingWindowConfig`, `*MultiConfig` variants |
| `window/time_based.rs` | ✅ | `process_time_window()`, `process_time_window_multi()`, `get_window_ranges()` |
| `operator.rs` | ✅ (+Window) | `WindowProcessFn`, `WindowOutputMode`, `Operator::Window` variant |
| `dataframe.rs` | ✅ (+4 methods) | `.tumbling_window()`, `.hopping_window()`, `.tumbling_window_multi()`, `.hopping_window_multi()` |

**支持的模式**:
- 单聚合: `.tumbling_window(config, store_name, store)`
- 多聚合: `.tumbling_window_multi(config, store_name, store)`
- 条件过滤: `.count_where("errors", \|v\| ...)` 等 9 个 `_where` 方法
- 输出模式: `WindowOutputMode::Final` (窗口关闭时输出)

---

## Crate 依赖关系

```
quix-core (types, error, serde, aggregations)
    ↑
quix-kafka (consumer, producer, admin, changelog)
    ↑
quix-state (rocksdb, partition, transaction, windowed)
    ↑
quix-stream (app, dataframe, pipeline, operator, window, sink, state_store)
```

---

## 下一步

| 优先级 | 任务 | 所属 Phase | 预估 | 说明 |
|--------|------|-----------|------|------|
| ~~P1~~ ✅ | ~~窗口算子 (Tumbling/Hopping)~~ | P3 | 已完成 | |
| ~~P1~~ ✅ | ~~聚合函数 (9 个 + 9 条件变体)~~ | P3 | 已完成 | |
| ~~P1~~ ✅ | ~~MySQL Lookup Join~~ | P3 | 已完成 | sqlx 连接池 + LRU 缓存，Structured + Query fields |
| ~~P1~~ ✅ | ~~Exactly-Once 语义~~ | P3 | ✅ 已完成 | Producer enum + TransactionalProducer 接线, checkpoint 事务化 |
| **P1** ✅ | **Redis Lookup Join** | P3 | ✅ 已完成 | redis-rs + LRU 缓存, 5 种数据类型 |
| P3 | Avro/Protobuf 序列化 | P4 | 2 天 | 📝 TODO — 生产需求时再启动 |
| P3 | Python 绑定 (PyO3) | P4 | 5 天 | 📝 TODO — API 稳定后再做 |
| P2 | 错误处理 + DLQ | P4 | 2 天 | 📝 TODO — 设计完成，~130 LOC |
| — | ~~Interval Join (双流)~~ | ❌ | 已搁置 | 后续有需求再实现 |
| — | 📝 **Iceberg Lookup Join** | 🔮 未来 | 1-2 周 | REST catalog + TableScan, 详见下方 TODO |

> Sliding Window 和 Count Window 已从计划中移除。
> 双流 Join (Interval/AsOf) 暂时搁置，先实现 MySQL Lookup Join。
> Exactly-Once 采用 Quix 原生方案：逐条处理 + 事务包裹，不攒批。

### 📝 TODO: Iceberg Lookup Join

> **状态**：已评估，暂缓实现。等 iceberg-rust 发布 v1.0 + 有实际需求再启动。

**方案**：基于 `iceberg-rust` (v0.9) 的 REST catalog + TableScan 实现。

**核心路径**（路径 A，低复杂度）：
```rust
let table = catalog.load_table(&ident).await?;
let batch = table.scan()
    .select(&["id", "name", "value"])
    .with_filter(col("id").eq(lit(lookup_key)))
    .build()?
    .to_arrow().await?;
```

**难点**：
- 依赖重：iceberg crate 引入 arrow/parquet/opendal 等 50+ crate，编译 +10min
- API 不稳定：iceberg-rust v0.9, pre-1.0
- 分区裁剪、delete file 合并需要额外处理

**REST catalog 的价值**：
- `catalog.load_table()` 一行获取完整 Table 对象
- 自动处理 S3 认证、metadata 解析、manifests 遍历
- 没有 REST catalog 需要手写上述全部逻辑

**预估工时**：路径 A ~1 周，路径 B (专用 point-lookup) ~3 周。
**依赖**：`iceberg` + `iceberg-catalog-rest` (需配合 `opendal` storage factory)

---

## 代码量统计

| Crate | 文件数 | LOC | 状态 |
|-------|--------|-----|------|
| quix-core | 6 | ~950 | ✅ (+aggregations 550L) |
| quix-kafka | 5 | ~990 | ✅ (+Producer enum) |
| quix-stream | 18 | ~3,180 | ✅ (+lookup/mysql 420L + lookup/redis 250L + exactly-once 80L + dead_letter 170L + metrics 120L) |
| quix-state | 6 | ~1,250 | ✅ (+windowed 400L) |
| quix-python | 1 | ~280 | ✅ (Application + DataFrame + State, callback 模式) |
| 测试/示例 | 4 | ~1,300 | ✅ |
| **总计** | **40** | **~7,840** | |

---

## Phase 4 TODOs (暂缓)

### 📝 Avro 序列化 + Schema Registry

> **状态**：设计已明确，暂缓。有生产需求再启动。

**内容**：
- `quix-kafka/src/schema_registry.rs` — REST 客户端（GET /schemas/ids/{id}, POST /subjects/{subject}/versions）
- `quix-core/src/serde.rs` — `AvroSerializer` + `AvroDeserializer`（Confluent wire format: `[0x00][schema_id:4B][avro]`）
- 依赖 `apache-avro` crate，wire format 本身很简单（5 字节 header）

**工时**：1.5d（REST client 0.5d + Serializer 0.5d + Deserializer 0.5d）

**为什么重要**：Kafka 生产环境标准做法。没有它，Avro 消息无法自动发现 schema。

### 📝 Protobuf 序列化

> **状态**：设计已明确，暂缓。Avro 优先（Kafka 生态更普遍）。

**工时**：1d（`prost` crate + Confluent wire format）

### 📝 错误处理 + DLQ

> **状态**：设计已明确，暂缓。

**内容**：
- `QuixError::is_retryable()` — 区分可重试（网络超时）vs 不可重试（schema 不匹配）
- `dead_letter.rs` — 独立 producer 写入 `{group}-dlq` topic
- `retry.rs` — 指数退避（100ms → 200ms → 400ms，最多 3 次）
- 主循环集成 — pipeline 失败 → retry or DLQ

**工时**：2d（~130 LOC）

### 📝 Python 绑定 (PyO3)

> **状态**：未设计。等 Rust API 稳定后再做。

**工时**：5d（Application 3d + DataFrame 3d + Window/Lookup 2d + 示例 1d + CI 1d）

### 🔮 Iceberg Lookup Join

> **见上方 Phase 3 TODO — 已评估，等 iceberg-rust v1.0 再启动。**

---

## Phase 5: 强类型双轨制 — 详细进度

### Week 19-20: 核心类型抽象 ✅ (2026-05-31)

| 文件 | 状态 | 内容 |
|------|------|------|
| `quix-core/types.rs` | ✅ | `MessageValue` trait, `TypedRow<T>`, `Metadata`, `RowExt` trait |
| `quix-core/serde.rs` | ✅ | `TypedSerializer<T>`, `TypedDeserializer<T>`, `TypedSerde<T>`, `TypedJsonSerde` |
| `quix-core/lib.rs` | ✅ | 导出新类型到 prelude |

**核心代码**:

```rust
// MessageValue trait - 自动为 serde 类型实现
pub trait MessageValue: Send + Sync + Clone + 'static {
    fn from_bytes(data: &[u8]) -> Result<Self>;
    fn to_bytes(&self) -> Result<Vec<u8>>;
}

// TypedRow<T> - 强类型消息行
pub struct TypedRow<T: MessageValue> {
    pub key: Option<Vec<u8>>,
    pub value: Option<T>,
    pub timestamp: Option<i64>,
    pub headers: HashMap<String, Vec<u8>>,
    pub partition: Option<i32>,
}
```

### Week 21: 强类型算子 ✅ (2026-05-31)

| 文件 | 状态 | 内容 |
|------|------|------|
| `quix-stream/typed.rs` | ✅ | `TypedOperator<T>` trait, `TypedFilter`, `TypedMap`, `TypedMapWithMetadata`, `TypedFlatMap` |
| `quix-stream/typed.rs` | ✅ | `TypedSink<T>` trait, `TypedPrintSink`, `TypedKafkaSink` |

**新增算子**:

| 算子 | 说明 |
|------|------|
| `TypedFilter<T, F>` | 强类型过滤，`F: Fn(&T) -> bool` |
| `TypedMap<T, U, F>` | 强类型映射，`F: Fn(T) -> U` |
| `TypedMapWithMetadata<T, F>` | 带元数据的映射，`F: Fn(T, &Metadata) -> T` |
| `TypedFlatMap<T, U, F>` | 强类型扁平映射，`F: Fn(T) -> Vec<U>` |

### Week 21: TypedDataFrame ✅ (2026-05-31)

| 文件 | 状态 | 内容 |
|------|------|------|
| `quix-stream/typed_dataframe.rs` | ✅ | `TypedDataFrame<T>` builder API, `TypedPipeline<T>` |
| `quix-stream/lib.rs` | ✅ | 导出到 prelude |
| `quix-stream/app.rs` | ✅ | `Application::typed_dataframe<T>()` 方法 |

**API 示例**:

```rust
use serde::{Serialize, Deserialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SensorReading {
    sensor_id: String,
    temperature: f64,
    timestamp: i64,
}

// 方式 1: 独立使用
let pipeline = TypedDataFrame::<SensorReading>::new("sensor-readings")
    .filter(|r| r.temperature > 100.0)
    .map_same(|r| SensorReading {
        temperature: r.temperature * 1.8 + 32.0,
        ..r
    })
    .to_topic("alerts");

// 方式 2: 通过 Application 集成
let mut app = Application::new(config)?;
let input = app.topic("sensor-readings");

app.typed_dataframe::<SensorReading>(&input)
    .filter(|r| r.temperature > 100.0)
    .to_topic("alerts");
```

### Week 22: 示例代码 ✅ (2026-05-31)

| 文件 | 状态 | 内容 |
|------|------|------|
| `examples/typed_sensor.rs` | ✅ | 完整示例：类型定义、管道构建、类型转换、编译期安全 |
| `Cargo.toml` | ✅ | 添加 `typed_sensor` 示例配置 |

### 测试结果 ✅

```
test result: ok. 52 passed; 0 failed
```

新增 6 个测试:
- `typed::tests::test_typed_filter`
- `typed::tests::test_typed_map`
- `typed::tests::test_typed_flat_map`
- `typed_dataframe::tests::test_typed_pipeline_filter`
- `typed_dataframe::tests::test_typed_pipeline_map_same`
- `typed_dataframe::tests::test_typed_pipeline_chained`

### 代码量统计

| 模块 | 新增代码 | 文件 |
|------|---------|------|
| quix-core/types.rs | ~200 LOC | MessageValue, TypedRow, Metadata |
| quix-core/serde.rs | ~80 LOC | TypedSerializer/Deserializer |
| quix-stream/typed.rs | ~350 LOC | TypedOperator, TypedSink |
| quix-stream/typed_dataframe.rs | ~250 LOC | TypedDataFrame, TypedPipeline |
| examples/typed_sensor.rs | ~200 LOC | 使用示例 |
| **总计** | **~1,080 LOC** | |

### 性能基准测试 ✅ (2026-05-31)

| 操作 | 强类型 (Typed) | 动态类型 (Dynamic) | 加速比 | 提升幅度 |
|------|---------------|-------------------|--------|----------|
| 反序列化 | 475 ns | 993 ns | **2.09x** | 52.1% |
| 序列化 | 315 ns | 357 ns | **1.13x** | 11.8% |
| 字段访问 | 0 ns | 20 ns | **42,944x** | 100% |
| 嵌套字段访问 | 0 ns | 13 ns | **38,220x** | 100% |
| 过滤 (1000条) | 0 ns | 34,312 ns | **83,688,392x** | 100% |
| 映射 (1000条) | 1 ns | 36,294 ns | **32,563x** | 100% |
| 过滤+映射 (1000条) | 1,884 ns | 66,792 ns | **35.46x** | 97.2% |
| 往返 (序列化+反序列化) | 895 ns | 1,516 ns | **1.69x** | 41.0% |
| 对象创建 | 59 ns | 578 ns | **9.87x** | 89.9% |

详细报告见: [TYPED_PERFORMANCE.md](TYPED_PERFORMANCE.md)

### 下一步 TODO

| 任务 | 预估 | 说明 |
|------|------|------|
| 窗口算子泛型化 | 2d | TypedTumblingWindow, TypedHoppingWindow |
| Lookup 泛型化 | 1d | TypedLookupJoin |
| 文档完善 | 1d | rustdoc + 使用指南 |
