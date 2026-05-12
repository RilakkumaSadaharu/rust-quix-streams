# 🦀 Rust Quix Streams

> 用 Rust 重新构想的高性能流处理引擎，灵感源自 [Quix Streams](https://quix.io/docs/client-library-intro.html)

[![Rust](https://img.shields.io/badge/rust-1.80+-orange.svg)](https://www.rust-lang.org)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Status](https://img.shields.io/badge/status-alpha-yellow.svg)]()

**Rust Quix Streams** 是一个基于 Kafka 的流处理框架，提供类似 Pandas 的 Streaming DataFrame API。你可以在 Rust 中以声明式、函数式的方式构建实时数据管道，享受原生性能、零 GC 停顿和内存安全。

---

## ✨ 特性

| 特性 | 状态 |
|------|------|
| 🧩 **Streaming DataFrame API** | `filter` · `map` · `flat_map` · `map_with_metadata` · `to_topic` · `print` |
| 🗄️ **状态管理** | RocksDB 分区存储 + 事务 + ACID 写入 |
| 🪟 **时间窗口** | Tumbling / Hopping 窗口 + 多维度聚合 |
| 🔍 **外部 Lookup** | Redis / MySQL 实时维表关联 |
| 📦 **Kafka 集成** | 消费者组、事务生产者、Changelog、Exactly-Once |
| 🐍 **Python 绑定** | PyO3 导出 DataFrame API 给 Python 使用 |
| 🛡️ **错误处理** | Dead Letter Queue（死信队列）+ 可恢复错误 |
| 📊 **Metrics** | Prometheus 兼容指标导出 |
| ✅ **检查点** | 按时间/条数自动提交 offset |

---

## 📦 架构

```
┌─────────────────────────────────────────────┐
│                  quix-stream                 │
│  Application · DataFrame · Pipeline · Window │
├──────────┬──────────┬──────────┬────────────┤
│ quix-kafka │ quix-state │ quix-core │quix-python│
│ consumer  │ RocksDB   │ types    │  PyO3     │
│ producer  │ partition │ serde    │  bindings │
│ changelog │ txn       │ timestamp│           │
│           │ windowed  │ error    │           │
└──────────┴──────────┴──────────┴────────────┘
```

| Crate | 说明 |
|-------|------|
| **quix-core** | 核心类型（Message, Row）、序列化、时间戳提取、错误类型 |
| **quix-kafka** | Kafka 消费者/生产者、事务、Changelog 回放恢复 |
| **quix-state** | RocksDB 分区存储、带 ACID 的分区事务、窗口状态 |
| **quix-stream** | Streaming DataFrame、算子链、窗口、Lookup、Pipeline 执行器 |
| **quix-python** | Python 绑定，在 Python 中使用 Streaming DataFrame |

---

## 🚀 快速开始

### 环境要求

- Rust 1.80+
- Kafka 集群（本地开发可用 `scripts/start-kafka.sh`）

### 运行示例

```bash
# 克隆仓库
git clone git@github.com:RilakkumaSadaharu/rust-quix-streams.git
cd rust-quix-streams

# 启动 Kafka
bash scripts/start-kafka.sh

# 运行简单过滤示例
cargo run --example simple_filter
```

### 简单示例

```rust
use quix_core::types::ProcessingGuarantee;
use quix_stream::app::{Application, ApplicationConfig};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = ApplicationConfig::new("my_app")
        .brokers("localhost:9092")
        .guarantee(ProcessingGuarantee::AtLeastOnce);

    let mut app = Application::new(config);

    // 定义流处理管道
    let sdf = app.topic("input-topic");
    sdf.filter(|row| row.value["temperature"].as_f64() > 30.0)
       .map(|row| { row.value["alert"] = "HIGH".into(); row })
       .to_topic("alert-topic");

    // 启动应用
    app.run().await?;
    Ok(())
}
```

---

## 📊 开发进度

```
Phase 1 (核心运行时):   ████████████████████  100% ✅
Phase 2 (状态管理):     ████████████████████  100% ✅
Phase 3 (窗口 + Lookup):  ████████████████████  100% ✅
Phase 4 (打磨 + 生态):  ██████████████░░░░░░  ~70%

总体:                  █████████████████░░  ~85%
```

---

## 🤖 贡献

本项目使用 GitHub Actions bot 辅助开发。欢迎提交 Issue 和 PR！

---

## 📄 许可证

[Apache 2.0](LICENSE)
