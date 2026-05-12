# Kafka 本地部署踩坑记录

> 环境：Kafka 4.2.0 (KRaft)、JDK 17、rdkafka 0.36、Rust tokio

---

## 坑 #1: KRaft 单节点启动需要 `controller.quorum.voters`

**现象**：
```
Because controller.quorum.voters is not set on this controller, you must specify
one of the following: --standalone, --initial-controllers, or --no-initial-controllers.
```

**原因**：Kafka 4.x KRaft 模式移除了 ZooKeeper，但单节点启动时 `config/server.properties` 默认缺少 `controller.quorum.voters`。

**解决**：在 `server.properties` 添加一行：
```properties
controller.quorum.voters=1@localhost:9093
```

---

## 坑 #2: `sleep()` 不会驱动 rebalance，必须 `poll()`

**现象**：Consumer subscribe 后 `sleep(1s)` 再 poll，永远拿不到消息，`assigned_partitions()` 返回空列表。

```rust
// ❌ 错误做法
consumer.subscribe(&[topic])?;
tokio::time::sleep(Duration::from_secs(1)).await;
consumer.poll(&deser)?; // → None (rebalance 还没完成)
```

**原因**：rdkafka 的 Consumer Group 协议通过 `poll()` 驱动。`subscribe()` 只是标记订阅但不会触发 JoinGroup。rebalance（JoinGroup → SyncGroup → Assign）需要通过多次 `poll()` 完成，`sleep()` 只是等在原地不做任何事。

**解决**：subscribe 后循环 poll 直到 `assigned_partitions()` 非空：

```rust
// ✅ 正确做法
consumer.subscribe(&[topic])?;
// 循环 poll 驱动 rebalance 直到分区分配完成
for _ in 0..20 {
    let _ = consumer.poll(&deser);
    if !consumer.assigned_partitions().is_empty() {
        break;
    }
}
// 现在可以正常消费了
```

**经验值**：本地单 partition 通常需要 2-4 次 poll (~1-2s) 才能完成 rebalance。

---

## 坑 #3: 消费循环不能第一次 `None` 就 break

**现象**：消费循环读到 `None` 就 break，永远收不到消息。

```rust
// ❌ 错误做法
for _ in 0..10 {
    match consumer.poll(&deser)? {
        Some(msg) => process(msg),
        None => break, // ← 第一次 poll 经常返回 None（超时），直接退出了
    }
}
```

**原因**：`BaseConsumer.poll(timeout)` 在 timeout 内没消息就返回 `None`。rebalance 期间 poll 可能返回 None，此时应继续 poll 而不是退出。

**解决**：区分"还没拿到消息"和"拿完了"：

```rust
// ✅ 正确做法
let mut processed = 0;
for _ in 0..max_polls {
    match consumer.poll(&deser)? {
        Some(msg) => {
            process(msg);
            processed += 1;
            if processed >= expected_count { break; }
        }
        None => {
            if processed > 0 { break; } // 拿到过消息后的超时才算结束
            // 否则继续 poll（可能在 rebalance）
        }
    }
}
```

---

## 坑 #4: Kafka CLI 找不到 Java

**现象**：
```
/home/.../kafka-run-class.sh: line 352: exec: java: not found
```

**原因**：Kafka shell 脚本依赖 `java` 在 PATH 中，但只在脚本启动时从 `JAVA_HOME` 推断。新终端中 `JAVA_HOME` 未设置。

**解决**：执行 Kafka CLI 命令前设置环境变量：
```bash
export JAVA_HOME=/path/to/jdk-17.0.18+8
export PATH=$JAVA_HOME/bin:$PATH
```

或者在 `~/.bashrc` 中永久设置。

---

## 坑 #5: poll_timeout 太大会拖慢测试

**现象**：测试中 `poll_timeout: 3s`，rebalance 3 次 poll × 3s = 9s 才能开始消费。

**原因**：每个 poll 调用如果没消息，会等满 timeout 才返回 None。

**解决**：开发测试用较短的 poll_timeout（如 500ms），生产环境按需调整。

```rust
// 测试环境
poll_timeout: Duration::from_millis(500)
// 生产环境（低延迟场景）
poll_timeout: Duration::from_millis(100)
```

---

## 坑 #6: `enable.partition.eof` 需设为 false

**现象**：消费者持续收到空消息（key=None, payload=None），干扰处理逻辑。

**原因**：rdkafka 默认会在消费到 partition 末尾时发送 EOF 消息。如果不处理，会被当作有效消息。

**解决**：consumer 配置中已有（在 `quix-kafka/src/consumer.rs`）：
```rust
.set("enable.partition.eof", "false")
```

---

## 快速参考：启动脚本

```bash
# 启动 Kafka
cd rust-quix-streams
bash scripts/start-kafka.sh

# 运行测试
cargo run --example operator_tests

# 停止 Kafka
bash scripts/stop-kafka.sh
```

---

## 常用 Kafka CLI 命令

```bash
export JAVA_HOME=/home/sadaharu/Downloads/jdk-17.0.18+8
KAFKA=/home/sadaharu/Downloads/kafka_2.13-4.2.0/bin

# 列出 topics
$KAFKA/kafka-topics.sh --bootstrap-server localhost:9092 --list

# 查看 topic 消息数
$KAFKA/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic mytopic --time -1

# 消费消息
$KAFKA/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic mytopic --from-beginning --max-messages 10

# 查看 consumer groups
$KAFKA/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

# 删除 topic
$KAFKA/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic mytopic
```

---

## 坑 #7: `ensure_topic` 不检查分区数 — Kafka auto-create 只建 1 分区

**现象**：测试创建 2 分区的 topic，rebalance 验证时 consumer 只能拿到 1 个分区。

**原因**：`TopicAdmin::ensure_topic()` 发现 topic 已存在就跳过。如果之前的测试跑崩了没有清理，或者 Kafka 的 `auto.create.topics.enable=true` 自动创建了 topic，分区数默认是 1（`num.partitions=1`）。

**解决**：`ensure_topic()` 现在检查已存在 topic 的分区数，不足时自动删除重建：

```rust
if self.topic_exists(name).await? {
    let current = self.partition_count(name).await?.unwrap_or(0);
    if current >= num_partitions {
        return Ok(()); // 满足要求，跳过
    }
    self.delete_topic(name).await?;
    tokio::time::sleep(Duration::from_millis(200)).await;
}
self.create_topic(name, num_partitions, replication_factor, None).await?;
```

---

## 坑 #8: Rebalance 测试偶现失败 — 需要双向 poll

**现象**：`test_consumer_group_rebalance` 有时 consumer2 永远拿不到分区，consumer1 的 LeaveGroup 请求超时。

**原因**：`BaseConsumer` 的 rebalance 协议需要**所有消费者**都持续 poll 来驱动状态机。如果 consumer1 subscribe 后拿到了全部分区就停止 poll，consumer2 join 时 consumer1 的 LeaveGroup 卡住不响应，整个 rebalance 超时。

**解决**：两个 consumer 同时 poll：

```rust
// ✅ 双向 poll 驱动 rebalance
for _ in 0..200 {
    let _ = consumer1.poll(&deserializer);
    let _ = consumer2.poll(&deserializer);
    if !consumer1.assigned_partitions().is_empty() 
       && !consumer2.assigned_partitions().is_empty() 
    {
        break;
    }
}
```

**经验值**：本地 2 分区 rebalance 通常需要 3-8 秒完成。

---

## 坑 #9: Operator 测试 topic 残留消息

**现象**：`operator_tests` 示例跑第二次时 Test 4 收到 4 条消息而不是预期的 2 条。

**原因**：示例使用固定 topic 名（`quix-test-sink-output`），且 consumer 配置 `auto_offset_reset: "earliest"`。上次测试写入的消息没有被清理，新 consumer 从头读到所有历史消息。

**解决**：
- 测试结束后清理 topic：`kafka-topics.sh --delete --topic quix-test-*`
- 或每次用 UUID 后缀生成唯一 topic 名
- 或在测试开始时先删除再创建 topic

```bash
# 一键清理所有测试 topic
export JAVA_HOME=/path/to/jdk-17.0.18+8
for t in $(kafka-topics.sh --bootstrap-server localhost:9092 --list | grep quix-test); do
    kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$t"
done
```

---

## 快速参考：启动脚本
