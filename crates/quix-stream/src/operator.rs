//! Operator and Sink traits — the building blocks of a streaming pipeline.
//!
//! Operators transform `Row` → `Vec<Row>`, sinks consume rows.

use quix_core::error::Result;
use quix_core::types::{Row, WindowResult};
use quix_state::transaction::PartitionTransaction;
use quix_state::windowed::WindowedPartitionTransaction;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::error;

use crate::lookup::{Lookup, LookupField};
use crate::state_store::StateStoreRef;

/// Type-erased window processing function.
///
/// Takes the message value, key, timestamp, and a windowed transaction,
/// returns (updated_windows, expired_windows).
pub type WindowProcessFn = Arc<
    dyn Fn(
            &serde_json::Value,
            &[u8],
            i64,
            &mut WindowedPartitionTransaction,
        ) -> (Vec<WindowResult>, Vec<WindowResult>)
        + Send
        + Sync,
>;

/// Output mode for window operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowOutputMode {
    /// Emit only when a window expires (final results).
    Final,
    /// Emit every time a window is updated.
    Updated,
    /// Emit both updated and expired windows.
    Both,
}

// ─── Lookup Join types ─────────────────────────────────────────

/// How to extract the lookup key from a message.
#[derive(Clone)]
pub enum LookupOn {
    /// Use the value at this JSON key.
    Column(String),
    /// Use the message key (converted to string).
    MessageKey,
}

// ─── Operator ──────────────────────────────────────────────────

/// A pipeline operator that processes rows.
///
/// Each operator receives a `Row` and may produce 0, 1, or multiple output rows.
/// Filters return empty vec to drop a row; flat_maps produce multiple rows.
#[derive(Clone)]
pub enum Operator {
    /// Filter: keep rows where `predicate(value)` returns true.
    Filter(Arc<dyn Fn(&serde_json::Value) -> bool + Send + Sync>),

    /// Map: transform the value.
    Map(Arc<dyn Fn(serde_json::Value) -> serde_json::Value + Send + Sync>),

    /// Map with metadata: transform using both value and row metadata.
    MapWithMetadata(Arc<dyn Fn(serde_json::Value, &Row) -> serde_json::Value + Send + Sync>),

    /// Flat map: produce 0..N rows from one input.
    FlatMap(Arc<dyn Fn(serde_json::Value) -> Vec<serde_json::Value> + Send + Sync>),

    /// Stateful map: transform with access to per-partition state (RocksDB + optional changelog).
    MapStateful {
        /// Reference to the state store with optional changelog support.
        store_ref: StateStoreRef,
        /// User function: (value, &mut PartitionTransaction) → new_value.
        f: Arc<
            dyn Fn(serde_json::Value, &mut PartitionTransaction) -> serde_json::Value
                + Send
                + Sync,
        >,
    },

    /// Window operator: aggregate messages over time windows.
    Window {
        /// Reference to the state store with optional changelog support.
        store_ref: StateStoreRef,
        /// Type-erased window processing function (tumbling, hopping, etc.).
        process: WindowProcessFn,
        /// What to emit: expired windows only, updated only, or both.
        output_mode: WindowOutputMode,
    },

    /// Lookup join: enrich rows by querying an external data source.
    LookupJoin {
        /// The lookup implementation (shared reference).
        lookup: Arc<dyn Lookup>,
        /// Field definitions keyed by target field name (wrapped in Arc for Clone).
        fields: Arc<HashMap<String, Box<dyn LookupField>>>,
        /// How to extract the lookup key.
        on: LookupOn,
    },
}

impl Operator {
    /// Create a filter operator.
    pub fn filter<F>(f: F) -> Self
    where
        F: Fn(&serde_json::Value) -> bool + Send + Sync + 'static,
    {
        Operator::Filter(Arc::new(f))
    }

    /// Create a map operator.
    pub fn map<F>(f: F) -> Self
    where
        F: Fn(serde_json::Value) -> serde_json::Value + Send + Sync + 'static,
    {
        Operator::Map(Arc::new(f))
    }

    /// Create a map_with_metadata operator.
    pub fn map_with_metadata<F>(f: F) -> Self
    where
        F: Fn(serde_json::Value, &Row) -> serde_json::Value + Send + Sync + 'static,
    {
        Operator::MapWithMetadata(Arc::new(f))
    }

    /// Create a flat_map operator.
    pub fn flat_map<F>(f: F) -> Self
    where
        F: Fn(serde_json::Value) -> Vec<serde_json::Value> + Send + Sync + 'static,
    {
        Operator::FlatMap(Arc::new(f))
    }

    /// Create a map_stateful operator.
    ///
    /// The user function receives the row value and a `&mut PartitionTransaction`
    /// for reading and writing state scoped to the current partition.
    ///
    /// # Arguments
    /// * `state_ref` - A handle to the state store with optional changelog support.
    ///   Obtained from `StateStoreManager::get_or_create_stateful()` or
    ///   `Application::state_store()`.
    /// * `f` - The transformation function.
    pub fn map_stateful<F>(state_ref: StateStoreRef, f: F) -> Self
    where
        F: Fn(serde_json::Value, &mut PartitionTransaction) -> serde_json::Value
            + Send
            + Sync
            + 'static,
    {
        Operator::MapStateful {
            store_ref: state_ref,
            f: Arc::new(f),
        }
    }

    /// Create a window operator.
    ///
    /// The `process` function receives the value, message key, timestamp,
    /// and a `&mut WindowedPartitionTransaction`. It should return
    /// `(updated_windows, expired_windows)`.
    pub fn window(
        state_ref: StateStoreRef,
        process: WindowProcessFn,
        output_mode: WindowOutputMode,
    ) -> Self {
        Operator::Window {
            store_ref: state_ref,
            process,
            output_mode,
        }
    }

    /// Apply this operator to a row, producing 0..N output rows.
    pub fn apply(&self, row: Row) -> Result<Vec<Row>> {
        match self {
            Operator::Filter(predicate) => {
                if let Some(ref v) = row.value {
                    if predicate(v) {
                        Ok(vec![row])
                    } else {
                        Ok(vec![])
                    }
                } else {
                    Ok(vec![])
                }
            }
            Operator::Map(f) => {
                let value = row.value.as_ref().map(|v| f(v.clone()));
                Ok(vec![Row {
                    value,
                    ..row
                }])
            }
            Operator::MapWithMetadata(f) => {
                let value = row.value.as_ref().map(|v| f(v.clone(), &row));
                Ok(vec![Row {
                    value,
                    ..row
                }])
            }
            Operator::FlatMap(f) => {
                if let Some(ref v) = row.value {
                    let values = f(v.clone());
                    Ok(values
                        .into_iter()
                        .map(|val| Row {
                            value: Some(val),
                            ..row.clone()
                        })
                        .collect())
                } else {
                    Ok(vec![])
                }
            }
            Operator::MapStateful { store_ref, f } => {
                let partition = row.partition.unwrap_or(0);
                let mut tx = store_ref.begin_transaction(partition);

                let result_value = if let Some(ref v) = row.value {
                    Some(f(v.clone(), &mut tx))
                } else {
                    // Even for null values, let the function run with serde_json::Value::Null
                    Some(f(serde_json::Value::Null, &mut tx))
                };

                // Commit the transaction to persist state changes
                // (and fire-and-forget to changelog if configured)
                if let Err(e) = tx.commit() {
                    error!(
                        "Failed to commit state transaction (partition {}): {}",
                        partition, e
                    );
                    return Err(e);
                }

                Ok(vec![Row {
                    value: result_value,
                    ..row
                }])
            }
            Operator::Window {
                store_ref,
                process,
                output_mode,
            } => {
                let partition = row.partition.unwrap_or(0);
                let mut tx = store_ref.begin_transaction(partition);

                let value = row.value.as_ref().cloned().unwrap_or(serde_json::Value::Null);
                let key_bytes = row
                    .key
                    .clone()
                    .unwrap_or_else(|| b"__null__".to_vec());
                let timestamp_ms = row.timestamp.unwrap_or(0);

                let mut wtx = WindowedPartitionTransaction::new(&mut tx);
                let (updated, expired) = process(&value, &key_bytes, timestamp_ms, &mut wtx);

                // Commit the transaction to persist state changes
                if let Err(e) = tx.commit() {
                    error!(
                        "Failed to commit window transaction (partition {}): {}",
                        partition, e
                    );
                    return Err(e);
                }

                // Build output rows based on output_mode
                let mut result_rows = Vec::new();

                let emit_updated = matches!(output_mode, WindowOutputMode::Updated | WindowOutputMode::Both);
                let emit_expired = matches!(output_mode, WindowOutputMode::Final | WindowOutputMode::Both);

                if emit_updated {
                    for w in &updated {
                        result_rows.push(Row {
                            key: row.key.clone(),
                            value: Some(serde_json::to_value(w).unwrap_or(Value::Null)),
                            timestamp: Some(w.start),
                            headers: row.headers.clone(),
                            partition: row.partition,
                        });
                    }
                }

                if emit_expired {
                    for w in &expired {
                        result_rows.push(Row {
                            key: row.key.clone(),
                            value: Some(serde_json::to_value(w).unwrap_or(Value::Null)),
                            timestamp: Some(w.start),
                            headers: row.headers.clone(),
                            partition: row.partition,
                        });
                    }
                }

                Ok(result_rows)
            }
            Operator::LookupJoin { lookup, fields, on } => {
                // Extract the lookup key
                let lookup_key = match on {
                    LookupOn::Column(col) => {
                        if let Some(ref v) = row.value {
                            v.get(col)
                                .map(|v| match v {
                                    Value::String(s) => s.clone(),
                                    other => other.to_string(),
                                })
                                .unwrap_or_default()
                        } else {
                            String::new()
                        }
                    }
                    LookupOn::MessageKey => {
                        if let Some(ref k) = row.key {
                            String::from_utf8_lossy(k).to_string()
                        } else {
                            String::new()
                        }
                    }
                };

                // Enrich the value in-place
                if let Some(ref v) = row.value {
                    let mut map = match v {
                        Value::Object(m) => m.clone(),
                        other => {
                            let mut m = serde_json::Map::new();
                            m.insert("_value".to_string(), other.clone());
                            m
                        }
                    };

                    let msg_key = row.key.as_ref().and_then(|k| {
                        String::from_utf8(k.clone()).ok()
                            .map(serde_json::Value::String)
                    });
                    let ts = row.timestamp.unwrap_or(0);

                    lookup.join(fields, &lookup_key, &mut map, msg_key.as_ref(), ts)?;

                    Ok(vec![Row {
                        value: Some(Value::Object(map)),
                        ..row
                    }])
                } else {
                    Ok(vec![row])
                }
            }
        }
    }
}

// ─── Sink ──────────────────────────────────────────────────────

/// A sink consumes rows (e.g. writes to Kafka, prints to stdout).
#[async_trait::async_trait]
pub trait Sink: Send + Sync {
    /// Write a single row to the sink.
    async fn write(&self, row: Row) -> Result<()>;

    /// Flush any buffered writes.
    async fn flush(&self) -> Result<()>;
}

// ─── PrintSink ─────────────────────────────────────────────────

/// A sink that prints rows to stdout (for debugging).
pub struct PrintSink {
    prefix: String,
}

impl PrintSink {
    pub fn new(prefix: impl Into<String>) -> Self {
        Self {
            prefix: prefix.into(),
        }
    }
}

#[async_trait::async_trait]
impl Sink for PrintSink {
    async fn write(&self, row: Row) -> Result<()> {
        match &row.value {
            Some(v) => println!("{}: {}", self.prefix, serde_json::to_string_pretty(v).unwrap_or_default()),
            None => println!("{}: <null>", self.prefix),
        }
        Ok(())
    }

    async fn flush(&self) -> Result<()> {
        Ok(())
    }
}

// ─── Tests ─────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use quix_state::prelude::RocksDBStore;
    use serde_json::json;

    fn make_row(value: serde_json::Value) -> Row {
        Row::new(value)
    }

    #[test]
    fn test_filter_keep() {
        let op = Operator::filter(|v| v["temp"].as_f64().unwrap_or(0.0) > 100.0);
        let row = make_row(json!({"temp": 150.0}));
        let result = op.apply(row).unwrap();
        assert_eq!(result.len(), 1);
    }

    #[test]
    fn test_filter_drop() {
        let op = Operator::filter(|v| v["temp"].as_f64().unwrap_or(0.0) > 100.0);
        let row = make_row(json!({"temp": 50.0}));
        let result = op.apply(row).unwrap();
        assert_eq!(result.len(), 0);
    }

    #[test]
    fn test_map() {
        let op = Operator::map(|v| json!({"sensor": v["id"], "value": v["reading"]}));
        let row = make_row(json!({"id": "s1", "reading": 42.0}));
        let result = op.apply(row).unwrap();
        assert_eq!(result.len(), 1);
        let out = result[0].value.as_ref().unwrap();
        assert_eq!(out["sensor"], json!("s1"));
        assert_eq!(out["value"], json!(42.0));
    }

    #[test]
    fn test_filter_null_value() {
        let op = Operator::filter(|v| v["x"].as_f64().unwrap_or(0.0) > 0.0);
        let row = Row {
            value: None,
            ..Row::new(json!({}))
        };
        let result = op.apply(row).unwrap();
        assert_eq!(result.len(), 0);
    }

    #[test]
    fn test_flat_map() {
        let op = Operator::flat_map(|v| {
            let items: Vec<serde_json::Value> = v["items"]
                .as_array()
                .unwrap()
                .iter()
                .cloned()
                .collect();
            items
        });
        let row = make_row(json!({"items": [1, 2, 3]}));
        let result = op.apply(row).unwrap();
        assert_eq!(result.len(), 3);
    }

    // ─── MapStateful tests ────────────────────────────────────

    fn open_test_store() -> (tempfile::TempDir, Arc<RocksDBStore>) {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(
            RocksDBStore::open(
                tmp.path().join("test.rocksdb"),
                &quix_state::rocksdb::RocksDBOptions::default(),
            )
            .unwrap(),
        );
        (tmp, store)
    }

    fn make_row_with_partition(value: serde_json::Value, partition: i32) -> Row {
        Row {
            value: Some(value),
            partition: Some(partition),
            ..Row::new(json!({}))
        }
    }

    #[test]
    fn test_map_stateful_counter() {
        let (_tmp, store) = open_test_store();

        let op = Operator::map_stateful(StateStoreRef::new(Arc::clone(&store)), |value, tx| {
            let key = value["id"].as_str().unwrap().as_bytes().to_vec();
            let count = tx
                .get(&key)
                .unwrap()
                .and_then(|v| String::from_utf8(v).ok())
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
                + 1;
            tx.set(key.clone(), count.to_string().into_bytes());
            json!({"id": value["id"], "count": count})
        });

        // First message: sensor_a should have count 1
        let row1 = make_row_with_partition(json!({"id": "sensor_a"}), 0);
        let result1 = op.apply(row1).unwrap();
        assert_eq!(result1.len(), 1);
        assert_eq!(result1[0].value.as_ref().unwrap()["count"], json!(1));

        // Second message: same sensor, count should be 2
        let row2 = make_row_with_partition(json!({"id": "sensor_a"}), 0);
        let result2 = op.apply(row2).unwrap();
        assert_eq!(result2[0].value.as_ref().unwrap()["count"], json!(2));

        // Third message: different sensor, starts from 1
        let row3 = make_row_with_partition(json!({"id": "sensor_b"}), 0);
        let result3 = op.apply(row3).unwrap();
        assert_eq!(result3[0].value.as_ref().unwrap()["count"], json!(1));
    }

    #[test]
    fn test_map_stateful_accumulator() {
        let (_tmp, store) = open_test_store();

        let op = Operator::map_stateful(StateStoreRef::new(Arc::clone(&store)), |value, tx| {
            let key = b"total".to_vec();
            let current = tx
                .get(&key)
                .unwrap()
                .and_then(|v| String::from_utf8(v).ok())
                .and_then(|s| s.parse::<f64>().ok())
                .unwrap_or(0.0);

            let delta = value["amount"].as_f64().unwrap_or(0.0);
            let new_total = current + delta;
            tx.set(key, new_total.to_string().into_bytes());
            json!({"total": new_total, "delta": delta})
        });

        let row1 = make_row_with_partition(json!({"amount": 10.0}), 0);
        let r1 = op.apply(row1).unwrap();
        assert!((r1[0].value.as_ref().unwrap()["total"].as_f64().unwrap() - 10.0).abs() < 0.01);

        let row2 = make_row_with_partition(json!({"amount": 25.5}), 0);
        let r2 = op.apply(row2).unwrap();
        assert!((r2[0].value.as_ref().unwrap()["total"].as_f64().unwrap() - 35.5).abs() < 0.01);

        let row3 = make_row_with_partition(json!({"amount": -5.0}), 0);
        let r3 = op.apply(row3).unwrap();
        assert!((r3[0].value.as_ref().unwrap()["total"].as_f64().unwrap() - 30.5).abs() < 0.01);
    }

    #[test]
    fn test_map_stateful_partition_isolation() {
        let (_tmp, store) = open_test_store();

        // Same store, same key, but different partitions
        let op = Operator::map_stateful(StateStoreRef::new(Arc::clone(&store)), |value, tx| {
            let key = b"counter".to_vec();
            let count = tx
                .get(&key)
                .unwrap()
                .and_then(|v| String::from_utf8(v).ok())
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
                + 1;
            tx.set(key, count.to_string().into_bytes());
            json!({"count": count, "partition": value["partition"]})
        });

        // Process messages on partition 0
        let r0 = op
            .apply(make_row_with_partition(json!({"partition": 0}), 0))
            .unwrap();
        assert_eq!(r0[0].value.as_ref().unwrap()["count"], json!(1));

        let r0b = op
            .apply(make_row_with_partition(json!({"partition": 0}), 0))
            .unwrap();
        assert_eq!(r0b[0].value.as_ref().unwrap()["count"], json!(2));

        // Process messages on partition 1 — should start at 1
        let r1 = op
            .apply(make_row_with_partition(json!({"partition": 1}), 1))
            .unwrap();
        assert_eq!(r1[0].value.as_ref().unwrap()["count"], json!(1));

        // Partition 0 should still be at 2
        let r0c = op
            .apply(make_row_with_partition(json!({"partition": 0}), 0))
            .unwrap();
        assert_eq!(r0c[0].value.as_ref().unwrap()["count"], json!(3));
    }

    #[test]
    fn test_map_stateful_falls_back_to_partition_0_when_none() {
        let (_tmp, store) = open_test_store();

        let op = Operator::map_stateful(StateStoreRef::new(Arc::clone(&store)), |_value, tx| {
            let key = b"x".to_vec();
            let count = tx
                .get(&key)
                .unwrap()
                .and_then(|v| String::from_utf8(v).ok())
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
                + 1;
            tx.set(key, count.to_string().into_bytes());
            json!({"count": count})
        });

        // Row without partition should default to partition 0
        let row1 = Row {
            value: Some(json!({})),
            partition: None,
            ..Row::new(json!({}))
        };
        let r1 = op.apply(row1).unwrap();
        assert_eq!(r1[0].value.as_ref().unwrap()["count"], json!(1));

        // Row with explicit partition 0 should share the same state
        let row2 = make_row_with_partition(json!({}), 0);
        let r2 = op.apply(row2).unwrap();
        assert_eq!(r2[0].value.as_ref().unwrap()["count"], json!(2));
    }

    #[test]
    fn test_map_stateful_null_value() {
        let (_tmp, store) = open_test_store();

        let op = Operator::map_stateful(StateStoreRef::new(Arc::clone(&store)), |value, tx| {
            // Track that we were called, even with null
            let key = b"seen".to_vec();
            tx.set(key, b"true".to_vec());
            // Return the original value (null)
            value
        });

        let row = Row {
            value: None,
            partition: Some(0),
            ..Row::new(json!({}))
        };
        let result = op.apply(row).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].value.as_ref().unwrap().is_null());
    }

    #[test]
    fn test_map_stateful_with_delete() {
        let (_tmp, store) = open_test_store();

        let op = Operator::map_stateful(StateStoreRef::new(Arc::clone(&store)), |value, tx| {
            let key = b"flag".to_vec();
            if value["action"].as_str() == Some("clear") {
                tx.delete(key);
                json!({"status": "cleared"})
            } else {
                tx.set(key.clone(), b"set".to_vec());
                json!({"status": "set"})
            }
        });

        // Set the flag
        let r1 = op
            .apply(make_row_with_partition(json!({"action": "write"}), 0))
            .unwrap();
        assert_eq!(r1[0].value.as_ref().unwrap()["status"], json!("set"));

        // Clear the flag
        let r2 = op
            .apply(make_row_with_partition(json!({"action": "clear"}), 0))
            .unwrap();
        assert_eq!(r2[0].value.as_ref().unwrap()["status"], json!("cleared"));
    }

    #[test]
    fn test_map_stateful_chained_with_other_ops() {
        let (_tmp, store) = open_test_store();

        // Combine filter → map_stateful → map in a single pipeline
        let filter_op = Operator::filter(|v| v["value"].as_f64().unwrap_or(0.0) > 10.0);
        let stateful_op = Operator::map_stateful(
            StateStoreRef::new(Arc::clone(&store)),
            |value, tx| {
                let key = b"total".to_vec();
                let total = tx
                    .get(&key)
                    .unwrap()
                    .and_then(|v| String::from_utf8(v).ok())
                    .and_then(|s| s.parse::<f64>().ok())
                    .unwrap_or(0.0);
                let new_total = total + value["value"].as_f64().unwrap_or(0.0);
                tx.set(key, new_total.to_string().into_bytes());
                json!({"value": value["value"], "running_total": new_total})
            },
        );
        let map_op = Operator::map(|v| json!({"rt": v["running_total"]}));

        let ops = vec![filter_op, stateful_op, map_op];

        // Simulate pipeline: apply each op in sequence
        fn process_row(
            ops: &[Operator],
            row: Row,
        ) -> Result<Vec<Row>> {
            let mut rows = vec![row];
            for op in ops {
                let mut next = Vec::new();
                for r in rows {
                    next.extend(op.apply(r)?);
                }
                rows = next;
                if rows.is_empty() {
                    return Ok(vec![]);
                }
            }
            Ok(rows)
        }

        // This should be filtered out (value 5.0 <= 10.0)
        let r1 = process_row(
            &ops,
            make_row_with_partition(json!({"value": 5.0}), 0),
        )
        .unwrap();
        assert!(r1.is_empty());

        // This should pass filter and update state
        let r2 = process_row(
            &ops,
            make_row_with_partition(json!({"value": 20.0}), 0),
        )
        .unwrap();
        assert_eq!(r2.len(), 1);
        assert!((r2[0].value.as_ref().unwrap()["rt"].as_f64().unwrap() - 20.0).abs() < 0.01);

        // Another valid value
        let r3 = process_row(
            &ops,
            make_row_with_partition(json!({"value": 30.0}), 0),
        )
        .unwrap();
        assert!((r3[0].value.as_ref().unwrap()["rt"].as_f64().unwrap() - 50.0).abs() < 0.01);
    }
}
