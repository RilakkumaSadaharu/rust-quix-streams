//! Strongly-typed operator and sink traits for Phase 5.
//!
//! This module provides the `TypedOperator` and `TypedSink` traits that work
//! with concrete types instead of `serde_json::Value`, offering:
//! - Compile-time type checking
//! - Direct field access (no string key lookup)
//! - Better performance (no heap allocation for small types)

use quix_core::error::Result;
use quix_core::types::{MessageValue, Metadata, TypedRow};
use std::sync::Arc;

// ─── TypedOperator ─────────────────────────────────────────────

/// A strongly-typed operator that transforms `TypedRow<T>` → `TypedRow<U>`.
///
/// Unlike `Operator` which works with `serde_json::Value`, typed operators
/// work with concrete types, providing compile-time safety and better performance.
#[async_trait::async_trait]
pub trait TypedOperator<T: MessageValue>: Send + Sync {
    /// The output type of this operator.
    type Output: MessageValue;

    /// Process a single row, producing 0..N output rows.
    async fn process(&self, row: TypedRow<T>) -> Result<Vec<TypedRow<Self::Output>>>;
}

// ─── Filter ────────────────────────────────────────────────────

/// A strongly-typed filter operator.
pub struct TypedFilter<T, F>
where
    T: MessageValue,
    F: Fn(&T) -> bool + Send + Sync,
{
    predicate: F,
    _phantom: std::marker::PhantomData<T>,
}

impl<T, F> TypedFilter<T, F>
where
    T: MessageValue,
    F: Fn(&T) -> bool + Send + Sync,
{
    pub fn new(predicate: F) -> Self {
        Self {
            predicate,
            _phantom: std::marker::PhantomData,
        }
    }
}

#[async_trait::async_trait]
impl<T, F> TypedOperator<T> for TypedFilter<T, F>
where
    T: MessageValue,
    F: Fn(&T) -> bool + Send + Sync,
{
    type Output = T;

    async fn process(&self, row: TypedRow<T>) -> Result<Vec<TypedRow<Self::Output>>> {
        match &row.value {
            Some(v) if (self.predicate)(v) => Ok(vec![row]),
            _ => Ok(vec![]),
        }
    }
}

// ─── Map ───────────────────────────────────────────────────────

/// A strongly-typed map operator that transforms T → U.
pub struct TypedMap<T, U, F>
where
    T: MessageValue,
    U: MessageValue,
    F: Fn(T) -> U + Send + Sync,
{
    transform: F,
    _phantom: std::marker::PhantomData<(T, U)>,
}

impl<T, U, F> TypedMap<T, U, F>
where
    T: MessageValue,
    U: MessageValue,
    F: Fn(T) -> U + Send + Sync,
{
    pub fn new(transform: F) -> Self {
        Self {
            transform,
            _phantom: std::marker::PhantomData,
        }
    }
}

#[async_trait::async_trait]
impl<T, U, F> TypedOperator<T> for TypedMap<T, U, F>
where
    T: MessageValue,
    U: MessageValue,
    F: Fn(T) -> U + Send + Sync,
{
    type Output = U;

    async fn process(&self, row: TypedRow<T>) -> Result<Vec<TypedRow<Self::Output>>> {
        let value = row.value.map(|v| (self.transform)(v));
        Ok(vec![TypedRow {
            key: row.key,
            value,
            timestamp: row.timestamp,
            headers: row.headers,
            partition: row.partition,
        }])
    }
}

// ─── MapWithMetadata ───────────────────────────────────────────

/// A strongly-typed map operator that has access to message metadata.
pub struct TypedMapWithMetadata<T, F>
where
    T: MessageValue,
    F: Fn(T, &Metadata) -> T + Send + Sync,
{
    transform: F,
    _phantom: std::marker::PhantomData<T>,
}

impl<T, F> TypedMapWithMetadata<T, F>
where
    T: MessageValue,
    F: Fn(T, &Metadata) -> T + Send + Sync,
{
    pub fn new(transform: F) -> Self {
        Self {
            transform,
            _phantom: std::marker::PhantomData,
        }
    }
}

#[async_trait::async_trait]
impl<T, F> TypedOperator<T> for TypedMapWithMetadata<T, F>
where
    T: MessageValue,
    F: Fn(T, &Metadata) -> T + Send + Sync,
{
    type Output = T;

    async fn process(&self, row: TypedRow<T>) -> Result<Vec<TypedRow<Self::Output>>> {
        let metadata = Metadata {
            topic: String::new(), // TODO: Pass from pipeline
            partition: row.partition.unwrap_or(0),
            offset: 0,
            timestamp: row.timestamp,
            key: row.key.clone(),
        };
        let value = row.value.map(|v| (self.transform)(v, &metadata));
        Ok(vec![TypedRow {
            key: row.key,
            value,
            timestamp: row.timestamp,
            headers: row.headers,
            partition: row.partition,
        }])
    }
}

// ─── FlatMap ───────────────────────────────────────────────────

/// A strongly-typed flat map operator that produces 0..N rows from one input.
pub struct TypedFlatMap<T, U, F>
where
    T: MessageValue,
    U: MessageValue,
    F: Fn(T) -> Vec<U> + Send + Sync,
{
    transform: F,
    _phantom: std::marker::PhantomData<(T, U)>,
}

impl<T, U, F> TypedFlatMap<T, U, F>
where
    T: MessageValue,
    U: MessageValue,
    F: Fn(T) -> Vec<U> + Send + Sync,
{
    pub fn new(transform: F) -> Self {
        Self {
            transform,
            _phantom: std::marker::PhantomData,
        }
    }
}

#[async_trait::async_trait]
impl<T, U, F> TypedOperator<T> for TypedFlatMap<T, U, F>
where
    T: MessageValue,
    U: MessageValue,
    F: Fn(T) -> Vec<U> + Send + Sync,
{
    type Output = U;

    async fn process(&self, row: TypedRow<T>) -> Result<Vec<TypedRow<Self::Output>>> {
        match row.value {
            Some(v) => {
                let values = (self.transform)(v);
                Ok(values
                    .into_iter()
                    .map(|val| TypedRow {
                        key: row.key.clone(),
                        value: Some(val),
                        timestamp: row.timestamp,
                        headers: row.headers.clone(),
                        partition: row.partition,
                    })
                    .collect())
            }
            None => Ok(vec![]),
        }
    }
}

// ─── TypedSink ─────────────────────────────────────────────────

/// A strongly-typed sink that consumes `TypedRow<T>`.
///
/// Unlike `Sink` which works with `serde_json::Value`, typed sinks
/// work with concrete types.
#[async_trait::async_trait]
pub trait TypedSink<T: MessageValue>: Send + Sync {
    /// Write a single typed row to the sink.
    async fn write(&self, row: TypedRow<T>) -> Result<()>;

    /// Flush any buffered writes.
    async fn flush(&self) -> Result<()>;
}

// ─── TypedPrintSink ────────────────────────────────────────────

/// A strongly-typed sink that prints rows to stdout (for debugging).
pub struct TypedPrintSink<T: MessageValue> {
    prefix: String,
    _phantom: std::marker::PhantomData<T>,
}

impl<T: MessageValue> TypedPrintSink<T> {
    pub fn new(prefix: impl Into<String>) -> Self {
        Self {
            prefix: prefix.into(),
            _phantom: std::marker::PhantomData,
        }
    }
}

#[async_trait::async_trait]
impl<T: MessageValue + std::fmt::Debug> TypedSink<T> for TypedPrintSink<T> {
    async fn write(&self, row: TypedRow<T>) -> Result<()> {
        match &row.value {
            Some(v) => println!("{}: {:?}", self.prefix, v),
            None => println!("{}: <null>", self.prefix),
        }
        Ok(())
    }

    async fn flush(&self) -> Result<()> {
        Ok(())
    }
}

// ─── TypedKafkaSink ────────────────────────────────────────────

/// A strongly-typed sink that writes to a Kafka topic.
pub struct TypedKafkaSink<T: MessageValue> {
    producer: Arc<quix_kafka::producer::Producer>,
    topic: String,
    _phantom: std::marker::PhantomData<T>,
}

impl<T: MessageValue> TypedKafkaSink<T> {
    pub fn new(producer: Arc<quix_kafka::producer::Producer>, topic: impl Into<String>) -> Self {
        Self {
            producer,
            topic: topic.into(),
            _phantom: std::marker::PhantomData,
        }
    }
}

#[async_trait::async_trait]
impl<T: MessageValue + serde::Serialize> TypedSink<T> for TypedKafkaSink<T> {
    async fn write(&self, row: TypedRow<T>) -> Result<()> {
        if let Some(value) = &row.value {
            let payload = value.to_bytes()?;
            self.producer
                .send(&self.topic, row.key.as_deref(), &payload, row.timestamp)
                .await?;
        }
        Ok(())
    }

    async fn flush(&self) -> Result<()> {
        self.producer.flush().await
    }
}

// ─── Tests ─────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
    struct TestEvent {
        id: u64,
        name: String,
    }

    #[tokio::test]
    async fn test_typed_filter() {
        let filter = TypedFilter::new(|e: &TestEvent| e.id > 5);

        let row = TypedRow::new(TestEvent {
            id: 10,
            name: "test".into(),
        });
        let result = filter.process(row).await.unwrap();
        assert_eq!(result.len(), 1);

        let row = TypedRow::new(TestEvent {
            id: 3,
            name: "test".into(),
        });
        let result = filter.process(row).await.unwrap();
        assert_eq!(result.len(), 0);
    }

    #[tokio::test]
    async fn test_typed_map() {
        #[derive(Debug, Clone, Serialize, Deserialize)]
        struct Output {
            id: u64,
            upper_name: String,
        }

        let map = TypedMap::new(|e: TestEvent| Output {
            id: e.id,
            upper_name: e.name.to_uppercase(),
        });

        let row = TypedRow::new(TestEvent {
            id: 1,
            name: "hello".into(),
        });
        let result = map.process(row).await.unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].value.as_ref().unwrap().upper_name, "HELLO");
    }

    #[tokio::test]
    async fn test_typed_flat_map() {
        let flat_map = TypedFlatMap::new(|e: TestEvent| {
            (0..e.id)
                .map(|i| TestEvent {
                    id: i,
                    name: format!("{}_{}", e.name, i),
                })
                .collect()
        });

        let row = TypedRow::new(TestEvent {
            id: 3,
            name: "test".into(),
        });
        let result = flat_map.process(row).await.unwrap();
        assert_eq!(result.len(), 3);
    }
}
