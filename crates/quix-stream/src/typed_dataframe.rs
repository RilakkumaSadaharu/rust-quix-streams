//! Strongly-typed Streaming DataFrame API.
//!
//! `TypedDataFrame<T>` provides a builder interface for constructing
//! streaming pipelines with compile-time type safety, as an alternative
//! to the dynamic `StreamingDataFrame` which uses `serde_json::Value`.
//!
//! # Example
//!
//! ```rust,no_run
//! use serde::{Serialize, Deserialize};
//! use quix_stream::typed_dataframe::TypedDataFrame;
//!
//! #[derive(Debug, Clone, Serialize, Deserialize)]
//! struct SensorReading {
//!     sensor_id: String,
//!     temperature: f64,
//!     timestamp: i64,
//! }
//!
//! // Build a strongly-typed pipeline
//! let pipeline = TypedDataFrame::<SensorReading>::new("sensor-readings")
//!     .filter(|r| r.temperature > 100.0)
//!     .map_same(|r| SensorReading {
//!         sensor_id: r.sensor_id,
//!         temperature: r.temperature * 1.8 + 32.0, // Convert to Fahrenheit
//!         timestamp: r.timestamp,
//!     })
//!     .to_topic("alerts");
//! ```

use crate::typed::{TypedFilter, TypedFlatMap, TypedMap, TypedMapWithMetadata, TypedOperator, TypedSink};
use quix_core::error::Result;
use quix_core::types::{MessageValue, TypedRow};
use std::sync::Arc;

/// A strongly-typed streaming DataFrame.
///
/// Provides a builder interface for constructing pipelines with
/// compile-time type safety. Uses concrete types `T` instead of
/// `serde_json::Value`.
///
/// Note: When you need to change the output type (e.g., `T` → `U`),
/// use `to_topic()` or `to_sink()` to finalize the pipeline, then
/// create a new `TypedDataFrame<U>` that consumes from that topic.
pub struct TypedDataFrame<T: MessageValue> {
    /// Source topic name.
    topic: String,
    /// Chain of operators to apply.
    operators: Vec<Arc<dyn TypedOperator<T, Output = T>>>,
    /// Sink to write results to.
    sink: Option<Arc<dyn TypedSink<T>>>,
}

impl<T: MessageValue + std::fmt::Debug> TypedDataFrame<T> {
    /// Create a new typed DataFrame for the given topic.
    pub fn new(topic: impl Into<String>) -> Self {
        Self {
            topic: topic.into(),
            operators: Vec::new(),
            sink: None,
        }
    }

    /// Add a filter operator.
    ///
    /// Keeps only rows where `predicate` returns `true`.
    pub fn filter<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        self.operators.push(Arc::new(TypedFilter::new(predicate)));
        self
    }

    /// Add a map operator that preserves the type.
    ///
    /// Transforms each row using the provided function.
    /// Use this when the transformation doesn't change the output type.
    pub fn map_same<F>(mut self, transform: F) -> Self
    where
        F: Fn(T) -> T + Send + Sync + 'static,
    {
        self.operators.push(Arc::new(TypedMap::new(transform)));
        self
    }

    /// Add a map operator with access to message metadata.
    ///
    /// The transform function receives both the value and metadata
    /// (topic, partition, offset, etc.).
    pub fn map_with_metadata<F>(mut self, transform: F) -> Self
    where
        F: Fn(T, &quix_core::types::Metadata) -> T + Send + Sync + 'static,
    {
        self.operators
            .push(Arc::new(TypedMapWithMetadata::new(transform)));
        self
    }

    /// Add a flat_map operator that preserves the type.
    ///
    /// Transforms each row into 0..N output rows of the same type.
    pub fn flat_map_same<F>(mut self, transform: F) -> Self
    where
        F: Fn(T) -> Vec<T> + Send + Sync + 'static,
    {
        self.operators.push(Arc::new(TypedFlatMap::new(transform)));
        self
    }

    /// Set the output topic for this DataFrame.
    ///
    /// Returns a `TypedPipeline` that can be executed.
    pub fn to_topic(self, topic: impl Into<String>) -> TypedPipeline<T> {
        TypedPipeline {
            source_topic: self.topic,
            operators: self.operators,
            sink: None,
            sink_topic: Some(topic.into()),
        }
    }

    /// Set a custom sink for this DataFrame.
    ///
    /// Returns a `TypedPipeline` that can be executed.
    pub fn to_sink<S: TypedSink<T> + 'static>(self, sink: S) -> TypedPipeline<T> {
        TypedPipeline {
            source_topic: self.topic,
            operators: self.operators,
            sink: Some(Arc::new(sink)),
            sink_topic: None,
        }
    }

    /// Print results to stdout (for debugging).
    pub fn print(self) -> TypedPipeline<T> {
        TypedPipeline {
            source_topic: self.topic,
            operators: self.operators,
            sink: Some(Arc::new(crate::typed::TypedPrintSink::new(
                "[typed-print]",
            ))),
            sink_topic: None,
        }
    }
}

/// A compiled typed pipeline ready for execution.
pub struct TypedPipeline<T: MessageValue> {
    /// Source topic to consume from.
    pub source_topic: String,
    /// Operators to apply in sequence.
    pub operators: Vec<Arc<dyn TypedOperator<T, Output = T>>>,
    /// Optional custom sink.
    pub sink: Option<Arc<dyn TypedSink<T>>>,
    /// Optional Kafka sink topic.
    pub sink_topic: Option<String>,
}

impl<T: MessageValue> TypedPipeline<T> {
    /// Process a single row through the pipeline.
    ///
    /// This is a simplified version for testing. In production,
    /// the pipeline would be integrated with the Kafka consumer/producer.
    pub async fn process_row(&self, row: TypedRow<T>) -> Result<Vec<TypedRow<T>>> {
        let mut rows = vec![row];

        for op in &self.operators {
            let mut next_rows = Vec::new();
            for r in rows {
                next_rows.extend(op.process(r).await?);
            }
            rows = next_rows;
            if rows.is_empty() {
                return Ok(vec![]);
            }
        }

        Ok(rows)
    }

    /// Get the number of operators in the pipeline.
    pub fn operator_count(&self) -> usize {
        self.operators.len()
    }
}

// ─── Type Conversion Helper ────────────────────────────────────

/// Helper trait for converting between types in a pipeline.
///
/// Use this when you need to change the output type.
pub trait TypedPipelineExt<T: MessageValue> {
    /// Convert the pipeline output to a different type.
    ///
    /// This is useful when you want to transform from one type to another
    /// and continue processing with a new `TypedDataFrame`.
    fn into_typed<U: MessageValue>(self) -> TypedDataFrame<U>;
}

// ─── Tests ─────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
    struct Input {
        id: u64,
        value: f64,
    }

    #[tokio::test]
    async fn test_typed_pipeline_filter() {
        let pipeline = TypedDataFrame::<Input>::new("test")
            .filter(|r| r.value > 10.0)
            .to_topic("output");

        let row = TypedRow::new(Input {
            id: 1,
            value: 15.0,
        });
        let result = pipeline.process_row(row).await.unwrap();
        assert_eq!(result.len(), 1);

        let row = TypedRow::new(Input {
            id: 2,
            value: 5.0,
        });
        let result = pipeline.process_row(row).await.unwrap();
        assert_eq!(result.len(), 0);
    }

    #[tokio::test]
    async fn test_typed_pipeline_map_same() {
        let pipeline = TypedDataFrame::<Input>::new("test")
            .map_same(|r| Input {
                id: r.id,
                value: r.value * 2.0,
            })
            .to_topic("output");

        let row = TypedRow::new(Input {
            id: 1,
            value: 10.0,
        });
        let result = pipeline.process_row(row).await.unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].value.as_ref().unwrap().value, 20.0);
    }

    #[tokio::test]
    async fn test_typed_pipeline_chained() {
        let pipeline = TypedDataFrame::<Input>::new("test")
            .filter(|r| r.value > 0.0)
            .map_same(|r| Input {
                id: r.id,
                value: r.value * 2.0,
            })
            .filter(|r| r.value > 20.0)
            .to_topic("output");

        let row = TypedRow::new(Input {
            id: 1,
            value: 15.0,
        });
        let result = pipeline.process_row(row).await.unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].value.as_ref().unwrap().value, 30.0);

        let row = TypedRow::new(Input {
            id: 2,
            value: 5.0,
        });
        let result = pipeline.process_row(row).await.unwrap();
        assert_eq!(result.len(), 0);
    }
}
