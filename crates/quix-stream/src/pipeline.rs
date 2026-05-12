//! Pipeline executor — runs operator chains on message streams.

use quix_core::error::Result;
use quix_core::types::Row;
use tracing::debug;

use crate::operator::{Operator, Sink};
use std::sync::Arc;

/// A fully assembled pipeline: source topic → operators → sink.
///
/// Owns the operator chain and sink, and can process rows.
pub struct Pipeline {
    /// Name of the source topic (for logging / debugging).
    pub source_topic: String,
    /// Ordered list of operators to apply to each row.
    operators: Vec<Operator>,
    /// Where to send processed rows.
    sink: Arc<dyn Sink>,
}

impl Pipeline {
    /// Create a new pipeline.
    pub fn new(
        source_topic: impl Into<String>,
        operators: Vec<Operator>,
        sink: Arc<dyn Sink>,
    ) -> Self {
        Self {
            source_topic: source_topic.into(),
            operators,
            sink,
        }
    }

    /// Process a single row through the operator chain and sink.
    ///
    /// The row flows through each operator in order. Each operator
    /// may produce 0, 1, or many output rows. All resulting rows
    /// are written to the sink.
    pub async fn process(&self, row: Row) -> Result<()> {
        let mut rows = vec![row];

        for op in &self.operators {
            let mut next_rows = Vec::new();
            for row in rows {
                let results = op.apply(row)?;
                next_rows.extend(results);
            }
            rows = next_rows;

            if rows.is_empty() {
                debug!("Row dropped by operator chain on topic {}", self.source_topic);
                return Ok(());
            }
        }

        for row in rows {
            self.sink.write(row).await?;
        }

        Ok(())
    }

    /// Flush the sink.
    pub async fn flush(&self) -> Result<()> {
        self.sink.flush().await
    }

    /// Number of operators in the chain.
    pub fn operator_count(&self) -> usize {
        self.operators.len()
    }
}
