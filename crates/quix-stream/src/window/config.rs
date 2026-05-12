//! Window configuration types.
//!
//! These types define the parameters for tumbling, hopping, and other
//! window types.

use quix_core::aggregations::{Aggregator, MultiAggConfig};
use std::fmt;
use std::time::Duration;

/// Closing strategy: how window watermarks advance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClosingStrategy {
    /// Each message key maintains its own watermark.
    /// A window for key K expires when a message with key K arrives
    /// with timestamp > window_end + grace.
    Key,
    // Partition-level watermark (TODO: not implemented yet)
    // Partition,
}

impl Default for ClosingStrategy {
    fn default() -> Self {
        Self::Key
    }
}

/// Configuration for a tumbling time-based window.
///
/// A tumbling window has `step == duration` — each message belongs to
/// exactly one window. Windows do not overlap.
#[derive(Clone)]
pub struct TumblingWindowConfig<A: Aggregator> {
    /// Window duration in milliseconds.
    pub duration_ms: i64,
    /// Grace period in milliseconds (messages arriving this late are discarded).
    pub grace_ms: i64,
    /// Closing strategy (default: Key).
    pub closing_strategy: ClosingStrategy,
    /// The aggregator to apply within each window.
    pub aggregator: A,
}

impl<A: Aggregator> TumblingWindowConfig<A> {
    /// Create a new tumbling window config with the given duration.
    pub fn new(duration: Duration, aggregator: A) -> Self {
        Self {
            duration_ms: duration.as_millis() as i64,
            grace_ms: 0,
            closing_strategy: ClosingStrategy::Key,
            aggregator,
        }
    }

    /// Set the grace period.
    pub fn with_grace(mut self, grace: Duration) -> Self {
        self.grace_ms = grace.as_millis() as i64;
        self
    }
}

impl<A: Aggregator> fmt::Debug for TumblingWindowConfig<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TumblingWindowConfig")
            .field("duration_ms", &self.duration_ms)
            .field("grace_ms", &self.grace_ms)
            .finish()
    }
}

/// Configuration for a hopping time-based window.
///
/// A hopping window has `step < duration` — windows overlap, and a
/// single message may belong to multiple windows.
#[derive(Clone)]
pub struct HoppingWindowConfig<A: Aggregator> {
    /// Window duration in milliseconds.
    pub duration_ms: i64,
    /// Hop step in milliseconds.
    pub step_ms: i64,
    /// Grace period in milliseconds.
    pub grace_ms: i64,
    /// Closing strategy (default: Key).
    pub closing_strategy: ClosingStrategy,
    /// The aggregator to apply within each window.
    pub aggregator: A,
}

impl<A: Aggregator> HoppingWindowConfig<A> {
    /// Create a new hopping window config.
    pub fn new(duration: Duration, step: Duration, aggregator: A) -> Self {
        Self {
            duration_ms: duration.as_millis() as i64,
            step_ms: step.as_millis() as i64,
            grace_ms: 0,
            closing_strategy: ClosingStrategy::Key,
            aggregator,
        }
    }

    /// Set the grace period.
    pub fn with_grace(mut self, grace: Duration) -> Self {
        self.grace_ms = grace.as_millis() as i64;
        self
    }
}

impl<A: Aggregator> fmt::Debug for HoppingWindowConfig<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HoppingWindowConfig")
            .field("duration_ms", &self.duration_ms)
            .field("step_ms", &self.step_ms)
            .field("grace_ms", &self.grace_ms)
            .finish()
    }
}

// ─── Multi-aggregation configs (type-erased) ──────────────────

/// Configuration for a tumbling window with multiple named aggregations.
#[derive(Clone)]
pub struct TumblingWindowMultiConfig {
    pub duration_ms: i64,
    pub grace_ms: i64,
    pub closing_strategy: ClosingStrategy,
    pub aggregations: MultiAggConfig,
}

impl TumblingWindowMultiConfig {
    pub fn new(duration: Duration, aggregations: MultiAggConfig) -> Self {
        Self {
            duration_ms: duration.as_millis() as i64,
            grace_ms: 0,
            closing_strategy: ClosingStrategy::Key,
            aggregations,
        }
    }

    pub fn with_grace(mut self, grace: Duration) -> Self {
        self.grace_ms = grace.as_millis() as i64;
        self
    }
}

impl fmt::Debug for TumblingWindowMultiConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TumblingWindowMultiConfig")
            .field("duration_ms", &self.duration_ms)
            .field("grace_ms", &self.grace_ms)
            .field("aggregations", &self.aggregations.entries.len())
            .finish()
    }
}

/// Configuration for a hopping window with multiple named aggregations.
#[derive(Clone)]
pub struct HoppingWindowMultiConfig {
    pub duration_ms: i64,
    pub step_ms: i64,
    pub grace_ms: i64,
    pub closing_strategy: ClosingStrategy,
    pub aggregations: MultiAggConfig,
}

impl HoppingWindowMultiConfig {
    pub fn new(duration: Duration, step: Duration, aggregations: MultiAggConfig) -> Self {
        Self {
            duration_ms: duration.as_millis() as i64,
            step_ms: step.as_millis() as i64,
            grace_ms: 0,
            closing_strategy: ClosingStrategy::Key,
            aggregations,
        }
    }

    pub fn with_grace(mut self, grace: Duration) -> Self {
        self.grace_ms = grace.as_millis() as i64;
        self
    }
}

impl fmt::Debug for HoppingWindowMultiConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HoppingWindowMultiConfig")
            .field("duration_ms", &self.duration_ms)
            .field("step_ms", &self.step_ms)
            .field("grace_ms", &self.grace_ms)
            .field("aggregations", &self.aggregations.entries.len())
            .finish()
    }
}
