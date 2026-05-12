//! Window operators for streaming data.
//!
//! Provides time-based windows (tumbling, hopping) that aggregate
//! messages over fixed time intervals using RocksDB state storage.
//!
//! # Out of scope (dropped)
//! - Sliding windows — rarely used in practice
//! - Count-based windows — rarely used in practice
//! - `ClosingStrategy::Partition` — KEY strategy covers most use cases
//! - `collect()` windows — needs separate column family for values
//! - `before_update` / `after_update` triggers
//! - `on_late` callback

pub mod config;
pub mod time_based;

pub use config::{
    ClosingStrategy, HoppingWindowConfig, HoppingWindowMultiConfig,
    TumblingWindowConfig, TumblingWindowMultiConfig,
};
pub use time_based::{get_window_ranges, process_time_window};
