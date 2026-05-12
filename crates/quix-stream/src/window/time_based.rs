//! Time-based window processing (tumbling + hopping).
//!
//! Both tumbling and hopping windows use the same `get_window_ranges`
//! algorithm; tumbling is simply hopping with `step == duration`.

use quix_core::aggregations::{Aggregator, MultiAggConfig};
use quix_core::types::WindowResult;
use quix_state::windowed::WindowedPartitionTransaction;
use serde_json::Value;
use std::collections::HashMap;
use tracing::warn;

use super::config::ClosingStrategy;

/// Calculate the set of window `(start_ms, end_ms)` ranges that a message
/// with the given timestamp belongs to.
///
/// For tumbling windows, `step_ms` should equal `duration_ms` (one window).
/// For hopping windows, `step_ms < duration_ms` (multiple overlapping windows).
///
/// Returns windows in chronological order (earliest first).
pub fn get_window_ranges(
    timestamp_ms: i64,
    duration_ms: i64,
    step_ms: i64,
) -> Vec<(i64, i64)> {
    if timestamp_ms < 0 {
        return Vec::new();
    }

    let step = step_ms.max(1); // avoid infinite loop
    let mut current_start = timestamp_ms - (timestamp_ms % step);
    let mut ranges = Vec::new();

    while current_start > timestamp_ms - duration_ms && current_start >= 0 {
        let end = current_start + duration_ms;
        ranges.push((current_start, end));
        current_start -= step;
    }

    ranges.reverse(); // chronological order
    ranges
}

/// Process a single message through a time-based window.
///
/// Returns `(updated_windows, expired_windows)` where each is a list of
/// `WindowResult` suitable for emitting as rows.
pub fn process_time_window<A: Aggregator>(
    value: &Value,
    key: &[u8],
    timestamp_ms: i64,
    duration_ms: i64,
    grace_ms: i64,
    step_ms: i64,
    closing_strategy: ClosingStrategy,
    aggregator: &A,
    tx: &mut WindowedPartitionTransaction,
) -> (Vec<WindowResult>, Vec<WindowResult>) {
    let ranges = get_window_ranges(timestamp_ms, duration_ms, step_ms);
    if ranges.is_empty() {
        return (Vec::new(), Vec::new());
    }

    // Determine the watermark (max start time for expired windows)
    let latest_ts = match closing_strategy {
        ClosingStrategy::Key => {
            let ts = tx.get_latest_timestamp(key).unwrap_or(0);
            ts.max(timestamp_ms)
        }
    };
    let max_expired_end = latest_ts - grace_ms;
    let max_expired_start = max_expired_end - duration_ms;

    let mut updated: Vec<WindowResult> = Vec::new();
    let mut triggered: Vec<WindowResult> = Vec::new();

    // Process each window this message belongs to
    for (start, end) in ranges {
        // Check if this window is already expired (late data)
        if start <= max_expired_start {
            warn!(
                "Late message dropped: ts={}, window=[{}, {}), key={:?}",
                timestamp_ms,
                start,
                end,
                String::from_utf8_lossy(key)
            );
            continue;
        }

        // Read current aggregated state
        let current_bytes = tx.get_window(key, start, end).unwrap_or(None);
        let current_state: A::State = match current_bytes {
            Some(ref bytes) => {
                serde_json::from_slice(bytes).unwrap_or_else(|_| aggregator.initialize())
            }
            None => aggregator.initialize(),
        };

        // Aggregate
        let new_state = aggregator.aggregate(&current_state, value, timestamp_ms);
        let result_value = aggregator.result(&new_state);

        // Serialize and store
        let serialized = serde_json::to_vec(&new_state)
            .expect("Failed to serialize window state");
        tx.update_window(key, start, end, &serialized, timestamp_ms)
            .unwrap_or_else(|e| {
                warn!("Failed to update window [{}, {}): {}", start, end, e);
            });

        updated.push(WindowResult {
            start,
            end,
            value: result_value,
        });
    }

    // Expire old windows
    match tx.expire_windows(key, max_expired_start, true) {
        Ok(expired) => {
            for ((start, end), raw_bytes) in expired {
                let state: A::State =
                    serde_json::from_slice(&raw_bytes)
                        .unwrap_or_else(|_| aggregator.initialize());
                let result_value = aggregator.result(&state);
                triggered.push(WindowResult {
                    start,
                    end,
                    value: result_value,
                });
            }
        }
        Err(e) => {
            warn!("Window expiration error: {}", e);
        }
    }

    (updated, triggered)
}

/// Process a message through a time-based window with multiple aggregators.
///
/// The window state is a `HashMap<String, Vec<u8>>` mapping each aggregator's
/// output name to its serialized state.
///
/// Returns `(updated_windows, expired_windows)`.
pub fn process_time_window_multi(
    value: &Value,
    key: &[u8],
    timestamp_ms: i64,
    duration_ms: i64,
    grace_ms: i64,
    step_ms: i64,
    closing_strategy: ClosingStrategy,
    config: &MultiAggConfig,
    tx: &mut WindowedPartitionTransaction,
) -> (Vec<WindowResult>, Vec<WindowResult>) {
    let ranges = get_window_ranges(timestamp_ms, duration_ms, step_ms);
    if ranges.is_empty() {
        return (Vec::new(), Vec::new());
    }

    let latest_ts = match closing_strategy {
        ClosingStrategy::Key => {
            tx.get_latest_timestamp(key).unwrap_or(0).max(timestamp_ms)
        }
    };
    let max_expired_end = latest_ts - grace_ms;
    let max_expired_start = max_expired_end - duration_ms;

    let mut updated: Vec<WindowResult> = Vec::new();
    let mut triggered: Vec<WindowResult> = Vec::new();

    for (start, end) in ranges {
        if start <= max_expired_start {
            warn!(
                "Late message dropped: ts={}, window=[{}, {}), key={:?}",
                timestamp_ms, start, end, String::from_utf8_lossy(key)
            );
            continue;
        }

        // Read current multi-agg state
        let current_bytes = tx.get_window(key, start, end).unwrap_or(None);
        let current_states: HashMap<String, Vec<u8>> = match current_bytes {
            Some(ref bytes) => serde_json::from_slice(bytes).unwrap_or_else(|_| config.init_states()),
            None => config.init_states(),
        };

        // Process all aggregations
        let (new_states, results) = config.process(&current_states, value, timestamp_ms);

        // Serialize and store the combined state
        let serialized = serde_json::to_vec(&new_states).expect("serialize multi-agg state");
        tx.update_window(key, start, end, &serialized, timestamp_ms)
            .unwrap_or_else(|e| warn!("Failed to update window [{}, {}): {}", start, end, e));

        // Build the result with start/end + aggregation results
        let mut result_value = serde_json::Map::new();
        result_value.insert("start".to_string(), Value::Number(start.into()));
        result_value.insert("end".to_string(), Value::Number(end.into()));
        for (name, val) in &results {
            result_value.insert(name.clone(), val.clone());
        }

        updated.push(WindowResult {
            start,
            end,
            value: Value::Object(result_value),
        });
    }

    // Expire old windows
    match tx.expire_windows(key, max_expired_start, true) {
        Ok(expired) => {
            for ((start, end), raw_bytes) in expired {
                let states: HashMap<String, Vec<u8>> =
                    serde_json::from_slice(&raw_bytes).unwrap_or_else(|_| config.init_states());
                let results = config.results(&states);

                let mut result_value = serde_json::Map::new();
                result_value.insert("start".to_string(), Value::Number(start.into()));
                result_value.insert("end".to_string(), Value::Number(end.into()));
                for (name, val) in &results {
                    result_value.insert(name.clone(), val.clone());
                }

                triggered.push(WindowResult {
                    start,
                    end,
                    value: Value::Object(result_value),
                });
            }
        }
        Err(e) => warn!("Window expiration error: {}", e),
    }

    (updated, triggered)
}

#[cfg(test)]
mod tests {
    use super::*;
    use quix_core::aggregations::{CountAggregator, SumAggregator};
    use quix_state::partition::StorePartition;
    use quix_state::rocksdb::{RocksDBOptions, RocksDBStore};
    use serde_json::json;
    use std::sync::Arc;
    use tempfile::TempDir;

    fn setup_tx() -> (TempDir, WindowedPartitionTransaction<'static>) {
        // We'll just use the StorePartition approach
        unimplemented!("integration test only")
    }

    fn open_window_tx() -> (TempDir, Arc<RocksDBStore>, WindowedPartitionTransaction<'static>) {
        // Simplified: we can't actually create a static WindowedPartitionTransaction.
        // Tests should use a real StorePartition and PartitionTransaction.
        unimplemented!()
    }

    #[test]
    fn test_get_window_ranges_tumbling() {
        // duration=1000, step=1000 → exactly one window
        let ranges = get_window_ranges(1550, 1000, 1000);
        assert_eq!(ranges, vec![(1000, 2000)]);

        let ranges = get_window_ranges(500, 1000, 1000);
        assert_eq!(ranges, vec![(0, 1000)]);
    }

    #[test]
    fn test_get_window_ranges_hopping() {
        // duration=2000, step=1000 → two overlapping windows
        let ranges = get_window_ranges(1550, 2000, 1000);
        assert_eq!(ranges, vec![(0, 2000), (1000, 3000)]);

        // At boundary
        let ranges = get_window_ranges(1000, 2000, 1000);
        assert_eq!(ranges, vec![(0, 2000), (1000, 3000)]);
    }

    #[test]
    fn test_get_window_ranges_negative_ts() {
        let ranges = get_window_ranges(-100, 1000, 1000);
        assert!(ranges.is_empty());
    }

    #[test]
    fn test_get_window_ranges_exact_boundary() {
        let ranges = get_window_ranges(2000, 1000, 1000);
        assert_eq!(ranges, vec![(2000, 3000)]);
    }
}
