//! Window aggregators for Tumbling, Hopping and other window types.
//!
//! # Two API levels
//!
//! **Single aggregation** (existing, kept for backward compatibility):
//! ```ignore
//! .tumbling_window(config, store_name, store)
//! ```
//!
//! **Multi aggregation** (new):
//! ```ignore
//! .tumbling_window_multi(config_with_aggregations, store_name, store)
//! ```
//!
//! # Filtered aggregations
//!
//! Any aggregator can be wrapped with a filter predicate:
//! ```ignore
//! .count_where("errors", |v| v["status"] == "error")
//! .max_where("max_error", "value", |v| v["status"] == "error")
//! ```

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;

// ─── Aggregator trait ──────────────────────────────────────────

/// Trait for window aggregation.
///
/// An aggregator reduces incoming values into an accumulated state.
/// When a window closes, `result()` produces the final output.
pub trait Aggregator: Send + Sync + Clone {
    type State: Serialize + for<'de> Deserialize<'de> + Send + Sync + Clone;

    fn initialize(&self) -> Self::State;
    fn aggregate(&self, state: &Self::State, value: &Value, timestamp_ms: i64) -> Self::State;
    fn result(&self, state: &Self::State) -> Value;
}

// ─── Type-erased aggregator ────────────────────────────────────

/// A type-erased aggregator that operates on raw bytes.
///
/// Used by `MultiAggConfig` to store heterogeneous aggregators
/// in a single collection.
pub trait DynAggregator: Send + Sync {
    /// Serialize the initial state to bytes.
    fn init_bytes(&self) -> Vec<u8>;

    /// Deserialize state, aggregate, re-serialize.
    fn aggregate_bytes(&self, state_bytes: &[u8], value: &Value, ts: i64) -> Vec<u8>;

    /// Deserialize state and produce final result.
    fn result_bytes(&self, state_bytes: &[u8]) -> Value;

    /// Clone as boxed trait object.
    fn clone_box(&self) -> Box<dyn DynAggregator>;
}

/// Wrapper: converts any `Aggregator` into a `DynAggregator`.
struct DynWrapper<A: Aggregator> {
    inner: A,
}

impl<A: Aggregator + 'static> DynAggregator for DynWrapper<A> {
    fn init_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(&self.inner.initialize()).expect("serialize init state")
    }

    fn aggregate_bytes(&self, state_bytes: &[u8], value: &Value, ts: i64) -> Vec<u8> {
        let state: A::State = serde_json::from_slice(state_bytes).unwrap_or_else(|_| self.inner.initialize());
        let new_state = self.inner.aggregate(&state, value, ts);
        serde_json::to_vec(&new_state).expect("serialize aggregated state")
    }

    fn result_bytes(&self, state_bytes: &[u8]) -> Value {
        let state: A::State = serde_json::from_slice(state_bytes).unwrap_or_else(|_| self.inner.initialize());
        self.inner.result(&state)
    }

    fn clone_box(&self) -> Box<dyn DynAggregator> {
        Box::new(DynWrapper { inner: self.inner.clone() })
    }
}

/// Create a type-erased aggregator from any `Aggregator`.
pub fn to_dyn<A: Aggregator + 'static>(agg: A) -> Box<dyn DynAggregator> {
    Box::new(DynWrapper { inner: agg })
}

// ─── Filter predicate ──────────────────────────────────────────

/// A predicate function for filtered aggregations.
pub type FilterFn = Arc<dyn Fn(&Value) -> bool + Send + Sync>;

/// Wraps any `DynAggregator` with a filter predicate.
///
/// Messages that don't match the predicate are skipped (state unchanged).
struct FilteredDyn {
    inner: Box<dyn DynAggregator>,
    predicate: FilterFn,
}

impl DynAggregator for FilteredDyn {
    fn init_bytes(&self) -> Vec<u8> {
        self.inner.init_bytes()
    }

    fn aggregate_bytes(&self, state_bytes: &[u8], value: &Value, ts: i64) -> Vec<u8> {
        if (self.predicate)(value) {
            self.inner.aggregate_bytes(state_bytes, value, ts)
        } else {
            state_bytes.to_vec() // unchanged
        }
    }

    fn result_bytes(&self, state_bytes: &[u8]) -> Value {
        self.inner.result_bytes(state_bytes)
    }

    fn clone_box(&self) -> Box<dyn DynAggregator> {
        Box::new(FilteredDyn {
            inner: self.inner.clone_box(),
            predicate: Arc::clone(&self.predicate),
        })
    }
}

// ─── Multi-aggregation config ──────────────────────────────────

/// A single named entry in a multi-aggregation window.
pub struct AggEntry {
    /// Output column name in the result JSON.
    pub name: String,
    /// The type-erased aggregator (may include a filter wrapper).
    pub aggregator: Box<dyn DynAggregator>,
}

impl Clone for AggEntry {
    fn clone(&self) -> Self {
        AggEntry {
            name: self.name.clone(),
            aggregator: self.aggregator.clone_box(),
        }
    }
}

/// Builder for constructing a multi-aggregation window config.
///
/// # Example
/// ```ignore
/// let aggs = WindowAggBuilder::new()
///     .count("total")
///     .count_where("errors", |v| v["status"] == "error")
///     .avg("avg_temp", "temperature")
///     .max_where("max_error_val", "value", |v| v["status"] == "error")
///     .latest("last_sensor", "sensor_id")
///     .build();
/// ```
pub struct WindowAggBuilder {
    entries: Vec<AggEntry>,
}

impl WindowAggBuilder {
    pub fn new() -> Self {
        Self { entries: Vec::new() }
    }

    // ─── Non-filtered aggregators ──────────────────────────────

    /// Count all messages.
    pub fn count(mut self, name: &str) -> Self {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: to_dyn(CountAggregator),
        });
        self
    }

    /// Sum a column (or the whole value if column is None).
    pub fn sum(mut self, name: &str, column: Option<&str>) -> Self {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: to_dyn(SumAggregator::new(column.map(|s| s.to_string()))),
        });
        self
    }

    /// Average of a column.
    pub fn avg(mut self, name: &str, column: &str) -> Self {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: to_dyn(AvgAggregator::new(Some(column.to_string()))),
        });
        self
    }

    /// Maximum of a column.
    pub fn max(mut self, name: &str, column: &str) -> Self {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: to_dyn(MaxAggregator::new(Some(column.to_string()))),
        });
        self
    }

    /// Minimum of a column.
    pub fn min(mut self, name: &str, column: &str) -> Self {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: to_dyn(MinAggregator::new(Some(column.to_string()))),
        });
        self
    }

    /// Earliest value by timestamp.
    pub fn earliest(mut self, name: &str, column: &str) -> Self {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: to_dyn(EarliestAggregator::new(Some(column.to_string()))),
        });
        self
    }

    /// Latest value by timestamp.
    pub fn latest(mut self, name: &str, column: &str) -> Self {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: to_dyn(LatestAggregator::new(Some(column.to_string()))),
        });
        self
    }

    /// First value by processing order.
    pub fn first(mut self, name: &str, column: &str) -> Self {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: to_dyn(FirstAggregator::new(Some(column.to_string()))),
        });
        self
    }

    /// Last value by processing order.
    pub fn last(mut self, name: &str, column: &str) -> Self {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: to_dyn(LastAggregator::new(Some(column.to_string()))),
        });
        self
    }

    // ─── Filtered aggregators ──────────────────────────────────

    /// Count messages matching a predicate.
    pub fn count_where<F>(mut self, name: &str, predicate: F) -> Self
    where
        F: Fn(&Value) -> bool + Send + Sync + 'static,
    {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: Box::new(FilteredDyn {
                inner: to_dyn(CountAggregator),
                predicate: Arc::new(predicate),
            }),
        });
        self
    }

    /// Sum a column for messages matching a predicate.
    pub fn sum_where<F>(mut self, name: &str, column: Option<&str>, predicate: F) -> Self
    where
        F: Fn(&Value) -> bool + Send + Sync + 'static,
    {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: Box::new(FilteredDyn {
                inner: to_dyn(SumAggregator::new(column.map(|s| s.to_string()))),
                predicate: Arc::new(predicate),
            }),
        });
        self
    }

    /// Average of a column for messages matching a predicate.
    pub fn avg_where<F>(mut self, name: &str, column: &str, predicate: F) -> Self
    where
        F: Fn(&Value) -> bool + Send + Sync + 'static,
    {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: Box::new(FilteredDyn {
                inner: to_dyn(AvgAggregator::new(Some(column.to_string()))),
                predicate: Arc::new(predicate),
            }),
        });
        self
    }

    /// Maximum of a column for messages matching a predicate.
    pub fn max_where<F>(mut self, name: &str, column: &str, predicate: F) -> Self
    where
        F: Fn(&Value) -> bool + Send + Sync + 'static,
    {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: Box::new(FilteredDyn {
                inner: to_dyn(MaxAggregator::new(Some(column.to_string()))),
                predicate: Arc::new(predicate),
            }),
        });
        self
    }

    /// Minimum of a column for messages matching a predicate.
    pub fn min_where<F>(mut self, name: &str, column: &str, predicate: F) -> Self
    where
        F: Fn(&Value) -> bool + Send + Sync + 'static,
    {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: Box::new(FilteredDyn {
                inner: to_dyn(MinAggregator::new(Some(column.to_string()))),
                predicate: Arc::new(predicate),
            }),
        });
        self
    }

    /// Earliest value by timestamp for messages matching a predicate.
    pub fn earliest_where<F>(mut self, name: &str, column: &str, predicate: F) -> Self
    where
        F: Fn(&Value) -> bool + Send + Sync + 'static,
    {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: Box::new(FilteredDyn {
                inner: to_dyn(EarliestAggregator::new(Some(column.to_string()))),
                predicate: Arc::new(predicate),
            }),
        });
        self
    }

    /// Latest value by timestamp for messages matching a predicate.
    pub fn latest_where<F>(mut self, name: &str, column: &str, predicate: F) -> Self
    where
        F: Fn(&Value) -> bool + Send + Sync + 'static,
    {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: Box::new(FilteredDyn {
                inner: to_dyn(LatestAggregator::new(Some(column.to_string()))),
                predicate: Arc::new(predicate),
            }),
        });
        self
    }

    /// First value by processing order for messages matching a predicate.
    pub fn first_where<F>(mut self, name: &str, column: &str, predicate: F) -> Self
    where
        F: Fn(&Value) -> bool + Send + Sync + 'static,
    {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: Box::new(FilteredDyn {
                inner: to_dyn(FirstAggregator::new(Some(column.to_string()))),
                predicate: Arc::new(predicate),
            }),
        });
        self
    }

    /// Last value by processing order for messages matching a predicate.
    pub fn last_where<F>(mut self, name: &str, column: &str, predicate: F) -> Self
    where
        F: Fn(&Value) -> bool + Send + Sync + 'static,
    {
        self.entries.push(AggEntry {
            name: name.to_string(),
            aggregator: Box::new(FilteredDyn {
                inner: to_dyn(LastAggregator::new(Some(column.to_string()))),
                predicate: Arc::new(predicate),
            }),
        });
        self
    }

    /// Build the config.
    pub fn build(self) -> MultiAggConfig {
        assert!(!self.entries.is_empty(), "At least one aggregation required");
        MultiAggConfig {
            entries: self.entries,
        }
    }
}

impl Default for WindowAggBuilder {
    fn default() -> Self {
        Self::new()
    }
}

/// Configuration for a window with multiple named aggregations.
///
/// Created via `WindowAggBuilder::new().count(...).avg(...).build()`.
#[derive(Clone)]
pub struct MultiAggConfig {
    pub entries: Vec<AggEntry>,
}

impl MultiAggConfig {
    /// Apply all aggregations and return a map of name → result value.
    pub fn process(
        &self,
        states: &HashMap<String, Vec<u8>>,
        value: &Value,
        timestamp_ms: i64,
    ) -> (HashMap<String, Vec<u8>>, HashMap<String, Value>) {
        let mut new_states = HashMap::new();
        let mut results = HashMap::new();

        for entry in &self.entries {
            let current = states
                .get(&entry.name)
                .cloned()
                .unwrap_or_else(|| entry.aggregator.init_bytes());
            let new_state = entry.aggregator.aggregate_bytes(&current, value, timestamp_ms);
            let result = entry.aggregator.result_bytes(&new_state);
            new_states.insert(entry.name.clone(), new_state);
            results.insert(entry.name.clone(), result);
        }

        (new_states, results)
    }

    /// Initialize all aggregator states.
    pub fn init_states(&self) -> HashMap<String, Vec<u8>> {
        self.entries
            .iter()
            .map(|e| (e.name.clone(), e.aggregator.init_bytes()))
            .collect()
    }

    /// Produce final results from stored states.
    pub fn results(&self, states: &HashMap<String, Vec<u8>>) -> HashMap<String, Value> {
        self.entries
            .iter()
            .map(|e| {
                let current = states
                    .get(&e.name)
                    .cloned()
                    .unwrap_or_else(|| e.aggregator.init_bytes());
                let result = e.aggregator.result_bytes(&current);
                (e.name.clone(), result)
            })
            .collect()
    }
}

// ─── Count ─────────────────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct CountAggregator;

impl Aggregator for CountAggregator {
    type State = i64;

    fn initialize(&self) -> Self::State { 0 }

    fn aggregate(&self, state: &Self::State, _value: &Value, _ts: i64) -> Self::State {
        state + 1
    }

    fn result(&self, state: &Self::State) -> Value {
        Value::Number((*state).into())
    }
}

// ─── Sum ───────────────────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct SumAggregator {
    pub column: Option<String>,
}

impl SumAggregator {
    pub fn new(column: Option<String>) -> Self { Self { column } }

    fn extract(&self, value: &Value) -> Option<f64> {
        match &self.column {
            Some(col) => value.get(col).and_then(|v| v.as_f64()),
            None => value.as_f64(),
        }
    }
}

impl Aggregator for SumAggregator {
    type State = f64;

    fn initialize(&self) -> Self::State { 0.0 }

    fn aggregate(&self, state: &Self::State, value: &Value, _ts: i64) -> Self::State {
        match self.extract(value) { Some(v) => state + v, None => *state }
    }

    fn result(&self, state: &Self::State) -> Value {
        serde_json::to_value(state).unwrap_or(Value::Null)
    }
}

// ─── Avg ───────────────────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct AvgAggregator {
    pub column: Option<String>,
}

impl AvgAggregator {
    pub fn new(column: Option<String>) -> Self { Self { column } }

    fn extract(&self, value: &Value) -> Option<f64> {
        match &self.column {
            Some(col) => value.get(col).and_then(|v| v.as_f64()),
            None => value.as_f64(),
        }
    }
}

impl Aggregator for AvgAggregator {
    type State = (f64, i64);

    fn initialize(&self) -> Self::State { (0.0, 0) }

    fn aggregate(&self, state: &Self::State, value: &Value, _ts: i64) -> Self::State {
        match self.extract(value) { Some(v) => (state.0 + v, state.1 + 1), None => *state }
    }

    fn result(&self, state: &Self::State) -> Value {
        if state.1 == 0 { Value::Null }
        else { serde_json::to_value(state.0 / state.1 as f64).unwrap_or(Value::Null) }
    }
}

// ─── Max ───────────────────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct MaxAggregator {
    pub column: Option<String>,
}

impl MaxAggregator {
    pub fn new(column: Option<String>) -> Self { Self { column } }

    fn extract(&self, value: &Value) -> Option<f64> {
        match &self.column {
            Some(col) => value.get(col).and_then(|v| v.as_f64()),
            None => value.as_f64(),
        }
    }
}

impl Aggregator for MaxAggregator {
    type State = Option<f64>;

    fn initialize(&self) -> Self::State { None }

    fn aggregate(&self, state: &Self::State, value: &Value, _ts: i64) -> Self::State {
        match (state, self.extract(value)) {
            (None, Some(v)) => Some(v),
            (Some(s), Some(v)) => Some(s.max(v)),
            _ => *state,
        }
    }

    fn result(&self, state: &Self::State) -> Value {
        match state { Some(v) => json!(v), None => Value::Null }
    }
}

// ─── Min ───────────────────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct MinAggregator {
    pub column: Option<String>,
}

impl MinAggregator {
    pub fn new(column: Option<String>) -> Self { Self { column } }

    fn extract(&self, value: &Value) -> Option<f64> {
        match &self.column {
            Some(col) => value.get(col).and_then(|v| v.as_f64()),
            None => value.as_f64(),
        }
    }
}

impl Aggregator for MinAggregator {
    type State = Option<f64>;

    fn initialize(&self) -> Self::State { None }

    fn aggregate(&self, state: &Self::State, value: &Value, _ts: i64) -> Self::State {
        match (state, self.extract(value)) {
            (None, Some(v)) => Some(v),
            (Some(s), Some(v)) => Some(s.min(v)),
            _ => *state,
        }
    }

    fn result(&self, state: &Self::State) -> Value {
        match state { Some(v) => json!(v), None => Value::Null }
    }
}

// ─── Earliest (by timestamp) ───────────────────────────────────

/// Tracks the value with the smallest timestamp within the window.
///
/// State: `Option<(Value, i64)>` — the current earliest (value, timestamp).
#[derive(Clone, Debug)]
pub struct EarliestAggregator {
    pub column: Option<String>,
}

impl EarliestAggregator {
    pub fn new(column: Option<String>) -> Self { Self { column } }

    fn extract(&self, value: &Value) -> Option<Value> {
        match &self.column {
            Some(col) => value.get(col).cloned(),
            None => Some(value.clone()),
        }
    }
}

impl Aggregator for EarliestAggregator {
    type State = Option<(Value, i64)>; // (value, timestamp)

    fn initialize(&self) -> Self::State { None }

    fn aggregate(&self, state: &Self::State, value: &Value, ts: i64) -> Self::State {
        let new_val = match self.extract(value) {
            Some(v) => v,
            None => return state.clone(),
        };
        match state {
            None => Some((new_val, ts)),
            Some((_, old_ts)) if ts < *old_ts => Some((new_val, ts)),
            _ => state.clone(),
        }
    }

    fn result(&self, state: &Self::State) -> Value {
        match state {
            Some((v, _)) => v.clone(),
            None => Value::Null,
        }
    }
}

// ─── Latest (by timestamp) ─────────────────────────────────────

/// Tracks the value with the largest timestamp within the window.
#[derive(Clone, Debug)]
pub struct LatestAggregator {
    pub column: Option<String>,
}

impl LatestAggregator {
    pub fn new(column: Option<String>) -> Self { Self { column } }

    fn extract(&self, value: &Value) -> Option<Value> {
        match &self.column {
            Some(col) => value.get(col).cloned(),
            None => Some(value.clone()),
        }
    }
}

impl Aggregator for LatestAggregator {
    type State = Option<(Value, i64)>;

    fn initialize(&self) -> Self::State { None }

    fn aggregate(&self, state: &Self::State, value: &Value, ts: i64) -> Self::State {
        let new_val = match self.extract(value) {
            Some(v) => v,
            None => return state.clone(),
        };
        match state {
            None => Some((new_val, ts)),
            Some((_, old_ts)) if ts >= *old_ts => Some((new_val, ts)),
            _ => state.clone(),
        }
    }

    fn result(&self, state: &Self::State) -> Value {
        match state {
            Some((v, _)) => v.clone(),
            None => Value::Null,
        }
    }
}

// ─── First (by processing order) ───────────────────────────────

/// Tracks the first value seen in the window (by processing order).
#[derive(Clone, Debug)]
pub struct FirstAggregator {
    pub column: Option<String>,
}

impl FirstAggregator {
    pub fn new(column: Option<String>) -> Self { Self { column } }

    fn extract(&self, value: &Value) -> Option<Value> {
        match &self.column {
            Some(col) => value.get(col).cloned(),
            None => Some(value.clone()),
        }
    }
}

impl Aggregator for FirstAggregator {
    type State = Option<Value>;

    fn initialize(&self) -> Self::State { None }

    fn aggregate(&self, state: &Self::State, value: &Value, _ts: i64) -> Self::State {
        match state {
            Some(_) => state.clone(),
            None => self.extract(value),
        }
    }

    fn result(&self, state: &Self::State) -> Value {
        state.clone().unwrap_or(Value::Null)
    }
}

// ─── Last (by processing order) ────────────────────────────────

/// Tracks the last value seen in the window (by processing order).
#[derive(Clone, Debug)]
pub struct LastAggregator {
    pub column: Option<String>,
}

impl LastAggregator {
    pub fn new(column: Option<String>) -> Self { Self { column } }

    fn extract(&self, value: &Value) -> Option<Value> {
        match &self.column {
            Some(col) => value.get(col).cloned(),
            None => Some(value.clone()),
        }
    }
}

impl Aggregator for LastAggregator {
    type State = Option<Value>;

    fn initialize(&self) -> Self::State { None }

    fn aggregate(&self, state: &Self::State, value: &Value, _ts: i64) -> Self::State {
        self.extract(value).or_else(|| state.clone())
    }

    fn result(&self, state: &Self::State) -> Value {
        state.clone().unwrap_or(Value::Null)
    }
}

// ─── Reduce (custom) ───────────────────────────────────────────

#[derive(Clone)]
pub struct ReduceAggregator<S> {
    initializer: fn(&Value) -> S,
    reducer: fn(&S, &Value) -> S,
    to_json: fn(&S) -> Value,
}

impl<S: Serialize + for<'de> Deserialize<'de> + Send + Sync + Clone + 'static> ReduceAggregator<S> {
    pub fn new(
        initializer: fn(&Value) -> S,
        reducer: fn(&S, &Value) -> S,
        to_json: fn(&S) -> Value,
    ) -> Self {
        Self { initializer, reducer, to_json }
    }
}

impl<S: Serialize + for<'de> Deserialize<'de> + Send + Sync + Clone + 'static> Aggregator
    for ReduceAggregator<S>
{
    type State = Option<S>;

    fn initialize(&self) -> Self::State { None }

    fn aggregate(&self, state: &Self::State, value: &Value, _ts: i64) -> Self::State {
        match state {
            None => Some((self.initializer)(value)),
            Some(s) => Some((self.reducer)(s, value)),
        }
    }

    fn result(&self, state: &Self::State) -> Value {
        match state { Some(s) => (self.to_json)(s), None => Value::Null }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_count() {
        let agg = CountAggregator;
        let s = agg.initialize();
        let s = agg.aggregate(&s, &json!(42), 0);
        let s = agg.aggregate(&s, &json!("x"), 0);
        assert_eq!(s, 2);
        assert_eq!(agg.result(&s), json!(2));
    }

    #[test]
    fn test_sum() {
        let agg = SumAggregator::new(None);
        let s = agg.initialize();
        let s = agg.aggregate(&s, &json!(10.0), 0);
        let s = agg.aggregate(&s, &json!(25.5), 0);
        assert!((s - 35.5).abs() < 0.01);
        assert!((agg.result(&s).as_f64().unwrap() - 35.5).abs() < 0.01);
    }

    #[test]
    fn test_sum_column() {
        let agg = SumAggregator::new(Some("price".into()));
        let s = agg.initialize();
        let s = agg.aggregate(&s, &json!({"price": 5.0}), 0);
        let s = agg.aggregate(&s, &json!({"price": 3.0}), 0);
        assert!((s - 8.0).abs() < 0.01);
    }

    #[test]
    fn test_avg() {
        let agg = AvgAggregator::new(None);
        let s = agg.initialize();
        let s = agg.aggregate(&s, &json!(10.0), 0);
        let s = agg.aggregate(&s, &json!(20.0), 0);
        assert!((agg.result(&s).as_f64().unwrap() - 15.0).abs() < 0.01);
    }

    #[test]
    fn test_avg_empty() {
        let agg = AvgAggregator::new(None);
        assert!(agg.result(&agg.initialize()).is_null());
    }

    #[test]
    fn test_max() {
        let agg = MaxAggregator::new(None);
        let s = agg.initialize();
        let s = agg.aggregate(&s, &json!(10.0), 0);
        let s = agg.aggregate(&s, &json!(5.0), 0);
        let s = agg.aggregate(&s, &json!(15.0), 0);
        assert!((agg.result(&s).as_f64().unwrap() - 15.0).abs() < 0.01);
    }

    #[test]
    fn test_min() {
        let agg = MinAggregator::new(None);
        let s = agg.initialize();
        let s = agg.aggregate(&s, &json!(10.0), 0);
        let s = agg.aggregate(&s, &json!(5.0), 0);
        let s = agg.aggregate(&s, &json!(15.0), 0);
        assert!((agg.result(&s).as_f64().unwrap() - 5.0).abs() < 0.01);
    }

    #[test]
    fn test_earliest() {
        let agg = EarliestAggregator::new(Some("v".into()));
        let s = agg.initialize();
        let s = agg.aggregate(&s, &json!({"v": "b"}), 200);
        let s = agg.aggregate(&s, &json!({"v": "a"}), 100);
        let s = agg.aggregate(&s, &json!({"v": "c"}), 300);
        assert_eq!(agg.result(&s), json!("a")); // earliest timestamp
    }

    #[test]
    fn test_latest() {
        let agg = LatestAggregator::new(Some("v".into()));
        let s = agg.initialize();
        let s = agg.aggregate(&s, &json!({"v": "b"}), 200);
        let s = agg.aggregate(&s, &json!({"v": "a"}), 100);
        let s = agg.aggregate(&s, &json!({"v": "c"}), 300);
        assert_eq!(agg.result(&s), json!("c")); // latest timestamp
    }

    #[test]
    fn test_first() {
        let agg = FirstAggregator::new(Some("v".into()));
        let s = agg.initialize();
        let s = agg.aggregate(&s, &json!({"v": 1}), 100);
        let s = agg.aggregate(&s, &json!({"v": 2}), 200);
        let s = agg.aggregate(&s, &json!({"v": 3}), 300);
        assert_eq!(agg.result(&s), json!(1)); // first seen
    }

    #[test]
    fn test_last() {
        let agg = LastAggregator::new(Some("v".into()));
        let s = agg.initialize();
        let s = agg.aggregate(&s, &json!({"v": 1}), 100);
        let s = agg.aggregate(&s, &json!({"v": 2}), 200);
        let s = agg.aggregate(&s, &json!({"v": 3}), 300);
        assert_eq!(agg.result(&s), json!(3)); // last seen
    }

    #[test]
    fn test_dyn_wrapper_roundtrip() {
        let agg = to_dyn(SumAggregator::new(None));
        let s = agg.init_bytes();
        let s = agg.aggregate_bytes(&s, &json!(5.0), 0);
        let s = agg.aggregate_bytes(&s, &json!(3.0), 0);
        assert!((agg.result_bytes(&s).as_f64().unwrap() - 8.0).abs() < 0.01);
    }

    #[test]
    fn test_filtered_aggregator_pass() {
        let agg = to_dyn(CountAggregator);
        let filtered = FilteredDyn {
            inner: agg,
            predicate: Arc::new(|v| v["status"] == "error"),
        };
        let s = filtered.init_bytes();
        let s = filtered.aggregate_bytes(&s, &json!({"status": "error"}), 0);
        let s = filtered.aggregate_bytes(&s, &json!({"status": "error"}), 0);
        assert_eq!(filtered.result_bytes(&s), json!(2));
    }

    #[test]
    fn test_filtered_aggregator_skip() {
        let agg = to_dyn(CountAggregator);
        let filtered = FilteredDyn {
            inner: agg,
            predicate: Arc::new(|v| v["status"] == "error"),
        };
        let s = filtered.init_bytes();
        let s = filtered.aggregate_bytes(&s, &json!({"status": "ok"}), 0);
        let s = filtered.aggregate_bytes(&s, &json!({"status": "ok"}), 0);
        assert_eq!(filtered.result_bytes(&s), json!(0)); // skipped both
    }

    #[test]
    fn test_multi_agg_builder() {
        let config = WindowAggBuilder::new()
            .count("total")
            .count_where("errors", |v| v["status"] == "error")
            .avg("avg_val", "value")
            .build();

        let states = config.init_states();
        let (s1, _) = config.process(&states, &json!({"status": "error", "value": 10.0}), 100);
        let (s2, _) = config.process(&s1, &json!({"status": "ok", "value": 20.0}), 200);
        let results = config.results(&s2);

        assert_eq!(results["total"], json!(2));
        assert_eq!(results["errors"], json!(1)); // only the error msg counted
        assert!((results["avg_val"].as_f64().unwrap() - 15.0).abs() < 0.01);
    }

    #[test]
    fn test_multi_agg_earliest_latest() {
        let config = WindowAggBuilder::new()
            .earliest("first_sensor", "id")
            .latest("last_sensor", "id")
            .build();

        let states = config.init_states();
        let (s1, _) = config.process(&states, &json!({"id": "s2"}), 200);
        let (s2, _) = config.process(&s1, &json!({"id": "s1"}), 100);
        let (s3, _) = config.process(&s2, &json!({"id": "s3"}), 300);
        let results = config.results(&s3);

        assert_eq!(results["first_sensor"], json!("s1")); // earliest ts=100
        assert_eq!(results["last_sensor"], json!("s3"));  // latest ts=300
    }
}
