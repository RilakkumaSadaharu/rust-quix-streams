//! `StreamingDataFrame` — fluent builder API for constructing streaming pipelines.
//!
//! A `StreamingDataFrame` is created by `Application::dataframe()` and
//! represents a stream of data from a Kafka topic. Operators (filter, map,
//! etc.) are chained, and the pipeline is finalized with a sink (`to_topic`,
//! `print`).

use quix_core::error::Result;
use quix_core::serde;
use quix_core::types::{Row, Topic};
use quix_state::transaction::PartitionTransaction;
use std::sync::Arc;
use std::collections::HashMap;

use crate::operator::{Operator, PrintSink};
use crate::pipeline::Pipeline;
use crate::sink::KafkaSink;
use crate::state_store::StateStoreRef;
use crate::lookup::LookupField;
use quix_kafka::producer::Producer;

/// A builder for a streaming data pipeline.
///
/// Created by `Application::dataframe()`. Operators are added via chained
/// method calls. The pipeline is finalized by calling a sink method
/// (`to_topic` or `print`), which returns a `Pipeline` ready for execution.
pub struct StreamingDataFrame {
    /// The source topic this pipeline reads from.
    pub(crate) source_topic: Topic,
    /// Accumulated operators in order of application.
    pub(crate) operators: Vec<Operator>,
}

impl StreamingDataFrame {
    /// Create a new dataframe from a source topic.
    pub(crate) fn new(source_topic: Topic) -> Self {
        Self {
            source_topic,
            operators: Vec::new(),
        }
    }

    /// Filter rows: keep only those where `predicate(value)` returns `true`.
    ///
    /// Rows with a `None` value are automatically dropped.
    ///
    /// # Example
    /// ```ignore
    /// .filter(|v| v["temp"].as_f64().unwrap_or(0.0) > 100.0)
    /// ```
    pub fn filter<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&serde_json::Value) -> bool + Send + Sync + 'static,
    {
        self.operators.push(Operator::filter(predicate));
        self
    }

    /// Transform each row's value.
    ///
    /// # Example
    /// ```ignore
    /// .map(|v| json!({"alert": format!("High: {}", v["temp"])}))
    /// ```
    pub fn map<F>(mut self, f: F) -> Self
    where
        F: Fn(serde_json::Value) -> serde_json::Value + Send + Sync + 'static,
    {
        self.operators.push(Operator::map(f));
        self
    }

    /// Transform each row using both value and row metadata (key, timestamp, headers).
    ///
    /// # Example
    /// ```ignore
    /// .map_with_metadata(|v, row| json!({"data": v, "topic": row.key}))
    /// ```
    pub fn map_with_metadata<F>(mut self, f: F) -> Self
    where
        F: Fn(serde_json::Value, &Row) -> serde_json::Value + Send + Sync + 'static,
    {
        self.operators.push(Operator::map_with_metadata(f));
        self
    }

    /// Expand each row into zero or more rows.
    ///
    /// # Example
    /// ```ignore
    /// .flat_map(|v| {
    ///     v["readings"].as_array().unwrap().iter().cloned().collect()
    /// })
    /// ```
    pub fn flat_map<F>(mut self, f: F) -> Self
    where
        F: Fn(serde_json::Value) -> Vec<serde_json::Value> + Send + Sync + 'static,
    {
        self.operators.push(Operator::flat_map(f));
        self
    }

    /// Stateful map: transform each row with access to persistent key-value state.
    ///
    /// The user function receives the row value and a `&mut PartitionTransaction`
    /// scoped to the current Kafka partition. State changes are committed to RocksDB
    /// after each invocation. If changelog is enabled, changes are also written
    /// to a Kafka changelog topic (fire-and-forget).
    ///
    /// # Arguments
    /// * `state_ref` - A handle to the state store, obtained from
    ///   `Application::state_store()` or `StateStoreManager::get_or_create_stateful()`.
    /// * `f` - The transformation function.
    ///
    /// # Example
    /// ```ignore
    /// let store = app.state_store("counts")?;
    /// app.dataframe(&input)
    ///     .map_stateful(store, |value, tx| {
    ///         let key = format!("cnt/{}", value["id"].as_str().unwrap());
    ///         let count = tx.get(key.as_bytes())
    ///             .ok().flatten()
    ///             .and_then(|v| String::from_utf8(v).ok())
    ///             .and_then(|s| s.parse::<u64>().ok())
    ///             .unwrap_or(0) + 1;
    ///         tx.set(key.into_bytes(), count.to_string().into_bytes());
    ///         json!({"id": value["id"], "count": count})
    ///     })
    ///     .print()?;
    /// ```
    pub fn map_stateful<F>(mut self, state_ref: StateStoreRef, f: F) -> Self
    where
        F: Fn(serde_json::Value, &mut PartitionTransaction) -> serde_json::Value
            + Send
            + Sync
            + 'static,
    {
        self.operators
            .push(Operator::map_stateful(state_ref, f));
        self
    }

    /// Apply a tumbling time-based window aggregation.
    ///
    /// Messages are grouped into fixed-size, non-overlapping windows.
    /// Each message belongs to exactly one window.
    ///
    /// # Example
    /// ```ignore
    /// app.dataframe(&input)
    ///     .tumbling_window(
    ///         TumblingWindowConfig::new(Duration::from_secs(10), CountAggregator)
    ///             .with_grace(Duration::from_secs(2)),
    ///         "window_counts",
    ///     )
    ///     .to_topic(&output, producer)?;
    /// ```
    pub fn tumbling_window<A>(
        mut self,
        config: crate::window::TumblingWindowConfig<A>,
        _store_name: &str,
        state_ref: StateStoreRef,
    ) -> Self
    where
        A: quix_core::aggregations::Aggregator + 'static,
    {
        let duration_ms = config.duration_ms;
        let grace_ms = config.grace_ms;
        let step_ms = duration_ms; // tumbling = hopping with step == duration
        let closing_strategy = config.closing_strategy;
        let aggregator = config.aggregator;

        let process: crate::operator::WindowProcessFn = std::sync::Arc::new(
            move |value, key, ts, tx| {
                crate::window::time_based::process_time_window(
                    value,
                    key,
                    ts,
                    duration_ms,
                    grace_ms,
                    step_ms,
                    closing_strategy,
                    &aggregator,
                    tx,
                )
            },
        );

        self.operators.push(Operator::window(
            state_ref,
            process,
            crate::operator::WindowOutputMode::Final,
        ));
        self
    }

    /// Apply a hopping time-based window aggregation.
    ///
    /// Windows overlap — each message may belong to multiple windows.
    ///
    /// # Example
    /// ```ignore
    /// app.dataframe(&input)
    ///     .hopping_window(
    ///         HoppingWindowConfig::new(
    ///             Duration::from_secs(30),  // duration
    ///             Duration::from_secs(10),  // step
    ///             SumAggregator::new(Some("price".into())),
    ///         )
    ///         .with_grace(Duration::from_secs(5)),
    ///         "window_sums",
    ///     )
    ///     .to_topic(&output, producer)?;
    /// ```
    pub fn hopping_window<A>(
        mut self,
        config: crate::window::HoppingWindowConfig<A>,
        _store_name: &str,
        state_ref: StateStoreRef,
    ) -> Self
    where
        A: quix_core::aggregations::Aggregator + 'static,
    {
        let duration_ms = config.duration_ms;
        let grace_ms = config.grace_ms;
        let step_ms = config.step_ms;
        let closing_strategy = config.closing_strategy;
        let aggregator = config.aggregator;

        let process: crate::operator::WindowProcessFn = std::sync::Arc::new(
            move |value, key, ts, tx| {
                crate::window::time_based::process_time_window(
                    value,
                    key,
                    ts,
                    duration_ms,
                    grace_ms,
                    step_ms,
                    closing_strategy,
                    &aggregator,
                    tx,
                )
            },
        );

        self.operators.push(Operator::window(
            state_ref,
            process,
            crate::operator::WindowOutputMode::Final,
        ));
        self
    }

    /// Apply a tumbling window with multiple named aggregations.
    ///
    /// Supports filtered aggregations via `_where` methods.
    ///
    /// # Example
    /// ```ignore
    /// use quixstreams::window::aggregations::WindowAggBuilder;
    ///
    /// app.dataframe(&input)
    ///     .tumbling_window_multi(
    ///         TumblingWindowMultiConfig::new(
    ///             Duration::from_secs(10),
    ///             WindowAggBuilder::new()
    ///                 .count("total")
    ///                 .count_where("errors", |v| v["status"] == "error")
    ///                 .avg("avg_temp", "temperature")
    ///                 .latest("last_sensor", "sensor_id")
    ///                 .build(),
    ///         ).with_grace(Duration::from_secs(2)),
    ///         "sensor_stats",
    ///         state_ref,
    ///     )
    ///     .to_topic(&output, producer)?;
    /// ```
    pub fn tumbling_window_multi(
        mut self,
        config: crate::window::config::TumblingWindowMultiConfig,
        _store_name: &str,
        state_ref: StateStoreRef,
    ) -> Self {
        let duration_ms = config.duration_ms;
        let grace_ms = config.grace_ms;
        let step_ms = duration_ms;
        let closing_strategy = config.closing_strategy;
        let agg_config = config.aggregations;

        let process: crate::operator::WindowProcessFn = std::sync::Arc::new(
            move |value, key, ts, tx| {
                crate::window::time_based::process_time_window_multi(
                    value, key, ts,
                    duration_ms, grace_ms, step_ms,
                    closing_strategy, &agg_config, tx,
                )
            },
        );

        self.operators.push(Operator::window(
            state_ref,
            process,
            crate::operator::WindowOutputMode::Final,
        ));
        self
    }

    /// Apply a hopping window with multiple named aggregations.
    pub fn hopping_window_multi(
        mut self,
        config: crate::window::config::HoppingWindowMultiConfig,
        _store_name: &str,
        state_ref: StateStoreRef,
    ) -> Self {
        let duration_ms = config.duration_ms;
        let grace_ms = config.grace_ms;
        let step_ms = config.step_ms;
        let closing_strategy = config.closing_strategy;
        let agg_config = config.aggregations;

        let process: crate::operator::WindowProcessFn = std::sync::Arc::new(
            move |value, key, ts, tx| {
                crate::window::time_based::process_time_window_multi(
                    value, key, ts,
                    duration_ms, grace_ms, step_ms,
                    closing_strategy, &agg_config, tx,
                )
            },
        );

        self.operators.push(Operator::window(
            state_ref,
            process,
            crate::operator::WindowOutputMode::Final,
        ));
        self
    }

    /// Join-lookup: enrich each row by querying an external data source.
    ///
    /// For each incoming message, the `on` key is extracted (either from
    /// a value column or the message key), and results are **merged
    /// in-place** into the message value dict.
    ///
    /// # Arguments
    /// * `lookup` - The lookup implementation (e.g. `MySqlLookup`).
    /// * `fields` - Map of field name → `LookupField` definitions.
    /// * `on` - How to extract the lookup key:
    ///   - `Some("column_name")` — use `value["column_name"]`
    ///   - `None` — use the message key
    ///
    /// # Example
    /// ```ignore
    /// use std::collections::HashMap;
    ///
    /// let fields = HashMap::from([
    ///     ("device_info".into(), lookup.field(
    ///         "devices", vec!["name".into(), "location".into()],
    ///         "id", 60.0, None, true, None, None,
    ///     )),
    /// ]);
    /// sdf.join_lookup(&lookup, fields, Some("device_id"));
    /// ```
    pub fn join_lookup(
        mut self,
        lookup: Arc<dyn crate::lookup::Lookup>,
        fields: HashMap<String, Box<dyn LookupField>>,
        on: Option<&str>,
    ) -> Self {
        use crate::operator::LookupOn;

        let on_enum = match on {
            Some(col) => LookupOn::Column(col.to_string()),
            None => LookupOn::MessageKey,
        };

        self.operators.push(Operator::LookupJoin {
            lookup,
            fields: Arc::new(fields),
            on: on_enum,
        });
        self
    }

    /// Write processed rows to a Kafka topic.
    ///
    /// This finalizes the pipeline and returns a `Pipeline`.
    pub fn to_topic(
        self,
        output: &Topic,
        producer: Arc<Producer>,
    ) -> Result<Pipeline> {
        let serializer = serde::build_serializer(&output.config.value_serializer);
        let sink = Arc::new(KafkaSink::new(producer, output.config.name.clone(), serializer));

        Ok(Pipeline::new(
            self.source_topic.config.name.clone(),
            self.operators,
            sink,
        ))
    }

    /// Print rows to stdout (useful for debugging).
    ///
    /// This finalizes the pipeline and returns a `Pipeline`.
    pub fn print(self) -> Result<Pipeline> {
        let sink = Arc::new(PrintSink::new(format!(
            "[{}]",
            self.source_topic.config.name
        )));

        Ok(Pipeline::new(
            self.source_topic.config.name.clone(),
            self.operators,
            sink,
        ))
    }
}
