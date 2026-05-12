//! Lookup join traits and types.
//!
//! A lookup join enriches a streaming record by querying an external data source
//! (database, API, etc.) with a key extracted from the message, then merging
//! the result into the message value in-place.
//!
//! This is a **single-stream** operation — unlike dual-stream joins, there is
//! only one Kafka stream involved, and no RocksDB state is maintained for the
//! lookup side.

use quix_core::error::Result;
use serde_json::Value;
use std::collections::HashMap;

/// Statistics about the lookup cache.
#[derive(Debug, Clone, Default)]
pub struct CacheInfo {
    /// Number of cache hits.
    pub hits: u64,
    /// Number of cache misses.
    pub misses: u64,
    /// Current number of items in the cache.
    pub size: usize,
    /// Maximum capacity of the cache.
    pub maxsize: usize,
}

/// Trait for an external data source that can be queried for enrichment.
///
/// Implementors manage their own connection lifecycle and caching strategy.
///
/// # Example (MySQL)
/// ```ignore
/// let lookup = MySqlLookup::new(config)?;
/// let fields = HashMap::from([
///     ("device_info".into(), lookup.field("devices", vec!["name","loc"], "id", 60.0, None, true, None, None)),
/// ]);
/// sdf.join_lookup(&lookup, fields, "device_id");
/// ```
pub trait Lookup: Send + Sync {
    /// Perform a lookup join operation.
    ///
    /// For each field in `fields`, execute the lookup and write the result
    /// into `value[field_name]`. The `on` value is extracted from the message
    /// by the caller (typically from `value[on_column]` or from the message key).
    ///
    /// # Arguments
    /// * `fields` - Map of field name → field definition.
    /// * `on` - The value to use as lookup key (extracted from message).
    /// * `value` - The message value map to enrich **in-place**.
    /// * `key` - The original message key (for context).
    /// * `timestamp` - The message timestamp (for context, e.g. versioned lookups).
    fn join(
        &self,
        fields: &HashMap<String, Box<dyn LookupField>>,
        on: &str,
        value: &mut serde_json::Map<String, Value>,
        key: Option<&Value>,
        timestamp: i64,
    ) -> Result<()>;

    /// Return cache statistics for diagnostics.
    fn cache_info(&self) -> CacheInfo;
}

/// Trait for an individual lookup field definition.
///
/// Each field specifies how to query the data source and map the result.
pub trait LookupField: Send + Sync {
    /// Fetch the value from the lookup source for the given key.
    fn fetch(&self, on: &str) -> Result<Value>;

    /// Cache TTL in seconds. 0 means no caching.
    fn ttl_secs(&self) -> f64;

    /// Default value to use when the lookup returns no result.
    fn default_value(&self) -> Option<Value>;

    /// Enable downcasting to concrete field types.
    fn as_any(&self) -> &dyn std::any::Any;
}
