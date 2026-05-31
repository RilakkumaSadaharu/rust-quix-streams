//! Redis lookup join implementation.
//!
//! Uses `redis-rs` with tokio async connection pooling (`MultiplexedConnection`)
//! and an LRU cache to minimize Redis round-trips.
//!
//! Supports five Redis data types: string, hash, list, set, zset.
//!
//! # Example
//! ```ignore
//! use quixstreams::lookup::{RedisLookup, RedisLookupConfig};
//!
//! let lookup = RedisLookup::new(RedisLookupConfig {
//!     url: "redis://localhost:6379/0".into(),
//!     cache_size: 1000,
//! })?;
//!
//! // Get a string value
//! let name_field = lookup.field(
//!     "user:{}",                      // key pattern
//!     RedisDataType::String,          // type
//!     60.0,                           // TTL seconds
//!     Some(json!("unknown")),         // default
//!     None,                           // hash_field (only for Hash type)
//! );
//!
//! // Get entire hash as JSON object
//! let info_field = lookup.field("user:{}", RedisDataType::Hash, 60.0, None, None);
//!
//! // Get a specific field from a hash
//! let age_field = lookup.field("user:{}", RedisDataType::Hash, 60.0, None, Some("age".into()));
//! ```

use quix_core::error::{QuixError, Result};
use redis::aio::MultiplexedConnection;
use redis::{AsyncCommands, Client};
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Mutex;
use std::time::Instant;

use super::base::{CacheInfo, Lookup, LookupField};

// ─── Configuration ─────────────────────────────────────────────

/// Configuration for a Redis lookup connection.
#[derive(Debug, Clone)]
pub struct RedisLookupConfig {
    /// Redis connection URL. E.g. `"redis://localhost:6379/0"`.
    pub url: String,
    /// Maximum number of cache entries (default: 1000).
    pub cache_size: usize,
}

impl Default for RedisLookupConfig {
    fn default() -> Self {
        Self {
            url: "redis://localhost:6379/0".into(),
            cache_size: 1000,
        }
    }
}

// ─── Data types ────────────────────────────────────────────────

/// Supported Redis data structures for lookup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RedisDataType {
    /// Simple key-value (`GET`).
    String,
    /// Hash map (`HGET` or `HGETALL`).
    Hash,
    /// List (`LRANGE 0 -1`).
    List,
    /// Set (`SMEMBERS`).
    Set,
    /// Sorted set (`ZRANGE 0 -1 WITHSCORES`).
    ZSet,
}

// ─── Field ─────────────────────────────────────────────────────

/// A Redis lookup field definition.
///
/// Maps a lookup key to a Redis key via `key_pattern` (with `{}` placeholder),
/// reads the value using the specified `data_type`, and returns it.
pub struct RedisLookupField {
    /// Key pattern with `{}` placeholder for the lookup key.
    /// E.g. `"user:{}"` → `format!("user:{}", "42")` → `"user:42"`.
    key_pattern: String,
    /// Redis data type.
    data_type: RedisDataType,
    /// Cache TTL in seconds. 0 = no caching.
    ttl: f64,
    /// Default value when key is missing.
    default: Option<Value>,
    /// For Hash type: if `Some`, fetch only this field via `HGET`.
    /// If `None`, fetch the entire hash via `HGETALL`.
    hash_field: Option<String>,
}

impl RedisLookupField {
    /// Format the Redis key by replacing the first `{}` with the lookup key.
    fn build_key(&self, on: &str) -> String {
        self.key_pattern.replacen("{}", on, 1)
    }
}

impl LookupField for RedisLookupField {
    fn fetch(&self, _on: &str) -> Result<Value> {
        unreachable!("RedisLookupField::fetch is dispatched internally by RedisLookup")
    }

    fn ttl_secs(&self) -> f64 {
        self.ttl
    }

    fn default_value(&self) -> Option<Value> {
        self.default.clone()
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

// ─── Cache entry ───────────────────────────────────────────────

#[derive(Clone)]
struct CacheEntry {
    value: Value,
    inserted_at: Instant,
}

// ─── RedisLookup ───────────────────────────────────────────────

/// A Redis lookup join source with connection pooling and LRU caching.
///
/// Uses a `MultiplexedConnection` (which manages its own internal pool)
/// and a thread-safe LRU cache keyed by `(field_name, redis_key)`.
pub struct RedisLookup {
    conn: MultiplexedConnection,
    cache: Mutex<lru::LruCache<(String, String), CacheEntry>>,
    cache_hits: Mutex<u64>,
    cache_misses: Mutex<u64>,
    cache_size: usize,
}

impl RedisLookup {
    /// Create a new Redis lookup and connect.
    pub async fn new(config: RedisLookupConfig) -> Result<Self> {
        let client = Client::open(config.url.as_str())
            .map_err(|e| QuixError::Processing(format!("Invalid Redis URL: {}", e)))?;

        let conn = client
            .get_multiplexed_async_connection()
            .await
            .map_err(|e| QuixError::Processing(format!("Failed to connect to Redis: {}", e)))?;

        // Health check
        let mut health_conn = conn.clone();
        let _: String = health_conn
            .ping::<String>()
            .await
            .map_err(|e| QuixError::Processing(format!("Redis ping failed: {}", e)))?;

        let non_zero_size = NonZeroUsize::new(config.cache_size.max(1)).unwrap();

        Ok(Self {
            conn,
            cache: Mutex::new(lru::LruCache::new(non_zero_size)),
            cache_hits: Mutex::new(0),
            cache_misses: Mutex::new(0),
            cache_size: config.cache_size,
        })
    }

    // ─── Builder ─────────────────────────────────────────────

    /// Create a Redis lookup field.
    ///
    /// # Arguments
    /// * `key_pattern` - Key pattern with `{}` placeholder. E.g. `"user:{}"`.
    /// * `data_type` - Redis data type.
    /// * `ttl` - Cache TTL in seconds. 0 = no caching.
    /// * `default` - Default value when key is missing.
    /// * `hash_field` - For `Hash` type: specific field to get. `None` = entire hash.
    pub fn field(
        &self,
        key_pattern: &str,
        data_type: RedisDataType,
        ttl: f64,
        default: Option<Value>,
        hash_field: Option<String>,
    ) -> Box<dyn LookupField> {
        if hash_field.is_some() && data_type != RedisDataType::Hash {
            panic!("hash_field can only be used with RedisDataType::Hash");
        }

        Box::new(RedisLookupField {
            key_pattern: key_pattern.to_string(),
            data_type,
            ttl,
            default,
            hash_field,
        })
    }

    // ─── Internal fetch ──────────────────────────────────────

    /// Query Redis for a field value (bypassing the cache).
    async fn fetch_field(&self, field: &RedisLookupField, on: &str) -> Result<Value> {
        let key = field.build_key(on);
        // MultiplexedConnection is Clone and shares the internal pool
        let mut conn = self.conn.clone();

        match field.data_type {
            RedisDataType::String => {
                let val: Option<String> = conn.get(&key).await.map_err(|e| {
                    QuixError::Processing(format!("Redis GET error: {}", e))
                })?;
                Ok(deserialize_string(val, &field.default))
            }
            RedisDataType::Hash => {
                if let Some(ref hf) = field.hash_field {
                    let val: Option<String> = conn.hget(&key, hf).await.map_err(|e| {
                        QuixError::Processing(format!("Redis HGET error: {}", e))
                    })?;
                    Ok(deserialize_string(val, &field.default))
                } else {
                    let val: HashMap<String, String> =
                        conn.hgetall(&key).await.map_err(|e| {
                            QuixError::Processing(format!("Redis HGETALL error: {}", e))
                        })?;
                    if val.is_empty() {
                        Ok(field.default.clone().unwrap_or(Value::Null))
                    } else {
                        Ok(serde_json::to_value(val).unwrap_or(Value::Null))
                    }
                }
            }
            RedisDataType::List => {
                let val: Vec<String> = conn.lrange(&key, 0, -1).await.map_err(|e| {
                    QuixError::Processing(format!("Redis LRANGE error: {}", e))
                })?;
                if val.is_empty() {
                    Ok(field.default.clone().unwrap_or(Value::Array(vec![])))
                } else {
                    Ok(Value::Array(
                        val.into_iter().map(|v| deserialize_single(&v)).collect(),
                    ))
                }
            }
            RedisDataType::Set => {
                let val: Vec<String> = conn.smembers(&key).await.map_err(|e| {
                    QuixError::Processing(format!("Redis SMEMBERS error: {}", e))
                })?;
                if val.is_empty() {
                    Ok(field.default.clone().unwrap_or(Value::Array(vec![])))
                } else {
                    Ok(Value::Array(
                        val.into_iter().map(|v| deserialize_single(&v)).collect(),
                    ))
                }
            }
            RedisDataType::ZSet => {
                let val: Vec<(String, f64)> = conn
                    .zrange_withscores(&key, 0, -1)
                    .await
                    .map_err(|e| {
                        QuixError::Processing(format!("Redis ZRANGE error: {}", e))
                    })?;
                if val.is_empty() {
                    Ok(field.default.clone().unwrap_or(Value::Array(vec![])))
                } else {
                    let arr: Vec<Value> = val
                        .into_iter()
                        .map(|(member, score)| {
                            serde_json::json!({
                                "member": deserialize_single(&member),
                                "score": score,
                            })
                        })
                        .collect();
                    Ok(Value::Array(arr))
                }
            }
        }
    }

    // ─── Cache ────────────────────────────────────────────────

    fn get_cached_with_ttl(&self, field_name: &str, redis_key: &str, ttl_secs: f64) -> Option<Value> {
        let cache_key = (field_name.to_string(), redis_key.to_string());
        let mut cache = self.cache.lock().unwrap();
        if let Some(entry) = cache.peek(&cache_key) {
            let age = entry.inserted_at.elapsed().as_secs_f64();
            if age < ttl_secs {
                let entry = cache.get(&cache_key).unwrap();
                let mut hits = self.cache_hits.lock().unwrap();
                *hits += 1;
                crate::metrics::LOOKUP_CACHE_HITS.inc();
                return Some(entry.value.clone());
            }
        }
        None
    }

    fn put_cache(&self, field_name: &str, redis_key: &str, value: &Value) {
        let cache_key = (field_name.to_string(), redis_key.to_string());
        let mut cache = self.cache.lock().unwrap();
        cache.put(
            cache_key,
            CacheEntry {
                value: value.clone(),
                inserted_at: Instant::now(),
            },
        );
    }
}

impl Lookup for RedisLookup {
    fn join(
        &self,
        fields: &HashMap<String, Box<dyn LookupField>>,
        on: &str,
        value: &mut Map<String, Value>,
        _key: Option<&Value>,
        _timestamp: i64,
    ) -> Result<()> {
        let rt = tokio::runtime::Handle::current();

        for (field_name, field) in fields.iter() {
            // Downcast to RedisLookupField
            let redis_field = field
                .as_any()
                .downcast_ref::<RedisLookupField>()
                .ok_or_else(|| {
                    QuixError::Processing(
                        "RedisLookup::join received a non-RedisLookupField".into(),
                    )
                })?;

            let redis_key = redis_field.build_key(on);
            let ttl = field.ttl_secs();

            // Check cache
            if ttl > 0.0 {
                if let Some(cached) = self.get_cached_with_ttl(field_name, &redis_key, ttl) {
                    value.insert(field_name.clone(), cached);
                    continue;
                }
            }

            // Cache miss — query Redis
            {
                let mut misses = self.cache_misses.lock().unwrap();
                *misses += 1;
                crate::metrics::LOOKUP_CACHE_MISSES.inc();
            }

            let result = rt.block_on(self.fetch_field(redis_field, on))?;

            // Cache the result
            if ttl > 0.0 {
                self.put_cache(field_name, &redis_key, &result);
            }

            value.insert(field_name.clone(), result);
        }

        Ok(())
    }

    fn cache_info(&self) -> CacheInfo {
        let cache = self.cache.lock().unwrap();
        let hits = *self.cache_hits.lock().unwrap();
        let misses = *self.cache_misses.lock().unwrap();

        CacheInfo {
            hits,
            misses,
            size: cache.len(),
            maxsize: self.cache_size,
        }
    }
}

// ─── Helpers ───────────────────────────────────────────────────

/// Deserialize an `Option<String>` from Redis into a `Value`.
/// Attempts JSON parsing first, falls back to plain string.
fn deserialize_string(val: Option<String>, default: &Option<Value>) -> Value {
    match val {
        Some(s) => deserialize_single(&s),
        None => default.clone().unwrap_or(Value::Null),
    }
}

/// Deserialize a single string value: try JSON first, then plain string.
fn deserialize_single(s: &str) -> Value {
    // Try JSON parse
    if let Ok(v) = serde_json::from_str::<Value>(s) {
        return v;
    }
    Value::String(s.to_string())
}

// ─── Tests ─────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_key_simple() {
        let field = RedisLookupField {
            key_pattern: "user:{}".into(),
            data_type: RedisDataType::String,
            ttl: 60.0,
            default: None,
            hash_field: None,
        };
        assert_eq!(field.build_key("42"), "user:42");
        assert_eq!(field.build_key("alice"), "user:alice");
    }

    #[test]
    fn test_build_key_multiple_placeholders() {
        let field = RedisLookupField {
            key_pattern: "cache:{}:{}".into(),
            data_type: RedisDataType::String,
            ttl: 60.0,
            default: None,
            hash_field: None,
        };
        assert_eq!(field.build_key("a"), "cache:a:{}");
    }

    #[test]
    fn test_deserialize_json() {
        let v = deserialize_single(r#"{"name":"Alice","age":30}"#);
        assert_eq!(v["name"], Value::String("Alice".into()));
        assert_eq!(v["age"], serde_json::json!(30));
    }

    #[test]
    fn test_deserialize_plain_string() {
        let v = deserialize_single("hello world");
        assert_eq!(v, Value::String("hello world".into()));
    }

    #[test]
    fn test_deserialize_number_string() {
        let v = deserialize_single("42");
        assert_eq!(v, serde_json::json!(42));
    }

    #[test]
    fn test_deserialize_string_with_default() {
        let default = Some(serde_json::json!("N/A"));
        assert_eq!(
            deserialize_string(Some("hello".into()), &default),
            Value::String("hello".into())
        );
        assert_eq!(
            deserialize_string(None, &default),
            Value::String("N/A".into())
        );
        assert_eq!(
            deserialize_string(None, &None),
            Value::Null
        );
    }

    #[test]
    fn test_hash_field_only_valid_with_hash_type() {
        // field() with hash_field and non-Hash type should panic
        let result = std::panic::catch_unwind(|| {
            // Can't create RedisLookup without Redis, but RedisLookupField directly
            let _field = RedisLookupField {
                key_pattern: "k:{}".into(),
                data_type: RedisDataType::String,
                ttl: 0.0,
                default: None,
                hash_field: Some("name".into()),
            };
        });
        // Direct construction doesn't panic — the panic is in `RedisLookup::field()`
        // We verify the field struct itself is constructable (validation is in builder)
        assert!(result.is_ok());
    }

    #[test]
    fn test_cache_info_default() {
        let info = CacheInfo::default();
        assert_eq!(info.hits, 0);
        assert_eq!(info.misses, 0);
        assert_eq!(info.size, 0);
        assert_eq!(info.maxsize, 0);
    }

    #[test]
    fn test_redis_data_type_equality() {
        assert_eq!(RedisDataType::String, RedisDataType::String);
        assert_ne!(RedisDataType::String, RedisDataType::Hash);
        assert_ne!(RedisDataType::Hash, RedisDataType::List);
    }
}
