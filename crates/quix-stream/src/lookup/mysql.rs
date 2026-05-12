//! MySQL lookup join implementation.
//!
//! Uses `sqlx` for async connection pooling and an LRU cache to reduce
//! database load. Supports both structured field queries and raw SQL
//! with named parameter substitution.
//!
//! # Example
//! ```ignore
//! use quixstreams::lookup::{MySqlLookup, MySqlLookupConfig};
//! use std::time::Duration;
//!
//! let lookup = MySqlLookup::new(MySqlLookupConfig {
//!     host: "localhost".into(),
//!     port: 3306,
//!     user: "root".into(),
//!     password: "secret".into(),
//!     database: "iot".into(),
//!     pool_size: 10,
//!     connect_timeout: Duration::from_secs(10),
//!     statement_timeout: Duration::from_secs(30),
//!     cache_size: 1000,
//! })?;
//!
//! let field = lookup.field(
//!     "devices",                              // table
//!     vec!["name".into(), "location".into()], // columns
//!     "id",                                   // on column (WHERE)
//!     60.0,                                   // TTL seconds
//!     Some(json!({"name":"unknown"})),       // default if no match
//!     true,                                   // first_match_only
//!     None,                                   // order_by
//!     None,                                   // order direction
//! );
//! ```

use quix_core::error::{QuixError, Result};
use serde_json::{Map, Value};
use sqlx::mysql::{MySqlPool, MySqlPoolOptions, MySqlRow};
use sqlx::Row;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use super::base::{CacheInfo, Lookup, LookupField};

/// Configuration for a MySQL lookup connection.
#[derive(Debug, Clone)]
pub struct MySqlLookupConfig {
    /// MySQL host address.
    pub host: String,
    /// MySQL port (default: 3306).
    pub port: u16,
    /// Database user.
    pub user: String,
    /// Database password.
    pub password: String,
    /// Database name.
    pub database: String,
    /// Connection pool size (default: 10).
    pub pool_size: u32,
    /// Timeout for establishing a new connection.
    pub connect_timeout: Duration,
    /// Timeout for statement execution.
    pub statement_timeout: Duration,
    /// Maximum number of cache entries (default: 1000).
    pub cache_size: usize,
}

impl Default for MySqlLookupConfig {
    fn default() -> Self {
        Self {
            host: "localhost".into(),
            port: 3306,
            user: "root".into(),
            password: String::new(),
            database: "test".into(),
            pool_size: 10,
            connect_timeout: Duration::from_secs(10),
            statement_timeout: Duration::from_secs(30),
            cache_size: 1000,
        }
    }
}

// ─── Field types ───────────────────────────────────────────────

/// A structured lookup field that queries a specific table + columns.
pub struct MySqlLookupField {
    pub(crate) table: String,
    pub(crate) columns: Vec<String>,
    pub(crate) on_column: String,
    pub(crate) ttl: f64,
    pub(crate) default: Option<Value>,
    pub(crate) first_match_only: bool,
    pub(crate) order_by: Option<String>,
    pub(crate) order_by_direction: Option<String>,
}

impl MySqlLookupField {
    /// Build the parameterized SQL query for this field.
    fn build_query(&self, _on_value: &str) -> String {
        let cols = self.columns.join(", ");
        let mut sql = format!(
            "SELECT {} FROM {} WHERE {} = ?",
            cols, self.table, self.on_column
        );
        if let Some(ref order_col) = self.order_by {
            let dir = self.order_by_direction.as_deref().unwrap_or("ASC");
            sql.push_str(&format!(" ORDER BY {} {}", order_col, dir));
        }
        if self.first_match_only {
            sql.push_str(" LIMIT 1");
        }
        sql
    }
}

impl LookupField for MySqlLookupField {
    fn fetch(&self, _on: &str) -> Result<Value> {
        unreachable!("MySqlLookupField::fetch is dispatched internally by MySqlLookup")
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

/// A raw SQL query field with `:param` placeholder support.
///
/// Parameters like `:device_id` are substituted from the message value dict.
pub struct MySqlQueryField {
    pub(crate) query: String,
    pub(crate) ttl: f64,
    pub(crate) default: Option<Value>,
    pub(crate) first_match_only: bool,
}

impl MySqlQueryField {
    /// Build the query by substituting `:param` placeholders from the value map.
    fn build_query(&self, value: &Map<String, Value>) -> (String, Vec<String>) {
        let mut result_sql = String::with_capacity(self.query.len());
        let mut params = Vec::new();
        let remaining = self.query.as_str();

        let bytes = remaining.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b':' && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric()) {
                // Start of a placeholder — find the end
                let start = i + 1;
                let mut end = start;
                while end < bytes.len()
                    && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_')
                {
                    end += 1;
                }
                if end > start {
                    let param_name = &remaining[start..end];
                    // Look up from the message value dict
                    let param_val = value
                        .get(param_name)
                        .map(|v| match v {
                            Value::String(s) => s.clone(),
                            other => other.to_string(),
                        })
                        .unwrap_or_default();
                    params.push(param_val);
                    result_sql.push('?');
                    i = end;
                    continue;
                }
            }
            result_sql.push(bytes[i] as char);
            i += 1;
        }

        // Enforce first_match_only via LIMIT if not already present
        if self.first_match_only
            && !result_sql.to_uppercase().contains("LIMIT")
        {
            result_sql.push_str(" LIMIT 1");
        }

        (result_sql, params)
    }
}

impl LookupField for MySqlQueryField {
    fn fetch(&self, _on: &str) -> Result<Value> {
        unreachable!("MySqlQueryField::fetch is dispatched internally by MySqlLookup")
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

/// A cached lookup result with its insertion time.
#[derive(Clone)]
struct CacheEntry {
    value: Value,
    inserted_at: Instant,
}

// ─── MySqlLookup ───────────────────────────────────────────────

/// A MySQL lookup join source with connection pooling and LRU caching.
///
/// Maintains a pool of async connections to MySQL and a thread-safe
/// LRU cache keyed by `(field_name, on_value)`.
pub struct MySqlLookup {
    pool: MySqlPool,
    cache: Mutex<lru::LruCache<(String, String), CacheEntry>>,
    cache_hits: Mutex<u64>,
    cache_misses: Mutex<u64>,
    cache_size: usize,
}

impl MySqlLookup {
    /// Create a new MySQL lookup and connect to the database.
    pub async fn new(config: MySqlLookupConfig) -> Result<Self> {
        let conn_str = format!(
            "mysql://{}:{}@{}:{}/{}?connect_timeout={}&statement_timeout={}",
            config.user,
            urlencode(&config.password),
            config.host,
            config.port,
            config.database,
            config.connect_timeout.as_secs(),
            config.statement_timeout.as_secs(),
        );

        let pool = MySqlPoolOptions::new()
            .max_connections(config.pool_size)
            .connect(&conn_str)
            .await
            .map_err(|e| QuixError::Processing(format!("Failed to connect to MySQL: {}", e)))?;

        // Verify connectivity
        sqlx::query("SELECT 1")
            .execute(&pool)
            .await
            .map_err(|e| QuixError::Processing(format!("MySQL health check failed: {}", e)))?;

        let non_zero_size = NonZeroUsize::new(config.cache_size.max(1)).unwrap();

        Ok(Self {
            pool,
            cache: Mutex::new(lru::LruCache::new(non_zero_size)),
            cache_hits: Mutex::new(0),
            cache_misses: Mutex::new(0),
            cache_size: config.cache_size,
        })
    }

    // ─── Builder methods ───────────────────────────────────────

    /// Create a structured lookup field.
    ///
    /// Builds a `SELECT columns FROM table WHERE on_column = ?` query.
    #[allow(clippy::too_many_arguments)]
    pub fn field(
        &self,
        table: &str,
        columns: Vec<String>,
        on_column: &str,
        ttl: f64,
        default: Option<Value>,
        first_match_only: bool,
        order_by: Option<String>,
        order_by_direction: Option<String>,
    ) -> Box<dyn LookupField> {
        // Basic SQL injection prevention: validate identifiers
        validate_identifier(table);
        validate_identifier(on_column);
        for col in &columns {
            validate_identifier(col);
        }
        if let Some(ref ob) = order_by {
            validate_identifier(ob);
        }

        Box::new(MySqlLookupField {
            table: table.to_string(),
            columns,
            on_column: on_column.to_string(),
            ttl,
            default,
            first_match_only,
            order_by,
            order_by_direction,
        })
    }

    /// Create a raw SQL query field.
    ///
    /// Supports `:param_name` placeholders that are substituted from the
    /// message value dict.
    pub fn query_field(
        &self,
        query: &str,
        ttl: f64,
        default: Option<Value>,
        first_match_only: bool,
    ) -> Box<dyn LookupField> {
        Box::new(MySqlQueryField {
            query: query.to_string(),
            ttl,
            default,
            first_match_only,
        })
    }

    // ─── Internal fetch methods ────────────────────────────────

    /// Fetch a structured field value from MySQL (skipping the cache).
    async fn fetch_field(&self, field: &MySqlLookupField, on_value: &str) -> Result<Value> {
        let sql = field.build_query(on_value);

        if field.first_match_only {
            let maybe_row: Option<MySqlRow> =
                sqlx::query(&sql).bind(on_value).fetch_optional(&self.pool).await
                    .map_err(|e| QuixError::Processing(format!("MySQL query error: {}", e)))?;

            match maybe_row {
                Some(row) => {
                    let mut result = serde_json::Map::new();
                    for (i, col) in field.columns.iter().enumerate() {
                        let val: Value = extract_column_value(&row, i)?;
                        result.insert(col.clone(), val);
                    }
                    Ok(Value::Object(result))
                }
                None => Ok(field.default.clone().unwrap_or(Value::Null)),
            }
        } else {
            let rows: Vec<MySqlRow> =
                sqlx::query(&sql).bind(on_value).fetch_all(&self.pool).await
                    .map_err(|e| QuixError::Processing(format!("MySQL query error: {}", e)))?;

            let result: Vec<Value> = rows
                .iter()
                .map(|row| {
                    let mut map = serde_json::Map::new();
                    for (i, col) in field.columns.iter().enumerate() {
                        if let Ok(val) = extract_column_value(row, i) {
                            map.insert(col.clone(), val);
                        }
                    }
                    Value::Object(map)
                })
                .collect();

            Ok(Value::Array(result))
        }
    }

    /// Fetch a raw query field value from MySQL (skipping the cache).
    async fn fetch_query_field(
        &self,
        field: &MySqlQueryField,
        value_map: &Map<String, Value>,
    ) -> Result<Value> {
        let (sql, _params) = field.build_query(value_map);

        if field.first_match_only {
            let maybe_row: Option<MySqlRow> =
                sqlx::query(&sql).fetch_optional(&self.pool).await
                    .map_err(|e| QuixError::Processing(format!("MySQL query error: {}", e)))?;

            match maybe_row {
                Some(row) => {
                    let cols = row.columns();
                    let mut arr = Vec::with_capacity(cols.len());
                    for i in 0..cols.len() {
                        arr.push(extract_column_value(&row, i)?);
                    }
                    Ok(Value::Array(arr))
                }
                None => Ok(field.default.clone().unwrap_or(Value::Null)),
            }
        } else {
            let rows: Vec<MySqlRow> =
                sqlx::query(&sql).fetch_all(&self.pool).await
                    .map_err(|e| QuixError::Processing(format!("MySQL query error: {}", e)))?;

            let result: Vec<Value> = rows
                .iter()
                .map(|row| {
                    let cols = row.columns();
                    let mut arr = Vec::with_capacity(cols.len());
                    for i in 0..cols.len() {
                        arr.push(extract_column_value(row, i).unwrap_or(Value::Null));
                    }
                    Value::Array(arr)
                })
                .collect();

            Ok(Value::Array(result))
        }
    }

    /// Get a cached value, checking TTL. Returns Some(value) if hit.
    fn get_cached_with_ttl(&self, field_name: &str, on_value: &str, ttl_secs: f64) -> Option<Value> {
        let key = (field_name.to_string(), on_value.to_string());
        let mut cache = self.cache.lock().unwrap();
        if let Some(entry) = cache.peek(&key) {
            let age = entry.inserted_at.elapsed().as_secs_f64();
            if age < ttl_secs {
                // Promote to most-recently-used by re-inserting
                let entry = cache.get(&key).unwrap();
                let mut hits = self.cache_hits.lock().unwrap();
                *hits += 1;
                crate::metrics::LOOKUP_CACHE_HITS.inc();
                return Some(entry.value.clone());
            }
        }
        None
    }

    /// Store a value in the cache.
    fn put_cache(&self, field_name: &str, on_value: &str, value: &Value) {
        let key = (field_name.to_string(), on_value.to_string());
        let mut cache = self.cache.lock().unwrap();
        cache.put(key, CacheEntry {
            value: value.clone(),
            inserted_at: Instant::now(),
        });
    }
}

impl Lookup for MySqlLookup {
    fn join(
        &self,
        fields: &HashMap<String, Box<dyn LookupField>>,
        on: &str,
        value: &mut serde_json::Map<String, Value>,
        _key: Option<&Value>,
        _timestamp: i64,
    ) -> Result<()> {
        let rt = tokio::runtime::Handle::current();

        for (field_name, field) in fields.iter() {
            let ttl = field.ttl_secs();

            // Check cache if TTL > 0
            if ttl > 0.0 {
                if let Some(cached) = self.get_cached_with_ttl(field_name, on, ttl) {
                    value.insert(field_name.clone(), cached);
                    continue;
                }
            }

            // Cache miss — increment counter and query
            {
                let mut misses = self.cache_misses.lock().unwrap();
                *misses += 1;
                crate::metrics::LOOKUP_CACHE_MISSES.inc();
            }

            // Downcast to determine fetch path
            let result = if let Some(structured) =
                field.as_any().downcast_ref::<MySqlLookupField>()
            {
                rt.block_on(self.fetch_field(structured, on))?
            } else if let Some(query_field) =
                field.as_any().downcast_ref::<MySqlQueryField>()
            {
                rt.block_on(self.fetch_query_field(query_field, value))?
            } else {
                // Unrecognized field type — try the trait method
                field.fetch(on)?
            };

            // Cache the result if TTL > 0
            if ttl > 0.0 {
                self.put_cache(field_name, on, &result);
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

fn urlencode(s: &str) -> String {
    s.replace('%', "%25")
        .replace('@', "%40")
        .replace(':', "%3A")
        .replace('/', "%2F")
        .replace('?', "%3F")
        .replace('#', "%23")
        .replace('[', "%5B")
        .replace(']', "%5D")
}

fn validate_identifier(id: &str) {
    if id.is_empty() || !id.chars().all(|c| c.is_alphanumeric() || c == '_') {
        panic!("Invalid SQL identifier: {}", id);
    }
}

/// Extract a column value from a MySqlRow by index, converting to serde_json::Value.
fn extract_column_value(row: &MySqlRow, index: usize) -> Result<Value> {
    macro_rules! try_extract {
        ($ty:ty) => {
            if let Ok(v) = row.try_get::<$ty, _>(index) {
                return Ok(serde_json::to_value(v).unwrap_or(Value::Null));
            }
        };
    }

    try_extract!(i64);
    try_extract!(u64);
    try_extract!(i32);
    try_extract!(u32);
    try_extract!(f64);
    try_extract!(f32);
    try_extract!(String);

    // Bytes fallback
    if let Ok(v) = row.try_get::<Vec<u8>, _>(index) {
        return match String::from_utf8(v.clone()) {
            Ok(s) => Ok(Value::String(s)),
            Err(_) => Ok(serde_json::to_value(v).unwrap_or(Value::Null)),
        };
    }

    // Bool
    if let Ok(v) = row.try_get::<bool, _>(index) {
        return Ok(Value::Bool(v));
    }

    Ok(Value::Null)
}
