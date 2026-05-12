//! Lookup join module — enrich streaming records from external data sources.
//!
//! Unlike dual-stream joins, lookup joins are **single-stream** operations:
//! each incoming Kafka message triggers a query to an external database,
//! and the result is merged into the message value in-place.
//!
//! Available implementations (feature-gated):
//! - `mysql-lookup`: `MySqlLookup`
//! - `redis-lookup`: `RedisLookup` (enabled by default)
//!
//! # Example (MySQL)
//! ```ignore
//! use quixstreams::lookup::{MySqlLookup, MySqlLookupConfig};
//! use std::collections::HashMap;
//!
//! let lookup = MySqlLookup::new(MySqlLookupConfig::default()).await?;
//! let fields = HashMap::from([
//!     ("device_info".into(), lookup.field(
//!         "devices", vec!["name".into()], "id", 60.0, None, true, None, None,
//!     )),
//! ]);
//! sdf.join_lookup(&lookup, fields, "device_id");
//! ```
//!
//! # Example (Redis)
//! ```ignore
//! use quixstreams::lookup::{RedisLookup, RedisLookupConfig};
//!
//! let lookup = RedisLookup::new(RedisLookupConfig::default()).await?;
//! let fields = HashMap::from([
//!     ("user_name".into(), lookup.field("user:{}", RedisDataType::String, 60.0, None, None)),
//! ]);
//! sdf.join_lookup(&lookup, fields, "user_id");
//! ```

pub mod base;

#[cfg(feature = "mysql-lookup")]
pub mod mysql;
#[cfg(feature = "redis-lookup")]
pub mod redis;

pub use base::{CacheInfo, Lookup, LookupField};

#[cfg(feature = "mysql-lookup")]
pub use mysql::{MySqlLookup, MySqlLookupConfig, MySqlLookupField, MySqlQueryField};

#[cfg(feature = "redis-lookup")]
pub use redis::{RedisLookup, RedisLookupConfig, RedisLookupField, RedisDataType};
