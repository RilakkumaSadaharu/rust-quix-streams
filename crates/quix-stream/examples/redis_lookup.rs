//! Redis Lookup Join example.
//!
//! This example demonstrates how to enrich streaming data from Kafka
//! with reference data stored in Redis.
//!
//! # Prerequisites
//! - Redis server running on localhost:6379
//! - Pre-populate some test data:
//!   ```bash
//!   redis-cli SET user:42 '{"name":"Alice","plan":"pro"}'
//!   redis-cli HSET user:42 name Alice email alice@example.com
//!   redis-cli RPUSH user:42:tags admin editor
//!   redis-cli SADD user:42:roles admin operator
//!   ```
//! - Kafka broker on localhost:9092 with topic `user-events`
//!
//! # Run
//! ```bash
//! REDIS_URL=redis://localhost:6379/0 cargo run --example redis_lookup
//! ```

use quix_stream::lookup::{RedisDataType, RedisLookup, RedisLookupConfig};
use quix_stream::prelude::*;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter("quix_stream=debug")
        .init();

    // ─── 1. Create Redis lookup ────────────────────────────────

    let redis_url = std::env::var("REDIS_URL")
        .unwrap_or_else(|_| "redis://localhost:6379/0".into());

    let redis_lookup = RedisLookup::new(RedisLookupConfig {
        url: redis_url.clone(),
        cache_size: 1000,
    })
    .await?;

    println!("✅ Connected to Redis: {redis_url}");
    println!("   Cache: {:?}", redis_lookup.cache_info());

    // ─── 2. Define lookup fields ───────────────────────────────

    // String field: GET user:{user_id} → JSON parsed value
    let profile = redis_lookup.field(
        "user:{}",                   // key pattern
        RedisDataType::String,       // GET
        60.0,                        // TTL = 60s
        Some(serde_json::json!({"name": "unknown"})), // default
        None,                        // hash_field (N/A for string)
    );

    // Hash field (entire hash): HGETALL user:{user_id}
    let user_info = redis_lookup.field(
        "user:{}",
        RedisDataType::Hash,         // HGETALL
        30.0,
        None,
        None,                        // entire hash
    );

    // Hash field (single field): HGET user:{user_id} name
    let user_name = redis_lookup.field(
        "user:{}",
        RedisDataType::Hash,
        60.0,
        Some(serde_json::Value::String("unknown".into())),
        Some("name".into()),         // only the "name" field
    );

    // List field: LRANGE user:{user_id}:tags 0 -1
    let tags = redis_lookup.field(
        "user:{}:tags",
        RedisDataType::List,         // LRANGE
        120.0,
        Some(serde_json::json!([])),
        None,
    );

    // Set field: SMEMBERS user:{user_id}:roles
    let roles = redis_lookup.field(
        "user:{}:roles",
        RedisDataType::Set,          // SMEMBERS
        120.0,
        Some(serde_json::json!([])),
        None,
    );

    let mut fields: HashMap<String, Box<dyn quix_stream::lookup::LookupField>> = HashMap::new();
    fields.insert("profile".into(), profile);
    fields.insert("user_info".into(), user_info);
    fields.insert("user_name".into(), user_name);
    fields.insert("tags".into(), tags);
    fields.insert("roles".into(), roles);

    let lookup_arc: Arc<dyn quix_stream::lookup::Lookup> = Arc::new(redis_lookup);

    // ─── 3. Build pipeline ────────────────────────────────────

    let mut app = Application::new(ApplicationConfig {
        broker_address: "localhost:9092".into(),
        consumer_group: "redis-lookup-example".into(),
        state_dir: "/tmp/quix-state-redis".into(),
        ..Default::default()
    })?;

    let input = app.topic("user-events");

    let pipeline = app
        .dataframe(&input)
        .filter(|v| v["user_id"].is_string())
        // ─── Redis Lookup Join ─────────────────────────────────
        // For each message, use value["user_id"] as the lookup key.
        // Each field formats its own Redis key and queries Redis.
        .join_lookup(Arc::clone(&lookup_arc), fields, Some("user_id"))
        // After lookup, value enriched with: profile, user_info, user_name, tags, roles
        .map(|v| {
            println!(
                "Enriched user {}: name={}, plan={}, tags={:?}",
                v["user_id"],
                v["user_name"],
                v["profile"]["plan"],
                v["tags"],
            );
            v
        })
        .print()?;

    app.add_pipeline(pipeline)?;

    // ─── 4. Run ───────────────────────────────────────────────
    println!("🚀 Starting Redis Lookup Join pipeline...");
    app.run().await?;

    Ok(())
}
