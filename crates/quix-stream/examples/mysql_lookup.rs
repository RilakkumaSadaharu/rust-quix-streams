//! MySQL Lookup Join example.
//!
//! This example demonstrates how to enrich streaming data from Kafka
//! with reference data stored in MySQL.
//!
//! # Prerequisites
//! - MySQL server running on localhost:3306
//! - A database `iot` with a table `devices`:
//!   ```sql
//!   CREATE TABLE devices (
//!       id VARCHAR(64) PRIMARY KEY,
//!       name VARCHAR(128),
//!       location VARCHAR(256),
//!       org_id VARCHAR(64)
//!   );
//!   INSERT INTO devices VALUES
//!       ('dev_42', 'Pump A', 'Workshop 3', 'org_1'),
//!       ('dev_77', 'Sensor B', 'Lab 2', 'org_2');
//!   ```
//! - Kafka broker on localhost:9092 with topic `sensor-readings`
//!
//! # Run
//! ```bash
//! MYSQL_PASSWORD=secret cargo run --example mysql_lookup
//! ```

use quix_stream::dataframe::StreamingDataFrame;
use quix_stream::lookup::{MySqlLookup, MySqlLookupConfig};
use quix_stream::prelude::*;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter("quix_stream=debug,lookup=debug")
        .init();

    // ─── 1. Create MySQL lookup ────────────────────────────────
    let password = std::env::var("MYSQL_PASSWORD").unwrap_or_else(|_| "root".into());

    let mysql_lookup = MySqlLookup::new(MySqlLookupConfig {
        host: "localhost".into(),
        port: 3306,
        user: "root".into(),
        password,
        database: "iot".into(),
        pool_size: 10,
        connect_timeout: Duration::from_secs(10),
        statement_timeout: Duration::from_secs(30),
        cache_size: 1000,
    })
    .await?;

    println!("✅ Connected to MySQL, cache: {:?}", mysql_lookup.cache_info());

    // ─── 2. Define lookup fields ───────────────────────────────

    // Structured field: SELECT name, location FROM devices WHERE id = ?
    let device_info = mysql_lookup.field(
        "devices",                                 // table
        vec!["name".into(), "location".into()],    // columns
        "id",                                      // on column
        60.0,                                      // TTL = 60s
        Some(json!({"name": "unknown", "location": "unknown"})), // default
        true,                                      // first_match_only
        None,                                      // order_by
        None,                                      // order_direction
    );

    // Raw query field: parameterized SQL with :org_id from the value
    let org_info = mysql_lookup.query_field(
        "SELECT org_name FROM organizations WHERE org_id = :org_id",
        120.0,                                     // TTL = 120s
        Some(json!({"org_name": "unknown_org"})),  // default
        true,                                      // first_match_only
    );

    let mut fields: HashMap<String, Box<dyn quix_stream::lookup::LookupField>> = HashMap::new();
    fields.insert("device_info".into(), device_info);
    fields.insert("org_info".into(), org_info);

    let lookup_arc: Arc<dyn quix_stream::lookup::Lookup> = Arc::new(mysql_lookup);

    // ─── 3. Build pipeline ────────────────────────────────────

    let mut app = Application::new(ApplicationConfig {
        broker_address: "localhost:9092".into(),
        consumer_group: "mysql-lookup-example".into(),
        state_dir: "/tmp/quix-state-lookup".into(),
        ..Default::default()
    })?;

    let input = app.topic("sensor-readings");

    let pipeline = app
        .dataframe(&input)
        .filter(|v| v["reading"].as_f64().unwrap_or(0.0) > 0.0)
        // ─── Lookup Join ───────────────────────────────────────
        // For each message, take value["device_id"] as key,
        // query MySQL, and merge results into the value.
        .join_lookup(Arc::clone(&lookup_arc), fields, Some("device_id"))
        // After lookup, value now has device_info and org_info fields
        .map(|v| {
            println!(
                "Enriched: device={}, reading={}, location={}",
                v["device_id"],
                v["reading"],
                v["device_info"]["name"]
            );
            v
        })
        .print()?;

    // Add pipeline to the application
    app.add_pipeline(pipeline)?;

    // ─── 4. Run ───────────────────────────────────────────────
    println!("🚀 Starting MySQL Lookup Join pipeline...");
    app.run().await?;

    Ok(())
}
