//! Prometheus metrics for observability.
//!
//! Uses global static counters/histograms via `lazy_static`, so any
//! module can increment them directly without passing a `Metrics` struct.
//!
//! An HTTP server exposes `/metrics` on a configurable port.
//!
//! # Exposed metrics
//!
//! | Metric | Type | Description |
//! |--------|------|-------------|
//! | `quix_messages_processed_total` | Counter | Total messages processed |
//! | `quix_processing_latency_seconds` | Histogram | Per-message processing latency |
//! | `quix_checkpoint_commits_total` | Counter | Checkpoint commits |
//! | `quix_lookup_cache_hits_total` | Counter | Lookup cache hits |
//! | `quix_lookup_cache_misses_total` | Counter | Lookup cache misses |
//! | `quix_pipeline_errors_total` | Counter | Pipeline processing errors |
//! | `quix_dlq_messages_total` | Counter | Messages sent to dead-letter queue |

use once_cell::sync::Lazy;
use prometheus::{
    self, Histogram, HistogramOpts, IntCounter, Opts, TextEncoder,
    register_histogram, register_int_counter,
};
use std::net::SocketAddr;
use tracing::info;

// ─── Global metric counters ────────────────────────────────────

/// Total messages processed.
pub static MESSAGES_PROCESSED: Lazy<IntCounter> = Lazy::new(|| {
    register_int_counter!(Opts::new(
        "quix_messages_processed_total",
        "Total number of Kafka messages processed."
    ))
    .unwrap()
});

/// Total checkpoint commits.
pub static CHECKPOINT_COMMITS: Lazy<IntCounter> = Lazy::new(|| {
    register_int_counter!(Opts::new(
        "quix_checkpoint_commits_total",
        "Total number of checkpoint commits."
    ))
    .unwrap()
});

/// Lookup cache hits.
pub static LOOKUP_CACHE_HITS: Lazy<IntCounter> = Lazy::new(|| {
    register_int_counter!(Opts::new(
        "quix_lookup_cache_hits_total",
        "Total lookup cache hits."
    ))
    .unwrap()
});

/// Lookup cache misses.
pub static LOOKUP_CACHE_MISSES: Lazy<IntCounter> = Lazy::new(|| {
    register_int_counter!(Opts::new(
        "quix_lookup_cache_misses_total",
        "Total lookup cache misses."
    ))
    .unwrap()
});

/// Pipeline errors (sent to DLQ).
pub static PIPELINE_ERRORS: Lazy<IntCounter> = Lazy::new(|| {
    register_int_counter!(Opts::new(
        "quix_pipeline_errors_total",
        "Total pipeline processing errors (sent to DLQ)."
    ))
    .unwrap()
});

/// DLQ messages produced.
pub static DLQ_MESSAGES: Lazy<IntCounter> = Lazy::new(|| {
    register_int_counter!(Opts::new(
        "quix_dlq_messages_total",
        "Total messages sent to dead-letter queue."
    ))
    .unwrap()
});

/// Processing latency histogram (seconds).
pub static PROCESSING_LATENCY: Lazy<Histogram> = Lazy::new(|| {
    register_histogram!(HistogramOpts::new(
        "quix_processing_latency_seconds",
        "Per-message processing latency in seconds."
    ))
    .unwrap()
});

// ─── Helpers ───────────────────────────────────────────────────

/// Render all registered metrics in Prometheus text format.
pub fn render() -> String {
    let encoder = TextEncoder::new();
    encoder
        .encode_to_string(&prometheus::default_registry().gather())
        .unwrap_or_default()
}

/// Start an HTTP server that exposes metrics at `/metrics`.
///
/// Runs in the background. Binds to `addr` (e.g. `0.0.0.0:9090`).
pub async fn serve(addr: SocketAddr) {
    use axum::{Router, routing::get};

    let app = Router::new().route(
        "/metrics",
        get(|| async move {
            (
                [("content-type", "text/plain; charset=utf-8")],
                render(),
            )
        }),
    );

    info!("Metrics server listening on http://{}/metrics", addr);

    let listener = match tokio::net::TcpListener::bind(addr).await {
        Ok(l) => l,
        Err(e) => {
            tracing::warn!("Failed to bind metrics server on {}: {}", addr, e);
            return;
        }
    };

    if let Err(e) = axum::serve(listener, app).await {
        tracing::error!("Metrics server error: {}", e);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_counters_exist() {
        // Trigger lazy init
        MESSAGES_PROCESSED.inc();
        CHECKPOINT_COMMITS.inc();
        LOOKUP_CACHE_HITS.inc();
        LOOKUP_CACHE_MISSES.inc();
        PIPELINE_ERRORS.inc();
        DLQ_MESSAGES.inc();
        PROCESSING_LATENCY.observe(0.001); // Trigger histogram init

        let text = render();
        assert!(text.contains("quix_messages_processed_total"));
        assert!(text.contains("quix_checkpoint_commits_total"));
        assert!(text.contains("quix_lookup_cache_hits_total"));
        assert!(text.contains("quix_lookup_cache_misses_total"));
        assert!(text.contains("quix_pipeline_errors_total"));
        assert!(text.contains("quix_dlq_messages_total"));
        assert!(text.contains("quix_processing_latency_seconds"));
    }
}
