//! quix-stream: Streaming data processing engine.
//!
//! Provides the `Application` runner and `StreamingDataFrame` builder API
//! for constructing Kafka → process → Kafka pipelines.

pub mod app;
pub mod checkpoint;
pub mod dataframe;
pub mod dead_letter;
pub mod lookup;
pub mod metrics;
pub mod operator;
pub mod pipeline;
pub mod sink;
pub mod state_store;
pub mod window;

/// Commonly used types and traits.
pub mod prelude {
    pub use crate::app::{Application, ApplicationConfig};
    pub use crate::dataframe::StreamingDataFrame;
    pub use crate::operator::{Operator, PrintSink, Sink, WindowOutputMode, WindowProcessFn};
    pub use crate::sink::KafkaSink;
    pub use crate::state_store::{ChangelogConfig, StateStoreManager, StateStoreRef};
    pub use crate::window::{
        ClosingStrategy, HoppingWindowConfig, TumblingWindowConfig,
    };
    pub use crate::lookup::{self};
    #[cfg(feature = "mysql-lookup")]
    pub use crate::lookup::{MySqlLookup, MySqlLookupConfig};
    #[cfg(feature = "redis-lookup")]
    pub use crate::lookup::{RedisLookup, RedisLookupConfig};
    pub use quix_core::types::ProcessingGuarantee;
}
