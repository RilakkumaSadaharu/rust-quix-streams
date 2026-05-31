//! quix-core: Core abstractions for building streaming data pipelines.
//!
//! This crate provides the foundational types, error handling, and traits
//! used across all other quix-streams crates.
//!
//! # Type System
//!
//! The crate supports two modes of operation:
//!
//! - **Dynamic types**: `Row` and `Message` use `serde_json::Value` for flexible,
//!   schema-less processing. Good for prototyping and dynamic data.
//!
//! - **Strongly-typed**: `TypedRow<T>` uses concrete types for compile-time
//!   safety and better performance. Recommended for production use.
//!
//! See the [`types`] module for details.

pub mod aggregations;
pub mod error;
pub mod serde;
pub mod types;
pub mod timestamp;

/// Re-export commonly used items.
pub mod prelude {
    pub use crate::aggregations::{
        AggEntry, Aggregator, CountAggregator, SumAggregator, AvgAggregator,
        MaxAggregator, MinAggregator, ReduceAggregator,
        EarliestAggregator, LatestAggregator, FirstAggregator, LastAggregator,
        DynAggregator, MultiAggConfig, WindowAggBuilder, FilterFn,
    };
    pub use crate::error::{QuixError, Result};
    pub use crate::serde::{
        Deserializer, Serializer, DeserializerKind, SerializerKind,
        TypedSerializer, TypedDeserializer, TypedSerde,
        TypedJsonSerializer, TypedJsonDeserializer, TypedJsonSerde,
    };
    pub use crate::types::{
        Message, Row, TopicConfig, Topic, WindowResult,
        MessageValue, TypedRow, Metadata, RowExt,
    };
    pub use crate::timestamp::TimestampExtractor;
}
