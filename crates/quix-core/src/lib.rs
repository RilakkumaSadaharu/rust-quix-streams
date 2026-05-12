//! quix-core: Core abstractions for building streaming data pipelines.
//!
//! This crate provides the foundational types, error handling, and traits
//! used across all other quix-streams crates.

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
    pub use crate::serde::{Deserializer, Serializer, DeserializerKind, SerializerKind};
    pub use crate::types::{Message, Row, TopicConfig, Topic, WindowResult};
    pub use crate::timestamp::TimestampExtractor;
}
