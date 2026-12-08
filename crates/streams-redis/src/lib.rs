#![warn(missing_docs)]
// A panic in a lang bridge's worker ends the process, so the library returns errors instead.
#![warn(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::cast_possible_truncation
)]

//! The experimental Redis Store of Temporal Streams. [`RedisStore`] takes the Store requests of
//! the Stream API, which are in [`proto`], and `docs/redis.md` describes what it stores.

mod conn;
mod error;
mod keys;
mod offset;
mod options;
mod producer;
pub mod proto;
mod scripts;
mod store;

pub use error::{RedisStoreError, StreamError};
pub use options::{
    ClusterNodeUrl, Fence, KeyPrefix, RedisServers, RedisStoreOptions, RedisUrl, WaitForReplicas,
};
pub use store::RedisStore;
