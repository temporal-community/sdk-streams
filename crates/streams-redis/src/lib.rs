#![warn(missing_docs)]
// A panic in a lang bridge's worker ends the process, so the library returns errors instead.
#![warn(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::cast_possible_truncation
)]

//! The experimental Redis Store of Temporal Streams. [`RedisStore`] implements the
//! [`StreamStore`] trait on Redis, and `docs/redis.md` describes what it stores.
//!
//! The trait, [`StreamRuntime`] and their errors are the Stream contract of Temporal's Core SDK,
//! which this crate copies, so that a caller needs no other crate. Wrap the Store in a
//! [`StreamRuntime`], which checks each request before the Store gets it.

mod conn;
// A copy of Core's Stream crate that `scripts/sync-contract.sh` makes. It allows the lints that
// this crate adds to Core's, and rustfmt skips it because its rewritten paths sort differently.
// Its `proto` module is public in Core, and here `proto` re-exports its items.
#[allow(unreachable_pub, clippy::cast_possible_truncation)]
#[rustfmt::skip]
mod contract;
mod error;
mod keys;
mod offset;
mod options;
mod producer;
pub mod proto;
mod scripts;
mod store;

pub use contract::{
    AnyError, AnyReason, AppendError, AppendReason, CreateError, CreateReason, DescribeError,
    DescribeReason, ReadError, ReadPage, ReadReason, StreamError, StreamRuntime, StreamStore,
    WireReason, attempt, ids, record,
};
pub use error::RedisStoreError;
pub use options::{
    ClusterNodeUrl, Fence, KeyPrefix, RedisServers, RedisStoreOptions, RedisUrl, WaitForReplicas,
};
pub use store::RedisStore;
