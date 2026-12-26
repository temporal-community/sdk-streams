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
//! The trait, [`StreamRuntime`] and their errors come from the Stream contract of Temporal's Core
//! SDK. This crate has a copy of it, so you don't need another crate. Wrap the Store in a
//! [`StreamRuntime`]. It checks each request before the Store gets it.
//!
//! The copied trait and Core's `temporalio_streams::StreamStore` are separate types. So a Rust
//! bridge can't pass the Store to Core's own `StreamRuntime`. Core and the Store exchange encoded
//! protos instead.

mod appends;
mod conn;
// `scripts/sync-contract.sh` copies this from Core, so it must stay byte-identical. It allows the
// lints that this crate adds on top of Core's. rustfmt skips it because the changed paths sort in
// a different order. Core makes its `proto` module public. Here `crate::proto` re-exports it.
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
    Buckets, ClusterNodeUrl, Fence, KeyPrefix, RedisServers, RedisStoreOptions, RedisUrl,
    WaitForReplicas,
};
pub use store::RedisStore;
