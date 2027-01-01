# sdk-streams

Experimental.

`temporalio-streams-redis` is the Redis Store of Temporal Streams, written in Rust. It needs Redis
7.0 or later. The crate has its own copy of the Stream contract of Temporal's Core SDK.
`RedisStore` implements the `StreamStore` trait of that copy, not `temporalio_streams::StreamStore`.
They're separate types, so a Rust bridge can't pass the Store to Core's `StreamRuntime`. Core and
the Store exchange encoded protos instead.

The unreleased [Python package](python/README.md) exposes `RedisStreamStore`.

The Store doesn't read the keys of the namespace-based Store. See the
[storage format](crates/streams-redis/docs/redis.md#keys) before using an existing Redis deployment.

## Using the Store

```rust
use std::sync::Arc;
use temporalio_streams_redis::{
    RedisServers, RedisStore, RedisStoreOptions, StreamRuntime, record::StoreLimits,
};

let servers = RedisServers::Standalone("redis://localhost:6379".parse()?);
let store = RedisStore::new(RedisStoreOptions::new(servers))?;
let runtime = StreamRuntime::new(Arc::new(store), StoreLimits::default());
```

The Store connects at its first call. Call it through a `StreamRuntime`, which checks each request
before the Store gets it. Both borrow the request, so a retry of an append doesn't copy its Records.
The runtime takes the limits of a batch, which are settings of the Stream config of the SDK that
calls the Store. The Store has none. The crate exports the trait, the runtime, their errors and the
protos, so you don't need another crate.

Call `append_records` inside a Tokio runtime. The Store queues the append before it returns the
future. One task per Stream sends the queued appends in call order, several of them in one request.
The task runs on the runtime of the append that started it. If that runtime stops, the queued
appends fail with `STORE_UNAVAILABLE`, and the `StreamRuntime` reports that as `STORE_CORRUPT`.

During an outage, the Store retries the pending appends with the same request keys, so their futures
stay pending until Redis answers. If a caller drops a future, the Store stops retrying its append.
The Redis client can still complete a request that it already has.

Each Store numbers its append requests, retries included. For each Stream, Redis keeps the highest
number of the Store for 24 hours after its last update. While Redis has that number, it rejects a
request with a lower one, so a delayed request can't write out of order. After that time, a delayed
request can write out of order. See [Appends](crates/streams-redis/docs/redis.md#appends).

| Option | Default | Use |
|---|---|---|
| `servers` | | One server, or some nodes of a Redis Cluster, each from its URL |
| `key_prefix` | `temporal-streams` | The prefix of every key |
| `buckets` | 64 | Number of buckets per key prefix, from 1 to 1024 |
| `retention` | 7 days | How long a Stream stays after its create or its last written batch |
| `fence` | `Fence::Off` | Whether a write of an earlier attempt of a Producer is refused |
| `resend_window` | 16 | How many recent batches of each Stream the Store remembers by request id |
| `response_timeout` | 5 s | How long a call waits for Redis |
| `wait` | none | The replicas that each write waits for, with `WAIT`, and for how long |
| `max_blocking_connections` | 256 | The reads and the writes that can block at a time |

A URL starts with `redis://` or `rediss://` and has the credentials. `rediss://` connects with
TLS and verifies the server against the root certificates of the system. A private CA works only
through the `SSL_CERT_FILE` variable, and the Store can't send a client certificate.

Counts must be positive. `retention` and `wait.timeout` must be at least 1 ms.
`response_timeout` must be positive and exceed `wait.timeout` by more than 100 ms.
A Stream keeps its original retention.

Every Store of a key prefix needs the same `buckets` value. The first create or append records it in
Redis, and it can't change after that. A Store with a different value retries its appends and
returns `STORE_UNAVAILABLE` for create, read and describe. See
[Buckets](crates/streams-redis/docs/redis.md#buckets) for how to choose the value.

Each Store remembers the last `resend_window` batches that it wrote to a Stream, by request id.
Until the Stream expires, an append with a remembered request id returns the original offset and
adds no Records. Redis keeps the request ids of a Store for 24 hours after its last batch, or for
the Stream's `retention` after it if that is longer.

Retrying a client or Activity append on another Store can duplicate its Records. The Store's own
retry can duplicate them only if it can't reach Redis for longer than that time, while another Store
keeps the Stream from expiring. For a Workflow append, the Store also skips the Records that are
already written for the same Workflow Task attempt, by this Store or another one.

See the [operator guide](crates/streams-redis/docs/redis.md) for access, persistence and storage.

Workflow code can append to a Stream of this Store, but it can't read one yet.

Retention starts at the create, and only an append that writes a batch restarts it. A read doesn't.
So set `retention` to cover the time from the last append until the last read of a client or an
Activity. Expired Records cannot be recovered.

## Building

- The Stream contract and its protos come from [sdk-rust](https://github.com/temporalio/sdk-rust)
  at a commit on `main` after Core 0.13.0. In that contract, the Store and `StreamRuntime` take
  their requests by reference. `crates/streams-redis/CORE_REF` has the commit. For a release, the
  tag comes first. `crates/streams-redis/src/contract` is the `temporalio-streams` crate, with paths
  changed to fit a module. `crates/streams-redis/protos` has the Stream protos that it compiles.
  Don't edit these copies by hand. CI copies the recorded commit again and fails on any diff. With
  a tag, it also fails if the tag no longer names that commit.
- To take a release, such as `core-v0.14.0`, run `CORE_TAG=<tag> scripts/sync-contract.sh`. To
  take a commit, run `CORE_COMMIT=<40-hex sha> scripts/sync-contract.sh`. Either one replaces both
  copies and updates `CORE_REF`. A new contract can need changes in the Store too. With neither
  variable, the script copies the recorded commit again. Then `git diff` shows if the copies still
  match.
- The crate re-exports the copied contract, such as `StreamStore`, `StreamRuntime`, `attempt`,
  `ids`, `record` and `proto`. So a new contract can be a breaking change of this crate.
- The build compiles the protos, so it needs `protoc`.
- A FIPS build uses `default-features = false` and the `fips` feature. The default feature,
  `tls-aws-lc`, uses AWS-LC as the `rustls` provider, but not in FIPS mode.

## Testing

After installing the Python development dependencies, run `make format` and `make lint-code`
from the repository root. These targets use the same Rust and Python checks as CI.

`cargo test` runs the tests that need no server. `cargo test -- --include-ignored` runs all of
them, and needs `redis-server` in the `PATH`, or its path in `REDIS_SERVER`. Each test starts the
servers that it needs on free ports and stops them. `STREAMS_SEED=<seed>` runs one seed of a
generated test.

## License

MIT. See `LICENSE.txt`.
