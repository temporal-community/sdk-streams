# sdk-streams

Experimental.

`temporalio-streams-redis` is the Redis Store of Temporal Streams, written in Rust. `RedisStore`
implements the `StreamStore` trait of the Stream contract of Temporal's Core SDK, which the crate
copies. It needs Redis 7.0 or later.

The unreleased [Python package](python/README.md) exposes `RedisStreamStore`.

Use a fresh `key_prefix` when replacing the namespace-based Store. See the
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
before the Store gets it. The runtime takes the limits of a batch, which are settings of the Stream
config of the SDK that calls the Store. The Store has none. The crate exports the trait, the
runtime, their errors and the protos, so a caller needs no other crate.

| Option | Default | Use |
|---|---|---|
| `servers` | | One server, or some nodes of a Redis Cluster, each from its URL |
| `key_prefix` | `temporal-streams` | The prefix of every key |
| `retention` | 7 days | How long a Stream stays after its create or its last written batch |
| `fence` | `Fence::Off` | Whether a write of an earlier attempt of a Producer is refused |
| `resend_window` | 16 | The batches of a Producer whose request id the Store remembers |
| `response_timeout` | 5 s | How long a call waits for Redis |
| `wait` | none | The replicas that each write waits for, with `WAIT`, and for how long |
| `max_blocking_connections` | 256 | The reads and the writes that can block at a time |

A URL starts with `redis://` or `rediss://` and has the credentials. `rediss://` connects with
TLS and verifies the server against the root certificates of the system. A private CA works only
through the `SSL_CERT_FILE` variable, and the Store can't send a client certificate.

Counts must be positive. `retention` and `wait.timeout` must be at least 1 ms.
`response_timeout` must be positive. A Stream keeps its original retention.
See the [operator guide](crates/streams-redis/docs/redis.md) for access, persistence and storage.

A Workflow that reads a Stream reads the same Records again each time it replays, also after a
reset. Retention starts at the create, and only an append that writes a batch restarts it. A read
doesn't. So set `retention` to cover the time from the last append until the History of
each Workflow that reads the Stream is deleted. Expired Records cannot be recovered for replay.

## Building

- The Stream contract and its protos are copies from a Core release of
  [sdk-rust](https://github.com/temporalio/sdk-rust), which `crates/streams-redis/CORE_REF` names
  by its tag and commit. `crates/streams-redis/src/contract` has the source of its
  `temporalio-streams` crate, with paths rewritten for a module, and `crates/streams-redis/protos`
  has the Stream protos that the release compiles. Don't edit either by hand.
- `CORE_TAG=<tag> scripts/sync-contract.sh` replaces both copies with those of another release,
  such as `core-v0.14.0`, and records it. With no `CORE_TAG`, the script copies the recorded commit
  again, so that `git diff` shows whether the copies still match it. A release can change the
  contract, so the Store may need changes too.
- The build generates the messages from the protos, so it needs `protoc`.
- A FIPS build uses `default-features = false` and the `fips` feature. The default feature,
  `tls-aws-lc`, makes AWS-LC the rustls provider, without its FIPS mode.

## Testing

After installing the Python development dependencies, run `make format` and `make lint-code`
from the repository root. These targets use the same Rust and Python checks as CI.

`cargo test` runs the tests that need no server. `cargo test -- --include-ignored` runs all of
them, and needs `redis-server` in the `PATH`, or its path in `REDIS_SERVER`. Each test starts the
servers that it needs on free ports and stops them. `STREAMS_SEED=<seed>` runs one seed of a
generated test.

## License

MIT. See `LICENSE.txt`.
