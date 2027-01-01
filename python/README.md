# temporalio-streams-redis

Experimental.

`RedisStreamStore` is a Stream Store for the Temporal Python SDK. It keeps Streams in Redis 7.0 or
later. The package has its own native module, which runs the Redis Store of the
`temporalio-streams-redis` crate of this repo. The SDK has no Redis code.

## Install

The package needs the SDK's unreleased `StreamStore` API. A published `temporalio` release does not
provide it yet. Install Rust and `protoc`, then use the SDK branch below from the repository root.

```sh
pip install "temporalio @ git+https://github.com/temporalio/sdk-python@moe/streams-workflow-appends"
pip install ./python
```

The SDK and the Store send each other the Store messages of the Stream API. They must use
compatible versions of its protos. Before you publish this package, set its `temporalio` lower
bound to the first SDK release with Stream support.

## Use

```python
from temporalio.client import Client
from temporalio.streams import StreamConfig
from temporalio_streams_redis import RedisStreamStore

client = await Client.connect(
    "localhost:7233",
    stream_config=StreamConfig(stores=[RedisStreamStore("redis://localhost:6379")]),
)
```

A Worker of this client uses the same Store for its Activities and Workflows.

`append_records` queues the append before it returns the coroutine. The Store writes the appends to
a Stream in call order, even if you await them in a different order.

During an outage, a create, a read or a describe fails with `STORE_UNAVAILABLE`. An append stays
pending instead, and the Store retries it with the same request key.

Each Store numbers its append requests, retries included. For each Stream, Redis keeps the highest
number of the Store for 24 hours after its last update. While Redis has that number, it rejects a
request with a lower one, so a delayed request can't write out of order. After that time, a delayed
request can write out of order.

If you cancel an append whose coroutine has started, the Store stops retrying it. Redis can still
complete a request in progress. Cancellations reach the Store in the order that you make them, so
appends that are cancelled from the newest to the oldest leave no gap. If a coroutine is closed or
cancelled before it starts, its append is still written. The SDK awaits each coroutine immediately,
so this doesn't affect it.

## Options

`None` uses the default. Counts and durations must be positive.
`retention` and `wait_timeout` must be at least 1 ms.
With `wait_replicas`, `response_timeout` must exceed `wait_timeout` by more than 100 ms.
A `wait_timeout` without `wait_replicas` raises `ValueError`.

| Option | Default | Use |
|---|---|---|
| `url` | | One `redis://` or `rediss://` URL, or the URLs of some nodes of a cluster |
| `cluster` | `False` | Set it for a Redis Cluster |
| `key_prefix` | `temporal-streams` | The prefix of every key |
| `buckets` | 64 | Number of buckets per key prefix, from 1 to 1024 |
| `retention` | 7 days | How long a Stream stays after its create or its last written batch |
| `fence` | `False` | Refuse a write of an earlier attempt of a Producer |
| `resend_window` | 16 | How many recent batches of each Stream the Store remembers by request id |
| `response_timeout` | 5 s | How long a call waits for Redis |
| `wait_replicas` | none | The replicas that must have a write, with `WAIT` |
| `wait_timeout` | 1 s | How long a write waits for its replicas |
| `max_blocking_connections` | 256 | The reads and the writes that can block at a time |
| `name` | `redis` | The name that a `StreamConfig` registers the Store under |

The URL sets the credentials and TLS. A Redis key has no Temporal namespace, so give each
namespace its own `key_prefix`. A Stream keeps the `retention` of the Store that created it.

Every Store of a key prefix needs the same `buckets` value. The first create or append records it in
Redis, and it can't change after that. A Store with a different value retries its appends, and its
creates, reads and describes raise `STORE_UNAVAILABLE`.

Each Store remembers the last `resend_window` batches that it wrote to a Stream, by request id.
Until the Stream expires, an append with a remembered request id returns the original offset and
adds no Records. Redis keeps the request ids of a Store for 24 hours after its last batch, or for
the Stream's `retention` after it if that is longer.

Retrying a client or Activity append on another Store can duplicate its Records. The Store's own
retry can duplicate them only if it can't reach Redis for longer than that time, while another Store
keeps the Stream from expiring. For a Workflow append, the Store also skips the Records that are
already written for the same Workflow Task attempt, by this Store or another one.

`crates/streams-redis/docs/redis.md` describes what the Store keeps in Redis, and the access that
its Redis user needs.

Retention starts at the create, and only an append that writes a batch restarts it. A read doesn't.
So set `retention` to cover the time from the last append until the last read of a client or an
Activity. Expired Records cannot be recovered.

## Checks

Every call goes through the copy of Core's Stream runtime in the Redis crate. It checks the
request and the response. SDK Core runs the same checks for the appends of Workflow code, so those
calls are checked twice.

## Limits

- Workflow code can append to a Stream of this Store, but it can't read one yet.
- The package has no limit of a batch. The limits are `max_record_bytes`, `max_batch_bytes` and
  `max_batch_records` of the SDK's `StreamConfig`, and the SDK checks each append against them.
- A `rediss://` URL verifies the server against the root certificates of the system. A private
  CA works only through the `SSL_CERT_FILE` variable, and the Store can't send a client
  certificate.
- The Store can't be used in a child process of a fork, since its threads don't exist there.
- No FIPS wheel is built. The native module has a `fips` feature for one.

## Development

```sh
cd python
uv venv
uv pip install --group dev \
  "temporalio @ git+https://github.com/temporalio/sdk-python@moe/streams-workflow-appends"
uv run --no-sync maturin develop
uv run --no-sync pytest
```

The tests start their own `redis-server` processes, from the `PATH` or from `REDIS_SERVER`.
`tests/test_worker.py` also starts a local Temporal server with
`WorkflowEnvironment.start_local()`, which downloads the Temporal CLI on its first run.
