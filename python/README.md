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

`append_records` takes the append at the call, before it's awaited, so the appends to one Stream
reach Redis in the order of the calls. Through an outage the Store sends an append again with the
same request key, so the append waits until Redis answers. Each try sends only the appends that
aren't cancelled, so a cancelled append is written only when a try that held it ran. A cancel
reaches the Store once the coroutine of the call runs. Those cancels reach it in the order they're
made, so appends cancelled from the newest back never leave a later append written without the
earlier ones. A coroutine that is cancelled or closed before it starts still has its append written.
The SDK awaits each coroutine as soon as it makes it, so it isn't affected. Redis refuses a try that
lands after a later try of the same Store. A create, a read or a describe raises `STORE_UNAVAILABLE`
instead.

## Options

`None` uses the default. Counts and durations must be positive.
`retention` and `wait_timeout` must be at least 1 ms, and `wait_timeout` must be more than
100 ms below `response_timeout`.

| Option | Default | Use |
|---|---|---|
| `url` | | One `redis://` or `rediss://` URL, or the URLs of some nodes of a cluster |
| `cluster` | `False` | Set it for a Redis Cluster |
| `key_prefix` | `temporal-streams` | The prefix of every key |
| `buckets` | 64 | The count of buckets that the Streams are in, from 1 to 1024 |
| `retention` | 7 days | How long a Stream stays after its create or its last written batch |
| `fence` | `False` | Refuse a write of an earlier attempt of a Producer |
| `resend_window` | 16 | The recent batches of a Producer whose request id the Store remembers |
| `response_timeout` | 5 s | How long a call waits for Redis |
| `wait_replicas` | none | The replicas that must have a write, with `WAIT` |
| `wait_timeout` | 1 s | How long a write waits for its replicas |
| `max_blocking_connections` | 256 | The reads and the writes that can block at a time |
| `name` | `redis` | The name that a `StreamConfig` registers the Store under |

The URL sets the credentials and TLS. A Redis key has no Temporal namespace, so give each
namespace its own `key_prefix`. A Stream keeps the `retention` of the Store that created it.
`buckets` is fixed for a key prefix. The first Store that creates or appends records it in Redis.
A Store with another count fails its creates, reads and describes with `STORE_UNAVAILABLE`, and its
appends wait.
Besides the `resend_window`, the Store remembers every request id of each attempt of a Workflow
Producer, or only of its latest attempt with `fence`. It remembers each request id of any other
Producer for at least its resend time, twice `response_timeout`.
`crates/streams-redis/docs/redis.md` describes what the Store keeps in Redis, and the access that
its Redis user needs.

A Workflow that reads a Stream reads the same Records again each time it replays, also after a
reset. Retention starts at the create, and only an append that writes a batch restarts it. A read
doesn't. So set `retention` to cover the time from the last append until the History of
each Workflow that reads the Stream is deleted. Expired Records cannot be recovered for replay.

## Checks

Every call goes through the copy of Core's Stream runtime in the Redis crate. It checks the
request and the response. SDK Core runs the same checks for the appends and reads of Workflow
code, so those calls are checked twice.

## Limits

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
