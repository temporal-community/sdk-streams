# Changelog

## Unreleased

### Added

- The `temporalio-streams-redis` crate, the Redis Store of Temporal Streams. `RedisStore`
  implements the `StreamStore` trait on one Redis server or on a Redis Cluster. The crate has a
  copy of the Stream contract of sdk-rust at a commit after Core 0.13.0, with the trait,
  `StreamRuntime`, their errors and the protos. The trait and the runtime borrow their requests.
- The `temporalio-streams-redis` Python package, with `RedisStreamStore` for the Temporal Python
  SDK. Cancellations reach the Store in order once the append coroutines have started. If a
  coroutine is closed or cancelled before it starts, its append is still written. The SDK awaits
  each coroutine immediately, so this doesn't affect it.
- Each Redis Store remembers the request ids of the last `resend_window` batches that it wrote to a
  Stream. For a Workflow append, `sequence` is the position of its first Record within the Workflow
  Task attempt. The Store tracks the first and last written positions of each attempt, or of only
  the newest attempt with `fence`. A replay can group the Records into other appends without
  duplicating them. The Store returns `OUT_OF_SEQUENCE` for an append that leaves a gap or starts
  below the first written position. The Redis user of a Producer needs `+get +set`.
- Each Store batches the pending appends to a Stream in call order, even if callers await them in a
  different order. Each append gets its own result. During an outage, the Store retries the pending
  appends with the same request keys. Dropping a future stops the retries of its append, but the
  Redis client can still complete a request that it already has.
- Each append request of a Store has a number that only grows. The script keeps the highest number
  in one more key of the Stream for an hour, and rejects a request with a lower number. So a delayed
  request can't write after a newer one. If the counter of a Store is behind that key, the Store
  retries with a higher number.
- Before it writes Records, the append script checks the permissions for the commands that run after
  the first `XADD` of an append.
- `response_timeout` must exceed `wait.timeout` by more than 100 ms.
- The Redis Store keeps the Streams of a key prefix in a fixed number of buckets. The hash tag of
  a key holds the prefix and the bucket. The `buckets` option sets the count, 64 by default and
  1024 at most. The first Store that creates or appends records the count in Redis. A Store with
  another count fails its creates, reads and describes with `STORE_UNAVAILABLE`, and its appends
  wait. The same holds for each Store of the prefix while the key of the count holds a value that
  isn't a count, until an operator sets it. The Redis user of a Reader needs `+get`.
- An append of the Redis Store marks a Stream with watches in the outbox of its bucket and
  publishes the bucket, so that a later release can wake a Workflow run that waits for a Record.
  The Redis user of a Producer needs `+hdel +zadd +publish` and the channels `&<prefix>:*`.
