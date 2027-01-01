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
  Stream, for at least 24 hours after the last one. For a Workflow append, `sequence` is the
  position of its first Record within the Workflow Task attempt. The Store tracks the first and last
  written positions of each attempt, or of only the newest attempt with `fence`. A replay can group
  the Records into other appends without duplicating them. The Store returns `OUT_OF_SEQUENCE` for
  an append that leaves a gap or starts below the first written position. The Redis user of a
  Producer needs `+get +set`.
- Each Store batches the pending appends to a Stream in call order, even if callers await them in a
  different order. Each append gets its own result. During an outage, the Store retries the pending
  appends with the same request keys. Dropping a future stops the retries of its append, but the
  Redis client can still complete a request that it already has.
- Each Store numbers its append requests, retries included. For each Stream, the append script keeps
  the highest number of the Store in a separate key, which expires 24 hours after its last update.
  While the key exists, the script rejects a request with a lower number, so a delayed request can
  write out of order only after the key expires. If the counter of a Store is behind the key, the
  Store retries with a higher number.
- Before it writes Records, the append script checks the permissions for the commands that run after
  the first `XADD` of an append.
- `response_timeout` must exceed `wait.timeout` by more than 100 ms.
- The Redis Store keeps the Streams of a key prefix in a fixed number of buckets, and the keys of a
  bucket share a Redis Cluster slot. The `buckets` option sets the count. The default is 64 and the
  maximum is 1024. The first create or append records the count in Redis. A Store that finds a
  different or unreadable count retries its appends and returns `STORE_UNAVAILABLE` for create, read
  and describe. An operator can repair an unreadable count with one `SET` of the original count. The
  Redis user of a Reader needs `+get`.
- An append that writes Records to a Stream with watches adds the Stream to the outbox of its bucket
  and publishes the bucket number. A later release uses this to wake a Workflow run that waits for a
  Record. This release doesn't register watches or wake runs. The Redis user of a Producer needs
  `+hdel +zadd +publish` and the channels `&<prefix>:*`.
