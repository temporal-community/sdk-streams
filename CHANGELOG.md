# Changelog

## Unreleased

### Added

- The `temporalio-streams-redis` crate, the Redis Store of Temporal Streams. `RedisStore`
  implements the `StreamStore` trait on one Redis server or on a Redis Cluster. The crate has a
  copy of the Stream contract of sdk-rust at a commit after Core 0.13.0, with the trait,
  `StreamRuntime`, their errors and the protos. The trait and the runtime borrow their requests.
- The `temporalio-streams-redis` Python package, with `RedisStreamStore` for the Temporal Python
  SDK. A cancel reaches the Store once the coroutine of the call runs, in the order of the cancels.
  A coroutine that is cancelled or closed before it starts still has its append written. The SDK
  awaits each coroutine as soon as it makes it, so it isn't affected.
- The Redis Store remembers the request ids of the newest `resend_window` batches that it wrote to a
  Stream. The `sequence` of a Workflow Producer's append is the position of its first Record among
  the Records of the Workflow Task attempt. The Store keeps the first and the last written position
  of each attempt, or only of the newest attempt with `fence`. It writes no position twice, also
  when a replay groups the Records in other appends. It refuses an append that leaves a gap or
  starts before the first position with `OUT_OF_SEQUENCE`. The Redis user of a Producer needs
  `+get +set`.
- The Redis Store writes the appends to a Stream in the order of the calls, also when their
  futures are awaited later. It sends the appends that wait in one script call, answers each one
  alone, and sends them again through an outage with the same request keys. Each try sends only
  the appends whose futures are still there, so a dropped append is written only when a try that
  held it ran. The script refuses a try that lands after a later try of the same Store, and before
  it writes the Stream it checks the access of the commands after the first `XADD` of each append.
  Each Store keeps the number of its newest try in one more key of the Stream for an hour, and a
  Store whose count is behind that number passes it after one refused try.
- The Redis Store refuses a `wait.timeout` that isn't more than 100 ms below `response_timeout`.
- The Redis Store keeps the Streams of a key prefix in a fixed number of buckets. The hash tag of
  a key holds the prefix and the bucket. The `buckets` option sets the count, 64 by default and
  1024 at most. The first Store that creates or appends records the count in Redis. A Store with
  another count fails its creates, reads and describes with `STORE_UNAVAILABLE`, and its appends
  wait. The same holds for each Store of the prefix while the key of the count holds a value that
  isn't a count, until an operator sets it. The Redis user of a Reader needs `+get`.
- An append of the Redis Store marks a Stream with watches in the outbox of its bucket and
  publishes the bucket, so that a later release can wake a Workflow run that waits for a Record.
  The Redis user of a Producer needs `+hdel +zadd +publish` and the channels `&<prefix>:*`.
