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
- Besides its resend window, the Redis Store remembers every request id of each attempt of a
  Workflow Producer, or only of its latest attempt with `fence`, and each request id of any other
  Producer for at least twice `response_timeout`. The Redis user of a Producer needs
  `+hkeys +hdel`.
- The Redis Store writes the appends to a Stream in the order of the calls, also when their
  futures are awaited later. It sends the appends that wait in one script call, answers each one
  alone, and sends them again through an outage with the same request keys. Each try sends only
  the appends whose futures are still there, so a dropped append is written only when a try that
  held it ran. The script refuses a try that lands after a later try of the same Store, and before
  it writes the Stream it checks the access of the commands after the first `XADD` of each append.
  Each Store keeps the number of its newest try in one more key of the Stream for an hour, and a
  Store whose count is behind that number passes it after one refused try.
- The Redis Store refuses a `wait.timeout` that isn't more than 100 ms below `response_timeout`.
