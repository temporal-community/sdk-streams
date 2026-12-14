# Changelog

## Unreleased

### Added

- The `temporalio-streams-redis` crate, the Redis Store of Temporal Streams. `RedisStore`
  implements the `StreamStore` trait on one Redis server or on a Redis Cluster. The crate has a
  copy of the Stream contract of sdk-rust at a commit after Core 0.13.0, with the trait,
  `StreamRuntime`, their errors and the protos. The trait and the runtime borrow their requests.
- The `temporalio-streams-redis` Python package, with `RedisStreamStore` for the Temporal Python
  SDK.
- Besides its resend window, the Redis Store remembers every request id of the latest attempt of
  a Workflow Producer, and each request id of any other Producer for at least twice
  `response_timeout`. The Redis user of a Producer needs `+hkeys +hdel`.
