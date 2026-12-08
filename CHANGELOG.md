# Changelog

## Unreleased

### Added

- The `temporalio-streams-redis` crate, the Redis Store of Temporal Streams. `RedisStore`
  implements the `StreamStore` trait on one Redis server or on a Redis Cluster. The crate has a
  copy of the Stream contract of Core, with the trait, `StreamRuntime`, their errors and the
  protos.
- The `temporalio-streams-redis` Python package, with `RedisStreamStore` for the Temporal Python
  SDK.
